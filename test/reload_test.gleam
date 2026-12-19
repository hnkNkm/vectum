//// #40: 設定ファイルの Hot Reload テスト。
////
//// - live snapshot の atomic swap と失敗時の旧設定維持
//// - immutable 設定 (server.host / server.port / storage.path) の変更拒否
//// - reload 時の secret env 解決
//// - SIGHUP 経路 (reloader 直列化 + 実シグナル)
//// - Ingress / Dispatcher が reload 後の snapshot を使うこと
//// - 既存 Delivery の payload snapshot 維持と destination 削除時の挙動
//// - retention 変更が次の prune schedule に反映されること

import gleam/bit_array
import gleam/dict
import gleam/dynamic/decode
import gleam/erlang/atom
import gleam/erlang/process
import gleam/int
import gleam/list
import gleam/option.{type Option, None, Some}
import gleam/otp/actor
import gleam/string
import mist
import simplifile
import sqlight
import vectum/accept
import vectum/clock
import vectum/config
import vectum/config_store
import vectum/delivery
import vectum/dispatcher
import vectum/event
import vectum/hmac
import vectum/ingress
import vectum/log
import vectum/log_worker
import vectum/metrics
import vectum/registry
import vectum/shutdown
import vectum/storage
import vectum/supervisor

@external(erlang, "log_capture_ffi", "capture")
fn capture_output(body: fn() -> Nil) -> String

@external(erlang, "vectum_log_ffi", "config_get")
fn log_config_ffi() -> #(Int, Bool, Int)

@external(erlang, "vectum_log_ffi", "queue_count")
fn queue_count() -> Int

@external(erlang, "vectum_log_ffi", "dropped_count")
fn dropped_count() -> Int

@external(erlang, "process_ffi", "suspend")
fn suspend(pid: process.Pid) -> Nil

@external(erlang, "process_ffi", "resume")
fn resume(pid: process.Pid) -> Nil

@external(erlang, "process_ffi", "links")
fn process_links(pid: process.Pid) -> List(process.Pid)

@external(erlang, "http_ffi", "send_raw")
fn send_raw(port: Int, packet: BitArray) -> BitArray

@external(erlang, "signal_ffi", "send_sighup")
fn send_sighup() -> Nil

@external(erlang, "signal_ffi", "notify_sigterm")
fn notify_sigterm() -> Nil

@external(erlang, "signal_ffi", "notify_sighup")
fn notify_sighup() -> Nil

@external(erlang, "signal_ffi", "restore_default_handler")
fn restore_default_handler() -> Nil

@external(erlang, "vectum_ffi", "reloader_put")
fn register_reloader(
  reloader: process.Subject(config_store.ReloadMessage),
  pid: process.Pid,
) -> Nil

@external(erlang, "erlang", "process_info")
fn process_info_status(
  pid: process.Pid,
  key: atom.Atom,
) -> #(atom.Atom, atom.Atom)

/// requester が最初の ReloaderMissing 後の再試行 sleep に入るまで待つ。
/// timer:sleep の粒度に依存せず、再試行待ちの間に登録置換を同期させる。
fn wait_for_waiting_status(
  pid: process.Pid,
  key: atom.Atom,
  attempts: Int,
) -> Bool {
  case process.is_alive(pid) {
    False -> False
    True ->
      case process_info_status(pid, key) {
        #(_, status) ->
          case atom.to_string(status) == "waiting" {
            True -> True
            False ->
              case attempts <= 0 {
                True -> False
                False -> {
                  process.sleep(1)
                  wait_for_waiting_status(pid, key, attempts - 1)
                }
              }
          }
      }
  }
}

fn no_env(_name: String) -> Result(String, Nil) {
  Error(Nil)
}

fn env(pairs: List(#(String, String))) -> fn(String) -> Result(String, Nil) {
  let values = dict.from_list(pairs)
  fn(name) { dict.get(values, name) }
}

fn basic_toml(
  storage_path storage_path_value: String,
  max_body_bytes max_body_bytes_value: Int,
  source_path source_path_value: String,
  source_extra source_extra_value: String,
  dest_name dest_name_value: String,
  dest_url dest_url_value: String,
  dest_timeout_ms dest_timeout_ms_value: Int,
  route_event route_event_value: String,
  route_transform route_transform_value: String,
  max_attempts max_attempts_value: Int,
  concurrency concurrency_value: Int,
) -> String {
  "[server]\n"
  <> "host = \"127.0.0.1\"\n"
  <> "port = 8080\n"
  <> "max_body_bytes = "
  <> int.to_string(max_body_bytes_value)
  <> "\n\n"
  <> "[storage]\n"
  <> "path = \""
  <> storage_path_value
  <> "\"\n\n"
  <> "[[sources]]\n"
  <> "name = \"internal\"\n"
  <> "path = \""
  <> source_path_value
  <> "\"\n"
  <> "type_from_json = \"type\"\n"
  <> source_extra_value
  <> "\n"
  <> "[[destinations]]\n"
  <> "name = \""
  <> dest_name_value
  <> "\"\n"
  <> "url = \""
  <> dest_url_value
  <> "\"\n"
  <> "timeout_ms = "
  <> int.to_string(dest_timeout_ms_value)
  <> "\n\n"
  <> "[[routes]]\n"
  <> "name = \"r\"\n"
  <> "source = \"internal\"\n"
  <> "event = \""
  <> route_event_value
  <> "\"\n"
  <> "destinations = [\""
  <> dest_name_value
  <> "\"]\n"
  <> route_transform_value
  <> "\n"
  <> "[delivery]\n"
  <> "max_attempts = "
  <> int.to_string(max_attempts_value)
  <> "\n"
  <> "timeout_ms = 1000\n"
  <> "initial_backoff_ms = 1000\n"
  <> "max_backoff_ms = 1000\n"
  <> "jitter = false\n"
  <> "concurrency = "
  <> int.to_string(concurrency_value)
  <> "\n"
}

fn basic_old_toml() -> String {
  basic_toml(
    storage_path: ":memory:",
    max_body_bytes: 1024,
    source_path: "/old",
    source_extra: "",
    dest_name: "audit",
    dest_url: "http://old.invalid/events",
    dest_timeout_ms: 1111,
    route_event: "old",
    route_transform: "",
    max_attempts: 1,
    concurrency: 1,
  )
}

fn prepare_path(name: String) -> String {
  let _ = simplifile.create_directory("tmp")
  let path = "tmp/vectum-reload-" <> name
  let _ = simplifile.delete(path)
  path
}

fn write_file(path: String, text: String) -> Nil {
  let assert Ok(_) = simplifile.write(path, text)
  Nil
}

fn count_occurrences(haystack: String, needle: String) -> Int {
  string.split(haystack, needle) |> list.length |> fn(n) { n - 1 }
}

fn remove_db(path: String) -> Nil {
  let _ = simplifile.delete(path)
  let _ = simplifile.delete(path <> "-wal")
  let _ = simplifile.delete(path <> "-shm")
  let _ = simplifile.delete(path <> "-journal")
  Nil
}

fn kill_pid(pid: process.Pid) -> Nil {
  process.unlink(pid)
  process.kill(pid)
  Nil
}

fn kill_subject(subject: process.Subject(a)) -> Nil {
  case process.subject_owner(subject) {
    Ok(pid) -> kill_pid(pid)
    Error(_) -> Nil
  }
  Nil
}

fn restore_live(saved: Result(config.Config, Nil)) -> Nil {
  case saved {
    Ok(live) -> config_store.publish(live)
    Error(_) -> config_store.clear()
  }
  Nil
}

type SavedRegistry {
  SavedRegistry(
    store: Result(storage.Store, Nil),
    metrics: Result(metrics.Metrics, Nil),
  )
}

fn save_registry() -> SavedRegistry {
  SavedRegistry(store: registry.get_store(), metrics: registry.get_metrics())
}

fn restore_registry(saved: SavedRegistry) -> Nil {
  case saved.store {
    Ok(store) -> registry.put_store(store)
    Error(_) -> Nil
  }
  case saved.metrics {
    Ok(m) -> registry.put_metrics(m)
    Error(_) -> Nil
  }
  Nil
}

fn save_shutdown() -> Bool {
  let saved = shutdown.is_shutting_down()
  shutdown.set_shutting_down(False)
  saved
}

fn restore_shutdown(saved: Bool) -> Nil {
  shutdown.set_shutting_down(saved)
}

fn wait_until(cond: fn() -> Bool, timeout_ms: Int) -> Bool {
  case cond() {
    True -> True
    False ->
      case timeout_ms <= 0 {
        True -> False
        False -> {
          process.sleep(25)
          wait_until(cond, timeout_ms - 25)
        }
      }
  }
}

fn live_source_path() -> Option(String) {
  case config_store.current() {
    Ok(cfg) ->
      case config.find_source(cfg, "internal") {
        Ok(source) -> Some(source.path)
        Error(_) -> None
      }
    Error(_) -> None
  }
}

// ---------------------------------------------------------------------------
// config_store reload unit tests
// ---------------------------------------------------------------------------

pub fn reload_swaps_snapshot_and_logs_test() {
  let saved_live = config_store.current()
  let path = prepare_path("swap.toml")
  let old_toml = basic_old_toml()
  let assert Ok(old_cfg) = config.parse_with(old_toml, no_env)
  config_store.publish(old_cfg)

  let secret = "reload-secret-token-xyz"
  let new_toml =
    basic_toml(
      storage_path: ":memory:",
      max_body_bytes: 2048,
      source_path: "/new",
      source_extra: "auth_bearer_env = \"RELOAD_TOKEN\"\n",
      dest_name: "audit2",
      dest_url: "http://new.invalid/events",
      dest_timeout_ms: 2222,
      route_event: "push",
      route_transform: "[routes.transform]\nset.\"version\" = \"v2\"\n",
      max_attempts: 3,
      concurrency: 4,
    )
    <> "\n[retention]\nsucceeded_days = 7\ndead_letter_days = 90\nevents_days = 30\n"
  write_file(path, new_toml)

  let logs =
    capture_output(fn() {
      let assert Ok(refreshed) =
        config_store.reload_with(path, env([#("RELOAD_TOKEN", secret)]))
      let assert Ok(live) = config_store.current()
      assert live == refreshed
      assert live.server.max_body_bytes == 2048
      assert live.concurrency == 4
      assert live.delivery.max_attempts == 3
      assert live.retention == storage.Retention(7, 90, 30)
      let assert Ok(source) = config.find_source(live, "internal")
      assert source.path == "/new"
      assert source.bearer_token == Some(secret)
      let assert Ok(dest) = config.find_destination(live, "audit2")
      assert config.destination_name(dest) == "audit2"
      let assert [route] = live.routes
      assert route.event == "push"
      assert route.transform != None
      assert live.warnings == []
      Nil
    })
  assert string.contains(logs, "config_reloaded")
  assert string.contains(logs, path)
  assert !string.contains(logs, secret)

  restore_live(saved_live)
  let _ = simplifile.delete(path)
  Nil
}

pub fn reload_invalid_keeps_old_config_test() {
  let saved_live = config_store.current()
  let path = prepare_path("invalid.toml")
  let old_toml = basic_old_toml()
  let assert Ok(old_cfg) = config.parse_with(old_toml, no_env)
  config_store.publish(old_cfg)

  let invalid_validation =
    "[server]\nhost = \"127.0.0.1\"\nport = 8080\n\n"
    <> "[storage]\npath = \":memory:\"\n\n"
    <> "[[sources]]\nname = \"internal\"\ntype_from_json = \"type\"\n\n"
    <> "[[destinations]]\nname = \"audit\"\nurl = \"http://127.0.0.1:9/events\"\n\n"
    <> "[[routes]]\nname = \"bad\"\nsource = \"internal\"\nevent = \"*\"\ndestinations = [\"missing\"]\n"
  write_file(path, invalid_validation)
  let logs1 =
    capture_output(fn() {
      let assert Error(config_store.ConfigInvalid(messages)) =
        config_store.reload_with(path, no_env)
      assert list.any(messages, fn(message) {
        string.contains(message, "unknown destination")
      })
      assert config_store.current() == Ok(old_cfg)
      Nil
    })
  assert string.contains(logs1, "config_reload_failed")
  assert string.contains(logs1, "invalid_config")

  write_file(path, "[server]\nport = \n")
  let assert Error(config_store.ConfigInvalid(_)) =
    config_store.reload_with(path, no_env)
  assert config_store.current() == Ok(old_cfg)

  let missing = "tmp/vectum-reload-missing.toml"
  let _ = simplifile.delete(missing)
  let assert Error(config_store.ConfigInvalid(_)) =
    config_store.reload_with(missing, no_env)
  assert config_store.current() == Ok(old_cfg)

  let secret_toml =
    basic_toml(
      storage_path: ":memory:",
      max_body_bytes: 1024,
      source_path: "/old",
      source_extra: "hmac_secret_env = \"MISSING_RELOAD_SECRET\"\n",
      dest_name: "audit",
      dest_url: "http://old.invalid/events",
      dest_timeout_ms: 1111,
      route_event: "old",
      route_transform: "",
      max_attempts: 1,
      concurrency: 1,
    )
  write_file(path, secret_toml)
  let logs2 =
    capture_output(fn() {
      let assert Error(config_store.ConfigInvalid(messages)) =
        config_store.reload_with(path, no_env)
      assert list.any(messages, fn(message) {
        string.contains(message, "MISSING_RELOAD_SECRET")
      })
      assert config_store.current() == Ok(old_cfg)
      Nil
    })
  assert string.contains(logs2, "config_reload_failed")

  restore_live(saved_live)
  let _ = simplifile.delete(path)
  Nil
}

pub fn reload_rejects_immutable_changes_test() {
  let saved_live = config_store.current()
  let path = prepare_path("immutable.toml")
  let old_toml = basic_old_toml()
  let assert Ok(old_cfg) = config.parse_with(old_toml, no_env)
  config_store.publish(old_cfg)

  let with_port = string.replace(old_toml, "port = 8080", "port = 8081")
  write_file(path, with_port)
  let logs =
    capture_output(fn() {
      let assert Error(config_store.ImmutableChange(messages)) =
        config_store.reload_with(path, no_env)
      assert list.any(messages, fn(m) { string.contains(m, "server.port") })
      assert config_store.current() == Ok(old_cfg)
      Nil
    })
  assert string.contains(logs, "config_reload_failed")
  assert string.contains(logs, "immutable_change")

  let with_host =
    string.replace(old_toml, "host = \"127.0.0.1\"", "host = \"0.0.0.0\"")
  write_file(path, with_host)
  let assert Error(config_store.ImmutableChange(messages)) =
    config_store.reload_with(path, no_env)
  assert list.any(messages, fn(m) { string.contains(m, "server.host") })
  assert config_store.current() == Ok(old_cfg)

  let with_storage =
    string.replace(old_toml, "path = \":memory:\"", "path = \"./other.db\"")
  write_file(path, with_storage)
  let assert Error(config_store.ImmutableChange(messages)) =
    config_store.reload_with(path, no_env)
  assert list.any(messages, fn(m) { string.contains(m, "storage.path") })
  assert config_store.current() == Ok(old_cfg)

  restore_live(saved_live)
  let _ = simplifile.delete(path)
  Nil
}

pub fn reload_applies_log_config_and_failed_reloads_preserve_old_test() {
  let saved_live = config_store.current()
  log.clear_worker()
  log.configure(config.default_log_config())
  let path = prepare_path("log-reload.toml")
  let old_toml = basic_old_toml()
  let assert Ok(old_cfg) = config.parse_with(old_toml, no_env)
  config_store.publish(old_cfg)
  log.configure(old_cfg.log)

  let new_toml =
    old_toml <> "\n[log]\nlevel = \"debug\"\nasync = true\nqueue_limit = 16\n"
  write_file(path, new_toml)
  let logs =
    capture_output(fn() {
      let assert Ok(refreshed) = config_store.reload_with(path, no_env)
      assert refreshed.log == config.LogConfig(config.Debug, True, 16)
      assert log_config_ffi() == #(0, True, 16)
      assert config_store.current() == Ok(refreshed)
      // logger 未起動の async は同期フォールバックで出力される。
      log.debug([#("msg", "after_reload_debug")])
      Nil
    })
  assert string.contains(logs, "config_reloaded")
  assert string.contains(logs, "after_reload_debug")

  // 不正な reload: 次設定の [log] は適用されず旧 log 設定を維持する。
  let invalid_toml =
    "[server]\nhost = \"127.0.0.1\"\nport = 8080\n\n"
    <> "[storage]\npath = \":memory:\"\n\n"
    <> "[log]\nlevel = \"error\"\nasync = false\nqueue_limit = 8\n\n"
    <> "[[sources]]\nname = \"internal\"\ntype_from_json = \"type\"\n\n"
    <> "[[destinations]]\nname = \"audit\"\nurl = \"http://127.0.0.1:9/events\"\n\n"
    <> "[[routes]]\nname = \"bad\"\nsource = \"internal\"\nevent = \"*\"\ndestinations = [\"missing\"]\n"
  write_file(path, invalid_toml)
  let invalid_logs =
    capture_output(fn() {
      let assert Error(config_store.ConfigInvalid(messages)) =
        config_store.reload_with(path, no_env)
      assert list.any(messages, fn(message) {
        string.contains(message, "unknown destination")
      })
      assert log_config_ffi() == #(0, True, 16)
      let assert Ok(live) = config_store.current()
      assert live.log == config.LogConfig(config.Debug, True, 16)
      Nil
    })
  assert string.contains(invalid_logs, "config_reload_failed")
  assert string.contains(invalid_logs, "invalid_config")

  // immutable 変更を含む reload: [log] も含めて一切適用しない。
  let immutable_toml =
    new_toml
    |> string.replace("port = 8080", "port = 8081")
    |> string.replace("level = \"debug\"", "level = \"error\"")
    |> string.replace("async = true", "async = false")
    |> string.replace("queue_limit = 16", "queue_limit = 8")
  write_file(path, immutable_toml)
  let immutable_logs =
    capture_output(fn() {
      let assert Error(config_store.ImmutableChange(changes)) =
        config_store.reload_with(path, no_env)
      assert list.any(changes, fn(message) {
        string.contains(message, "server.port")
      })
      assert log_config_ffi() == #(0, True, 16)
      let assert Ok(live) = config_store.current()
      assert live.log == config.LogConfig(config.Debug, True, 16)
      log.info([#("msg", "still_debug_after_reject")])
      Nil
    })
  assert string.contains(immutable_logs, "config_reload_failed")
  assert string.contains(immutable_logs, "immutable_change")
  assert string.contains(immutable_logs, "still_debug_after_reject")

  log.clear_worker()
  log.configure(config.default_log_config())
  restore_live(saved_live)
  let _ = simplifile.delete(path)
  Nil
}

pub fn reload_logs_config_reloaded_regardless_of_old_and_new_level_test() {
  let saved_live = config_store.current()
  log.clear_worker()
  log.configure(config.default_log_config())
  let path = prepare_path("log-level-reload.toml")
  let base_toml = basic_old_toml()
  let levels = ["debug", "info", "warn", "error"]

  list.each(levels, fn(old_level) {
    let #(old_rank, _) = case old_level {
      "debug" -> #(0, config.Debug)
      "info" -> #(1, config.Info)
      "warn" -> #(2, config.Warn)
      _ -> #(3, config.Error)
    }
    let old_toml = base_toml <> "\n[log]\nlevel = \"" <> old_level <> "\"\n"
    let assert Ok(old_cfg) = config.parse_with(old_toml, no_env)

    list.each(levels, fn(new_level) {
      let #(new_rank, new_log_level) = case new_level {
        "debug" -> #(0, config.Debug)
        "info" -> #(1, config.Info)
        "warn" -> #(2, config.Warn)
        _ -> #(3, config.Error)
      }
      log.clear_worker()
      config_store.publish(old_cfg)
      log.configure(old_cfg.log)
      assert log_config_ffi() == #(old_rank, False, 1024)

      let new_toml = base_toml <> "\n[log]\nlevel = \"" <> new_level <> "\"\n"
      write_file(path, new_toml)
      let logs =
        capture_output(fn() {
          log.info([#("msg", "pre_reload_info")])
          let assert Ok(refreshed) = config_store.reload_with(path, no_env)
          assert refreshed.log == config.LogConfig(new_log_level, False, 1024)
          // reload 成功時点で新しい [log] 設定が適用済み。
          assert log_config_ffi() == #(new_rank, False, 1024)
          log.info([#("msg", "post_reload_info")])
          log.warn([#("msg", "post_reload_warn")])
          log.error([#("msg", "post_reload_error")])
          Nil
        })
      // config_reloaded は旧/新どちらのレベルにも左右されず info で 1 回だけ出る。
      assert count_occurrences(logs, "\"msg\":\"config_reloaded\"") == 1
      let lines = string.split(logs, "\n")
      let assert Ok(reload_line) =
        list.find(lines, fn(line) {
          string.contains(line, "\"msg\":\"config_reloaded\"")
        })
      assert string.starts_with(reload_line, "{\"level\":\"info\",\"time\":\"")
      assert string.contains(reload_line, "\"config\":\"" <> path <> "\"")
      assert string.contains(reload_line, "\"sources\":\"1\"")
      assert string.contains(reload_line, "\"destinations\":\"1\"")
      assert string.contains(reload_line, "\"routes\":\"1\"")
      assert string.contains(reload_line, "\"warnings\":\"0\"")

      // 通常のログは旧/新それぞれの level で従来どおりフィルタされる。
      let pre_info_visible = old_rank <= 1
      let post_info_visible = new_rank <= 1
      let post_warn_visible = new_rank <= 2
      assert string.contains(logs, "\"msg\":\"pre_reload_info\"")
        == pre_info_visible
      assert string.contains(logs, "\"msg\":\"post_reload_info\"")
        == post_info_visible
      assert string.contains(logs, "\"msg\":\"post_reload_warn\"")
        == post_warn_visible
      assert string.contains(logs, "\"msg\":\"post_reload_error\"")
    })
  })

  log.clear_worker()
  log.configure(config.default_log_config())
  restore_live(saved_live)
  let _ = simplifile.delete(path)
  Nil
}

pub fn reload_emits_config_reloaded_with_new_async_log_config_test() {
  let saved_live = config_store.current()
  log.clear_worker()
  log.configure(config.default_log_config())
  let path = prepare_path("log-async-reload.toml")
  let base_toml = basic_old_toml()
  let assert Ok(old_cfg) = config.parse_with(base_toml, no_env)
  config_store.publish(old_cfg)
  log.configure(old_cfg.log)

  let new_toml =
    base_toml <> "\n[log]\nlevel = \"error\"\nasync = true\nqueue_limit = 2\n"
  write_file(path, new_toml)
  let logs =
    capture_output(fn() {
      let assert Ok(actor.Started(pid:, ..)) = log_worker.start_supervised()
      suspend(pid)
      let assert Ok(refreshed) = config_store.reload_with(path, no_env)
      assert refreshed.log == config.LogConfig(config.Error, True, 2)
      assert log_config_ffi() == #(3, True, 2)
      // config_reloaded は新しい async 設定で worker に予約される。
      assert queue_count() == 1
      // queue_limit=2 が config_reloaded より前に適用されているため、
      // 追加の lifecycle info は 1 件だけ受理され、次は drop-new になる。
      log.lifecycle_info([#("msg", "lifecycle_extra_1")])
      assert queue_count() == 2
      log.lifecycle_info([#("msg", "lifecycle_extra_2")])
      assert queue_count() == 2
      assert dropped_count() == 1
      // 新 level=error では通常の info が抑制される。
      log.info([#("msg", "filtered_after_reload")])
      assert queue_count() == 2
      resume(pid)
      assert log.flush(2000) == True
      assert queue_count() == 0
      assert dropped_count() == 0
      kill_pid(pid)
      log.clear_worker()
    })
  assert count_occurrences(logs, "\"msg\":\"config_reloaded\"") == 1
  let lines = string.split(logs, "\n")
  let assert Ok(reload_line) =
    list.find(lines, fn(line) {
      string.contains(line, "\"msg\":\"config_reloaded\"")
    })
  assert string.starts_with(reload_line, "{\"level\":\"info\",\"time\":\"")
  assert string.contains(reload_line, "\"config\":\"" <> path <> "\"")
  assert count_occurrences(logs, "\n") == 3
  assert string.contains(logs, "\"msg\":\"lifecycle_extra_1\"")
  assert !string.contains(logs, "lifecycle_extra_2")
  assert !string.contains(logs, "filtered_after_reload")
  assert string.contains(logs, "\"msg\":\"log_dropped\",\"count\":\"1\"")
  let assert Ok(#(_before, after_reload)) =
    string.split_once(logs, "\"msg\":\"config_reloaded\"")
  assert string.contains(after_reload, "\"msg\":\"lifecycle_extra_1\"")
  let assert Ok(#(_before_drop, after_extra)) =
    string.split_once(after_reload, "\"msg\":\"lifecycle_extra_1\"")
  assert string.contains(after_extra, "\"msg\":\"log_dropped\"")

  log.clear_worker()
  log.configure(config.default_log_config())
  restore_live(saved_live)
  let _ = simplifile.delete(path)
  Nil
}

pub fn supervisor_hot_reload_switches_log_async_and_level_test() {
  let saved_live = config_store.current()
  log.clear_worker()
  log.configure(config.default_log_config())
  let path = prepare_path("hot-log.toml")
  let base = basic_old_toml()
  write_file(path, base)
  let assert Ok(initial) = config.parse_with(base, no_env)
  config_store.publish(initial)

  let logs =
    capture_output(fn() {
      let assert Ok(_) =
        supervisor.start_tree(initial, path, fn(_outgoing) {
          delivery.Status(200, None)
        })
      assert log_config_ffi() == #(1, False, 1024)
      log.info([#("msg", "hot_before_sync")])

      let new_toml =
        base <> "\n[log]\nlevel = \"debug\"\nasync = true\nqueue_limit = 8\n"
      write_file(path, new_toml)
      let assert Ok(reloaded) = config_store.reload_with(path, no_env)
      assert reloaded.log == config.LogConfig(config.Debug, True, 8)
      assert log_config_ffi() == #(0, True, 8)
      log.debug([#("msg", "hot_debug_async")])
      log.info([#("msg", "hot_info_async")])
      assert log.flush(2000) == True
      cleanup_root_tree()
    })
  assert string.contains(logs, "\"msg\":\"hot_before_sync\"")
  assert string.contains(logs, "\"msg\":\"config_reloaded\"")
  assert string.contains(logs, "\"msg\":\"hot_debug_async\"")
  assert string.contains(logs, "\"msg\":\"hot_info_async\"")

  log.clear_worker()
  log.configure(config.default_log_config())
  restore_live(saved_live)
  let _ = simplifile.delete(path)
  Nil
}

pub fn reload_resolves_secret_env_at_reload_time_test() {
  let saved_live = config_store.current()
  let path = prepare_path("secret-env.toml")
  let toml =
    basic_toml(
      storage_path: ":memory:",
      max_body_bytes: 1024,
      source_path: "/old",
      source_extra: "hmac_secret_env = \"RELOAD_SOURCE_SECRET\"\n",
      dest_name: "audit",
      dest_url: "http://old.invalid/events",
      dest_timeout_ms: 1111,
      route_event: "old",
      route_transform: "",
      max_attempts: 1,
      concurrency: 1,
    )
  write_file(path, toml)
  let assert Ok(old_cfg) =
    config.load_with(path, env([#("RELOAD_SOURCE_SECRET", "old-secret")]))
  config_store.publish(old_cfg)

  let new_secret = "new-secret-value"
  let logs =
    capture_output(fn() {
      let assert Ok(updated) =
        config_store.reload_with(
          path,
          env([#("RELOAD_SOURCE_SECRET", new_secret)]),
        )
      let assert Ok(source) = config.find_source(updated, "internal")
      assert source.hmac_secret == Some(new_secret)
      let assert Ok(live) = config_store.current()
      assert live == updated
      Nil
    })
  assert string.contains(logs, "config_reloaded")
  assert !string.contains(logs, new_secret)
  assert !string.contains(logs, "old-secret")

  let assert Error(config_store.ConfigInvalid(_)) =
    config_store.reload_with(path, no_env)
  let assert Ok(live_after) = config_store.current()
  let assert Ok(source_after) = config.find_source(live_after, "internal")
  assert source_after.hmac_secret == Some(new_secret)

  restore_live(saved_live)
  let _ = simplifile.delete(path)
  Nil
}

pub fn reloader_processes_repeated_requests_test() {
  let saved_live = config_store.current()
  let path = prepare_path("reloader.toml")
  let base = basic_old_toml()
  let assert Ok(initial) = config.parse_with(base, no_env)
  config_store.publish(initial)
  config_store.clear_reloader()

  let assert Ok(started) = config_store.start_supervised(path)
  write_file(path, string.replace(base, "path = \"/old\"", "path = \"/v1\""))
  config_store.request_reload(started.data)
  config_store.request_reload(started.data)
  let first_ok = wait_until(fn() { live_source_path() == Some("/v1") }, 3000)

  write_file(path, string.replace(base, "path = \"/old\"", "path = \"/v2\""))
  config_store.request_reload(started.data)
  let second_ok = wait_until(fn() { live_source_path() == Some("/v2") }, 3000)

  kill_pid(started.pid)
  config_store.clear_reloader()
  restore_live(saved_live)
  let _ = simplifile.delete(path)
  assert first_ok
  assert second_ok
}

/// 失敗した reload 要求(invalid_config / immutable_change /
/// reloader_unavailable)だけが config_reload_failures_total を 1 回ずつ増やし、
/// 成功した reload では増えないことを検証する。
pub fn config_reload_failure_metric_counts_failed_requests_test() {
  let saved_live = config_store.current()
  let saved_registry = save_registry()
  let path = prepare_path("metrics.toml")
  let old_toml = basic_old_toml()
  let assert Ok(old_cfg) = config.parse_with(old_toml, no_env)
  config_store.publish(old_cfg)
  config_store.clear_reloader()
  let assert Ok(m) = metrics.start()
  registry.put_metrics(m)

  write_file(path, "[server]\nport = \n")
  let logs =
    capture_output(fn() {
      let assert Error(config_store.ConfigInvalid(_)) =
        config_store.reload_with(path, no_env)
      assert config_store.current() == Ok(old_cfg)
      let assert Ok(snap1) = metrics.snapshot(m)
      assert snap1.config_reload_failures == 1

      write_file(path, string.replace(old_toml, "port = 8080", "port = 8081"))
      let assert Error(config_store.ImmutableChange(_)) =
        config_store.reload_with(path, no_env)
      assert config_store.current() == Ok(old_cfg)
      let assert Ok(snap2) = metrics.snapshot(m)
      assert snap2.config_reload_failures == 2

      let assert Error(config_store.ReloaderUnavailable) =
        config_store.request_reload_live()
      let assert Ok(snap3) = metrics.snapshot(m)
      assert snap3.config_reload_failures == 3

      // 成功した reload は失敗カウンタを増やさない。
      write_file(
        path,
        string.replace(old_toml, "path = \"/old\"", "path = \"/new\""),
      )
      let assert Ok(_) = config_store.reload_with(path, no_env)
      let assert Ok(snap4) = metrics.snapshot(m)
      assert snap4.config_reload_failures == 3
      Nil
    })

  assert string.contains(logs, "config_reload_failed")
  assert string.contains(logs, "invalid_config")
  assert string.contains(logs, "immutable_change")
  assert string.contains(logs, "reloader_unavailable")
  assert string.contains(logs, "config_reloaded")
  kill_subject(m.subject)
  restore_live(saved_live)
  restore_registry(saved_registry)
  config_store.clear_reloader()
  let _ = simplifile.delete(path)
  Nil
}

/// reloader が未登録のときはクラッシュせず明確な失敗ログを出して Error を返す。
pub fn request_reload_live_unavailable_logs_without_crash_test() {
  config_store.clear_reloader()
  let logs =
    capture_output(fn() {
      let assert Error(config_store.ReloaderUnavailable) =
        config_store.request_reload_live()
      Nil
    })
  assert string.contains(logs, "config_reload_failed")
  assert string.contains(logs, "reloader_unavailable")
}

/// 登録済み reloader が死んでいる場合も生存確認で検出して Error を返す。
pub fn request_reload_live_dead_reloader_logs_without_crash_test() {
  let path = prepare_path("dead-reloader.toml")
  config_store.clear_reloader()
  let assert Ok(started) = config_store.start_supervised(path)
  kill_pid(started.pid)
  wait_until(fn() { !process.is_alive(started.pid) }, 2000)
  let logs =
    capture_output(fn() {
      let assert Error(config_store.ReloaderUnavailable) =
        config_store.request_reload_live()
      Nil
    })
  assert string.contains(logs, "config_reload_failed")
  assert string.contains(logs, "reloader_unavailable")
  config_store.clear_reloader()
  let _ = simplifile.delete(path)
  Nil
}

pub fn sighup_reloads_config_and_keeps_process_alive_test() {
  let saved_live = config_store.current()
  let path = prepare_path("sighup.toml")
  let old_toml = basic_old_toml()
  write_file(path, old_toml)
  let assert Ok(old_cfg) = config.parse_with(old_toml, no_env)
  config_store.publish(old_cfg)
  config_store.clear_reloader()
  let assert Ok(started) = config_store.start_supervised(path)
  shutdown.install_handler(fn() { Nil }, fn() {
    let _ = config_store.request_reload_live()
    Nil
  })

  write_file(
    path,
    string.replace(old_toml, "path = \"/old\"", "path = \"/first\""),
  )
  send_sighup()
  let first_ok = wait_until(fn() { live_source_path() == Some("/first") }, 5000)

  write_file(
    path,
    string.replace(old_toml, "path = \"/old\"", "path = \"/second\""),
  )
  send_sighup()
  send_sighup()
  let second_ok =
    wait_until(fn() { live_source_path() == Some("/second") }, 5000)

  kill_pid(started.pid)
  config_store.clear_reloader()
  restore_default_handler()
  restore_live(saved_live)
  let _ = simplifile.delete(path)
  assert first_ok
  assert second_ok
}

/// reloader を RootSupervisor 配下で起動し、kill されても再起動されて
/// reload を継続できること。
pub fn supervisor_restarts_killed_reloader_and_reload_still_works_test() {
  let saved_live = config_store.current()
  let saved_registry = save_registry()
  let saved_shutdown = save_shutdown()
  let path = prepare_path("supervised-reloader.toml")
  let base = basic_old_toml()
  write_file(path, base)
  let assert Ok(initial) = config.parse_with(base, no_env)
  config_store.publish(initial)
  config_store.clear_reloader()

  let assert Ok(_) =
    supervisor.start_tree(initial, path, fn(_outgoing) {
      delivery.Status(200, None)
    })
  let assert Ok(first_pid) = config_store.reloader_pid()
  assert process.is_alive(first_pid)
  process.kill(first_pid)
  let restarted =
    wait_until(
      fn() {
        case config_store.reloader_pid() {
          Ok(pid) -> pid != first_pid && process.is_alive(pid)
          Error(_) -> False
        }
      },
      5000,
    )

  write_file(
    path,
    string.replace(base, "path = \"/old\"", "path = \"/after-restart\""),
  )
  let requested = config_store.request_reload_live()
  let reloaded =
    wait_until(fn() { live_source_path() == Some("/after-restart") }, 5000)

  cleanup_root_tree()
  config_store.clear_reloader()
  restore_registry(saved_registry)
  restore_live(saved_live)
  restore_shutdown(saved_shutdown)
  let _ = simplifile.delete(path)
  assert restarted
  assert requested == Ok(Nil)
  assert reloaded
}

fn cleanup_root_tree() -> Nil {
  case registry.get_store() {
    Ok(store) ->
      case process.subject_owner(store.subject) {
        Ok(store_pid) ->
          case process_links(store_pid) {
            [sup_pid] -> {
              process.unlink(sup_pid)
              process.kill(sup_pid)
              let _ = wait_until(fn() { !process.is_alive(sup_pid) }, 2000)
              Nil
            }
            _ -> Nil
          }
        Error(_) -> Nil
      }
    Error(_) -> Nil
  }
  log.clear_worker()
  log.configure(config.default_log_config())
  Nil
}

// ---------------------------------------------------------------------------
// HTTP Ingress live reload
// ---------------------------------------------------------------------------

fn post_packet(
  path: String,
  body: String,
  extra_headers: List(#(String, String)),
) -> BitArray {
  let headers =
    list.fold(extra_headers, "", fn(acc, header) {
      acc <> header.0 <> ": " <> header.1 <> "\r\n"
    })
  bit_array.from_string(
    "POST "
    <> path
    <> " HTTP/1.1\r\n"
    <> "host: 127.0.0.1\r\n"
    <> "content-type: application/json\r\n"
    <> "content-length: "
    <> int.to_string(string.byte_size(body))
    <> "\r\n"
    <> headers
    <> "connection: close\r\n\r\n"
    <> body,
  )
}

fn status_line(response: BitArray) -> String {
  let text = case bit_array.to_string(response) {
    Ok(text) -> text
    Error(_) -> ""
  }
  case string.split(text, "\r\n") {
    [first, ..] -> first
    [] -> text
  }
}

pub fn http_ingress_applies_reloaded_config_without_rebind_test() {
  let saved_live = config_store.current()
  let saved_registry = save_registry()
  let saved_shutdown = save_shutdown()
  let path = prepare_path("http.toml")
  let old_toml =
    basic_toml(
      storage_path: ":memory:",
      max_body_bytes: 1024,
      source_path: "/old",
      source_extra: "",
      dest_name: "audit",
      dest_url: "http://127.0.0.1:9/events",
      dest_timeout_ms: 1111,
      route_event: "old",
      route_transform: "",
      max_attempts: 1,
      concurrency: 1,
    )
  write_file(path, old_toml)
  let assert Ok(old_cfg) = config.load_with(path, no_env)
  config_store.publish(old_cfg)

  let assert Ok(store) = storage.start(":memory:")
  let assert Ok(m) = metrics.start()
  registry.put_store(store)
  registry.put_metrics(m)

  let port_subject = process.new_subject()
  let assert Ok(started) =
    ingress.service_from_registry()
    |> mist.new
    |> mist.after_start(fn(port, _scheme, _address) {
      process.send(port_subject, port)
      Nil
    })
    |> mist.bind("127.0.0.1")
    |> mist.port(0)
    |> mist.start
  let assert Ok(port) = process.receive(port_subject, 5000)

  let old_body = "{\"type\":\"old\"}"
  let old_response = send_raw(port, post_packet("/old", old_body, []))
  assert string.starts_with(status_line(old_response), "HTTP/1.1 202")

  let big_body = "{\"type\":\"old\",\"pad\":\"xxxxxxxxxxxxxxxxxxxxxxxx\"}"
  assert string.byte_size(big_body) > 16
  let old_big = send_raw(port, post_packet("/old", big_body, []))
  assert string.starts_with(status_line(old_big), "HTTP/1.1 202")

  let new_toml =
    basic_toml(
      storage_path: ":memory:",
      max_body_bytes: 16,
      source_path: "/new",
      source_extra: "hmac_secret = \"reload-secret\"\n",
      dest_name: "new-dest",
      dest_url: "http://127.0.0.1:9/new",
      dest_timeout_ms: 1111,
      route_event: "new",
      route_transform: "",
      max_attempts: 1,
      concurrency: 1,
    )
  write_file(path, new_toml)
  let assert Ok(new_cfg) = config_store.reload_with(path, no_env)

  let old_path_after = send_raw(port, post_packet("/old", old_body, []))
  assert string.starts_with(status_line(old_path_after), "HTTP/1.1 404")

  let new_body = "{\"type\":\"new\"}"
  assert string.byte_size(new_body) <= 16
  let unauthorized = send_raw(port, post_packet("/new", new_body, []))
  assert string.starts_with(status_line(unauthorized), "HTTP/1.1 401")

  let signature = hmac.sign_string("reload-secret", new_body)
  let accepted =
    send_raw(
      port,
      post_packet("/new", new_body, [#("x-hub-signature-256", signature)]),
    )
  assert string.starts_with(status_line(accepted), "HTTP/1.1 202")

  let big_new_body = "{\"type\":\"new\",\"pad\":\"xxxxxxxxxxxxxxxxxxxxxxxx\"}"
  let big_signature = hmac.sign_string("reload-secret", big_new_body)
  let too_large =
    send_raw(
      port,
      post_packet("/new", big_new_body, [
        #("x-hub-signature-256", big_signature),
      ]),
    )
  assert string.starts_with(status_line(too_large), "HTTP/1.1 413")

  let assert Ok(new_deliveries) =
    storage.call_list_deliveries(store, None, Some("new-dest"), 10)
  assert list.length(new_deliveries) == 1
  // 旧 destination への既存 Delivery は残り、新 route では作られない
  let assert Ok(audit_deliveries) =
    storage.call_list_deliveries(store, None, Some("audit"), 10)
  assert list.length(audit_deliveries) == 2

  // invalid reload は旧 (new_cfg) を維持する
  let invalid_toml =
    "[server]\nhost = \"127.0.0.1\"\nport = 8080\nmax_body_bytes = 16\n\n"
    <> "[storage]\npath = \":memory:\"\n\n"
    <> "[[sources]]\nname = \"internal\"\npath = \"/broken\"\ntype_from_json = \"type\"\n\n"
    <> "[[destinations]]\nname = \"d\"\nurl = \"http://127.0.0.1:9/events\"\n\n"
    <> "[[routes]]\nname = \"r\"\nsource = \"internal\"\nevent = \"*\"\ndestinations = [\"missing\"]\n"
  write_file(path, invalid_toml)
  let assert Error(config_store.ConfigInvalid(_)) =
    config_store.reload_with(path, no_env)
  let assert Ok(live_after) = config_store.current()
  assert live_after == new_cfg
  let still_new =
    send_raw(
      port,
      post_packet("/new", new_body, [#("x-hub-signature-256", signature)]),
    )
  assert string.starts_with(status_line(still_new), "HTTP/1.1 202")

  kill_pid(started.pid)
  kill_subject(store.subject)
  kill_subject(m.subject)
  restore_registry(saved_registry)
  restore_live(saved_live)
  restore_shutdown(saved_shutdown)
  let _ = simplifile.delete(path)
  Nil
}

// ---------------------------------------------------------------------------
// Dispatcher live reload / existing delivery semantics
// ---------------------------------------------------------------------------

pub fn dispatcher_applies_reloaded_destination_and_keeps_payload_test() {
  let saved_live = config_store.current()
  let saved_registry = save_registry()
  let saved_shutdown = save_shutdown()
  let path = prepare_path("dispatch-dest.toml")
  let old_toml =
    basic_toml(
      storage_path: ":memory:",
      max_body_bytes: 1024,
      source_path: "/events/internal",
      source_extra: "",
      dest_name: "audit",
      dest_url: "http://old.invalid/events",
      dest_timeout_ms: 1111,
      route_event: "*",
      route_transform: "[routes.transform]\nset.\"version\" = \"v1\"\n",
      max_attempts: 1,
      concurrency: 1,
    )
  let assert Ok(old_cfg) = config.parse_with(old_toml, no_env)
  let initial_live = config.Config(..old_cfg, concurrency: 0)
  config_store.publish(initial_live)

  let assert Ok(store) = storage.start(":memory:")
  let assert Ok(m) = metrics.start()
  registry.put_store(store)
  registry.put_metrics(m)

  let assert Ok(accepted) =
    accept.normalize(
      old_cfg,
      "internal",
      "application/json",
      [],
      "{\"type\":\"ping\",\"version\":\"original\"}",
      clock.now_rfc3339(),
      "evt-reload-dest",
    )
  let assert Ok([_]) =
    storage.call_accept_with_payloads(
      store,
      accepted.event,
      list.map(accepted.deliveries, fn(item) { item.destination }),
      list.map(accepted.deliveries, fn(item) { item.payload }),
      clock.now_ms(),
      ["dlv-reload-dest"],
    )
  let assert Some(_) = case accepted.deliveries {
    [planned, ..] -> planned.payload
    [] -> None
  }

  let sent = process.new_subject()
  let send = fn(outgoing: delivery.Outgoing) -> delivery.SendResult {
    process.send(sent, outgoing)
    delivery.Status(200, None)
  }
  let assert Ok(actor.Started(pid: dispatcher_pid, ..)) =
    dispatcher.start_supervised(old_cfg, send)

  let new_toml =
    basic_toml(
      storage_path: ":memory:",
      max_body_bytes: 1024,
      source_path: "/events/internal",
      source_extra: "",
      dest_name: "audit",
      dest_url: "http://new.invalid/events",
      dest_timeout_ms: 2222,
      route_event: "*",
      route_transform: "[routes.transform]\nset.\"version\" = \"v2\"\n",
      max_attempts: 1,
      concurrency: 1,
    )
  write_file(path, new_toml)
  let assert Ok(_) = config_store.reload_with(path, no_env)

  let assert Ok(outgoing) = process.receive(sent, 5000)
  let assert delivery.HttpOutgoing(url:, timeout_ms:, body:, ..) = outgoing
  assert url == "http://new.invalid/events"
  assert timeout_ms == 2222
  assert string.contains(body, "\"v1\"")
  assert !string.contains(body, "\"v2\"")

  let settled =
    wait_until(
      fn() {
        case storage.call_get_delivery(store, "dlv-reload-dest") {
          Ok(delivery) -> delivery.status == storage.Succeeded
          Error(_) -> False
        }
      },
      5000,
    )
  assert settled

  kill_pid(dispatcher_pid)
  kill_subject(store.subject)
  kill_subject(m.subject)
  restore_registry(saved_registry)
  restore_live(saved_live)
  restore_shutdown(saved_shutdown)
  let _ = simplifile.delete(path)
  Nil
}

pub fn dispatcher_removed_destination_retries_to_dead_letter_test() {
  let saved_live = config_store.current()
  let saved_registry = save_registry()
  let saved_shutdown = save_shutdown()
  let path = prepare_path("dispatch-remove.toml")
  let old_toml =
    basic_toml(
      storage_path: ":memory:",
      max_body_bytes: 1024,
      source_path: "/events/internal",
      source_extra: "",
      dest_name: "audit",
      dest_url: "http://old.invalid/events",
      dest_timeout_ms: 1111,
      route_event: "*",
      route_transform: "",
      max_attempts: 5,
      concurrency: 1,
    )
  let assert Ok(old_cfg) = config.parse_with(old_toml, no_env)
  let initial_live = config.Config(..old_cfg, concurrency: 0)
  config_store.publish(initial_live)

  let assert Ok(store) = storage.start(":memory:")
  let assert Ok(m) = metrics.start()
  registry.put_store(store)
  registry.put_metrics(m)

  let assert Ok(accepted) =
    accept.normalize(
      old_cfg,
      "internal",
      "application/json",
      [],
      "{\"type\":\"ping\"}",
      clock.now_rfc3339(),
      "evt-removed-dest",
    )
  let assert Ok([_]) =
    storage.call_accept_with_payloads(
      store,
      accepted.event,
      list.map(accepted.deliveries, fn(item) { item.destination }),
      list.map(accepted.deliveries, fn(item) { item.payload }),
      clock.now_ms(),
      ["dlv-removed-dest"],
    )

  let sent = process.new_subject()
  let send = fn(outgoing: delivery.Outgoing) -> delivery.SendResult {
    process.send(sent, outgoing)
    delivery.Status(200, None)
  }
  let assert Ok(actor.Started(pid: dispatcher_pid, ..)) =
    dispatcher.start_supervised(old_cfg, send)

  let new_toml =
    basic_toml(
      storage_path: ":memory:",
      max_body_bytes: 1024,
      source_path: "/events/internal",
      source_extra: "",
      dest_name: "other",
      dest_url: "http://new.invalid/events",
      dest_timeout_ms: 2222,
      route_event: "*",
      route_transform: "",
      max_attempts: 1,
      concurrency: 1,
    )
  write_file(path, new_toml)
  let assert Ok(_) = config_store.reload_with(path, no_env)

  let dead =
    wait_until(
      fn() {
        case storage.call_get_delivery(store, "dlv-removed-dest") {
          Ok(delivery) -> delivery.status == storage.DeadLetter
          Error(_) -> False
        }
      },
      5000,
    )
  assert dead
  let assert Ok(actual) = storage.call_get_delivery(store, "dlv-removed-dest")
  assert actual.attempts == 1
  assert actual.last_error == Some("unknown destination audit")
  let assert Ok(_) = storage.call_get_event(store, "evt-removed-dest")
  let assert Error(_) = process.receive(sent, 0)

  kill_pid(dispatcher_pid)
  kill_subject(store.subject)
  kill_subject(m.subject)
  restore_registry(saved_registry)
  restore_live(saved_live)
  restore_shutdown(saved_shutdown)
  let _ = simplifile.delete(path)
  Nil
}

fn seed_terminal_rows(conn: sqlight.Connection, now_ms: Int) -> Nil {
  let old = now_ms - 2 * 86_400_000
  let assert Ok(_) =
    sqlight.query(
      "insert into events
       (id, source, event_type, timestamp, received_at, payload, metadata)
       values (?, 'internal', 'ping', '2026-01-01T00:00:00.000Z', ?, '{}', '{}')",
      on: conn,
      with: [sqlight.text("evt-reload-old"), sqlight.int(old)],
      expecting: decode.success(Nil),
    )
  let assert Ok(_) =
    sqlight.query(
      "insert into deliveries
       (id, event_id, destination, status, attempts, next_attempt_at,
        last_attempt_at, last_error, created_at, updated_at)
       values (?, ?, 'audit', 'succeeded', 0, 0, null, null, ?, ?)",
      on: conn,
      with: [
        sqlight.text("dlv-reload-old"),
        sqlight.text("evt-reload-old"),
        sqlight.int(old),
        sqlight.int(old),
      ],
      expecting: decode.success(Nil),
    )
  Nil
}

pub fn dispatcher_applies_reloaded_retention_test() {
  let saved_live = config_store.current()
  let saved_registry = save_registry()
  let saved_shutdown = save_shutdown()
  let db_path = prepare_path("retention.db")
  remove_db(db_path)
  let now = clock.now_ms()
  let assert Ok(conn) = storage.connect(db_path)
  let assert Ok(_) = storage.migrate(conn)
  seed_terminal_rows(conn, now)
  let assert Ok(_) = sqlight.close(conn)

  let path = prepare_path("retention.toml")
  let old_toml =
    basic_toml(
      storage_path: db_path,
      max_body_bytes: 1024,
      source_path: "/events/internal",
      source_extra: "",
      dest_name: "audit",
      dest_url: "http://127.0.0.1:9/events",
      dest_timeout_ms: 1111,
      route_event: "*",
      route_transform: "",
      max_attempts: 1,
      concurrency: 1,
    )
  let assert Ok(old_cfg) = config.parse_with(old_toml, no_env)
  config_store.publish(old_cfg)

  let assert Ok(store) = storage.start(db_path)
  let assert Ok(m) = metrics.start()
  registry.put_store(store)
  registry.put_metrics(m)

  let assert Ok(actor.Started(pid: dispatcher_pid, ..)) =
    dispatcher.start_supervised(old_cfg, fn(_outgoing) {
      delivery.Status(200, None)
    })

  let new_toml =
    old_toml
    <> "\n[retention]\n"
    <> "succeeded_days = 1\n"
    <> "dead_letter_days = 1\n"
    <> "events_days = 1\n"
  write_file(path, new_toml)
  let assert Ok(_) = config_store.reload_with(path, no_env)

  let pruned =
    wait_until(
      fn() {
        case metrics.snapshot(m) {
          Ok(snap) ->
            snap.retention_deleted_deliveries >= 1
            && snap.retention_deleted_events >= 1
          Error(_) -> False
        }
      },
      5000,
    )
  assert pruned
  assert storage.call_list_deliveries(store, Some(storage.Succeeded), None, 10)
    == Ok([])
  assert storage.call_list_events(store, None, None, 10) == Ok([])

  kill_pid(dispatcher_pid)
  kill_subject(store.subject)
  kill_subject(m.subject)
  restore_registry(saved_registry)
  restore_live(saved_live)
  restore_shutdown(saved_shutdown)
  let _ = simplifile.delete(path)
  remove_db(db_path)
  Nil
}

pub fn reload_applies_transform_to_new_events_and_keeps_planned_payloads_test() {
  let saved_live = config_store.current()
  let path = prepare_path("transform-reload.toml")
  let old_toml =
    basic_toml(
      storage_path: ":memory:",
      max_body_bytes: 1024,
      source_path: "/events/internal",
      source_extra: "",
      dest_name: "audit",
      dest_url: "http://127.0.0.1:9/events",
      dest_timeout_ms: 1111,
      route_event: "*",
      route_transform: "[routes.transform]\nset.\"version\" = \"v1\"\n",
      max_attempts: 1,
      concurrency: 1,
    )
  write_file(path, old_toml)
  let assert Ok(old_cfg) = config.parse_with(old_toml, no_env)
  config_store.publish(old_cfg)
  let assert Ok(accepted_v1) =
    accept.normalize(
      old_cfg,
      "internal",
      "application/json",
      [],
      "{\"type\":\"ping\",\"version\":\"original\"}",
      "2026-01-01T00:00:00.000Z",
      "evt-reload-transform-v1",
    )
  let assert [planned_v1] = accepted_v1.deliveries
  let assert Some(payload_v1) = planned_v1.payload
  let assert Ok(envelope_v1) = event.parse_json(payload_v1)
  assert event.get_path(envelope_v1, "data.version") == Ok(event.String("v1"))

  let new_toml =
    basic_toml(
      storage_path: ":memory:",
      max_body_bytes: 1024,
      source_path: "/events/internal",
      source_extra: "",
      dest_name: "audit",
      dest_url: "http://127.0.0.1:9/events",
      dest_timeout_ms: 1111,
      route_event: "*",
      route_transform: "[routes.transform]\nset.\"version\" = \"v2\"\n",
      max_attempts: 1,
      concurrency: 1,
    )
  write_file(path, new_toml)
  let assert Ok(new_cfg) = config_store.reload_with(path, no_env)
  let assert Ok(accepted_v2) =
    accept.normalize(
      new_cfg,
      "internal",
      "application/json",
      [],
      "{\"type\":\"ping\",\"version\":\"original\"}",
      "2026-01-01T00:00:01.000Z",
      "evt-reload-transform-v2",
    )
  let assert [planned_v2] = accepted_v2.deliveries
  let assert Some(payload_v2) = planned_v2.payload
  let assert Ok(envelope_v2) = event.parse_json(payload_v2)
  assert event.get_path(envelope_v2, "data.version") == Ok(event.String("v2"))
  // Previously planned payload snapshot is not re-transformed.
  assert event.get_path(envelope_v1, "data.version") == Ok(event.String("v1"))

  restore_live(saved_live)
  let _ = simplifile.delete(path)
  Nil
}

pub fn sighup_during_shutdown_is_ignored_test() {
  let shutdown_calls = process.new_subject()
  let reload_calls = process.new_subject()
  shutdown.install_handler(fn() { process.send(shutdown_calls, True) }, fn() {
    process.send(reload_calls, True)
  })
  notify_sigterm()
  notify_sigterm()
  notify_sighup()
  let first_shutdown = process.receive(shutdown_calls, 1000)
  let duplicate_shutdown = process.receive(shutdown_calls, 0)
  let reloaded = process.receive(reload_calls, 0)
  restore_default_handler()

  assert first_shutdown == Ok(True)
  assert duplicate_shutdown == Error(Nil)
  assert reloaded == Error(Nil)
}

// ---------------------------------------------------------------------------
// Reloader request handshake / death race
// ---------------------------------------------------------------------------

/// 生存確認後に reloader が ack 前に落ちた場合、旧実装の send は黙って
/// 失われて Ok を返していた。ack 待ち + DOWN 検出 + 1 回再試行で失敗を
/// 検出し、metrics と `reloader_unavailable` ログを記録することを検証する。
pub fn request_reload_live_detects_reloader_death_before_ack_test() {
  let saved_registry = save_registry()
  let assert Ok(m) = metrics.start()
  registry.put_metrics(m)
  config_store.clear_reloader()

  let ready = process.new_subject()
  let pid =
    process.spawn_unlinked(fn() {
      let subject = process.new_subject()
      process.send(ready, subject)
      let _message = process.receive_forever(subject)
      Nil
    })
  let assert Ok(reloader) = process.receive(ready, 1000)
  register_reloader(reloader, pid)

  let logs =
    capture_output(fn() {
      let assert Error(config_store.ReloaderUnavailable) =
        config_store.request_reload_live()
      Nil
    })
  assert string.contains(logs, "config_reload_failed")
  assert string.contains(logs, "reloader_unavailable")
  let assert Ok(snap) = metrics.snapshot(m)
  assert snap.config_reload_failures == 1
  assert !process.is_alive(pid)

  kill_subject(m.subject)
  restore_registry(saved_registry)
  config_store.clear_reloader()
}

/// ack 前に落ちた最初の reloader から、現在登録されている置き換え先へ
/// 1 回だけ再試行して ack を受け取る。成功時は失敗 metric/ログを増やさない。
pub fn request_reload_live_retries_once_after_reloader_dies_before_ack_test() {
  let saved_registry = save_registry()
  let assert Ok(m) = metrics.start()
  registry.put_metrics(m)
  config_store.clear_reloader()

  let replacement_ready = process.new_subject()
  let replacement_pid =
    process.spawn_unlinked(fn() {
      let subject = process.new_subject()
      process.send(replacement_ready, subject)
      let message = process.receive_forever(subject)
      case message {
        config_store.ReloadWithAck(reply) -> process.send(reply, Nil)
        config_store.Reload -> Nil
      }
      process.sleep_forever()
    })
  let assert Ok(replacement_subject) = process.receive(replacement_ready, 1000)

  let dying_ready = process.new_subject()
  let dying_pid =
    process.spawn_unlinked(fn() {
      let subject = process.new_subject()
      process.send(dying_ready, subject)
      let _message = process.receive_forever(subject)
      register_reloader(replacement_subject, replacement_pid)
      Nil
    })
  let assert Ok(dying_subject) = process.receive(dying_ready, 1000)
  register_reloader(dying_subject, dying_pid)

  let logs =
    capture_output(fn() {
      assert config_store.request_reload_live() == Ok(Nil)
      Nil
    })
  assert !string.contains(logs, "config_reload_failed")
  assert !string.contains(logs, "reloader_unavailable")
  let assert Ok(snap) = metrics.snapshot(m)
  assert snap.config_reload_failures == 0
  assert !process.is_alive(dying_pid)
  assert process.is_alive(replacement_pid)

  kill_pid(replacement_pid)
  kill_subject(m.subject)
  restore_registry(saved_registry)
  config_store.clear_reloader()
}

/// 登録が死亡済み reloader を指したままの再起動ギャップ中(ReloaderMissing)
/// でも 50ms 後の 1 回再試行で新しく登録された reloader に ack を依頼して
/// 成功する。旧実装は ReloaderMissing を即失敗扱いしていた。
pub fn request_reload_live_retries_once_after_missing_during_restart_gap_test() {
  let saved_registry = save_registry()
  let assert Ok(m) = metrics.start()
  registry.put_metrics(m)
  config_store.clear_reloader()

  let replacement_ready = process.new_subject()
  let replacement_pid =
    process.spawn_unlinked(fn() {
      let subject = process.new_subject()
      process.send(replacement_ready, subject)
      let message = process.receive_forever(subject)
      case message {
        config_store.ReloadWithAck(reply) -> process.send(reply, Nil)
        config_store.Reload -> Nil
      }
      process.sleep_forever()
    })
  let assert Ok(replacement_subject) = process.receive(replacement_ready, 1000)

  // 再起動ギャップを再現: 登録は既に終了した reloader を指している。
  let dead_ready = process.new_subject()
  let dead_pid =
    process.spawn_unlinked(fn() {
      let subject = process.new_subject()
      process.send(dead_ready, subject)
    })
  let assert Ok(dead_subject) = process.receive(dead_ready, 1000)
  assert wait_until(fn() { !process.is_alive(dead_pid) }, 1000)
  register_reloader(dead_subject, dead_pid)

  // 最初の試行は即座に ReloaderMissing になる。requester が再試行 sleep に
  // 入ったことを確認してから Supervisor による再登録を再現する。
  let requester_started = process.new_subject()
  let result_subject = process.new_subject()
  let requester_pid =
    process.spawn_unlinked(fn() {
      process.send(requester_started, Nil)
      process.send(result_subject, config_store.request_reload_live())
    })
  assert process.receive(requester_started, 1000) == Ok(Nil)
  let status_key = atom.create("status")
  assert wait_for_waiting_status(requester_pid, status_key, 200)
  register_reloader(replacement_subject, replacement_pid)
  let result = process.receive(result_subject, 1000)
  assert result == Ok(Ok(Nil))
  let assert Ok(snap) = metrics.snapshot(m)
  assert snap.config_reload_failures == 0
  assert process.is_alive(replacement_pid)

  kill_pid(replacement_pid)
  kill_subject(m.subject)
  restore_registry(saved_registry)
  config_store.clear_reloader()
}

/// request_reload_live は reloader の処理完了 ack を待ってから Ok を返す。
pub fn request_reload_live_waits_for_reloader_ack_test() {
  let saved_registry = save_registry()
  let assert Ok(m) = metrics.start()
  registry.put_metrics(m)
  config_store.clear_reloader()

  let ready = process.new_subject()
  let started = process.new_subject()
  let actor_pid =
    process.spawn_unlinked(fn() {
      let subject = process.new_subject()
      let gate = process.new_subject()
      process.send(ready, #(subject, gate))
      let message = process.receive_forever(subject)
      case message {
        config_store.ReloadWithAck(reply) -> {
          process.send(started, Nil)
          let _ = process.receive_forever(gate)
          process.send(reply, Nil)
        }
        config_store.Reload -> Nil
      }
      process.sleep_forever()
    })
  let assert Ok(#(reloader_subject, gate)) = process.receive(ready, 1000)
  register_reloader(reloader_subject, actor_pid)

  let result_subject = process.new_subject()
  process.spawn_unlinked(fn() {
    process.send(result_subject, config_store.request_reload_live())
  })
  assert process.receive(started, 1000) == Ok(Nil)
  // reloader が ack する前は完了を返さない。
  assert process.receive(result_subject, 50) == Error(Nil)
  process.send(gate, Nil)
  assert process.receive(result_subject, 1000) == Ok(Ok(Nil))
  // 再試行は発生しない(依頼は 1 回のみ)。
  assert process.receive(started, 0) == Error(Nil)

  kill_pid(actor_pid)
  kill_subject(m.subject)
  restore_registry(saved_registry)
  config_store.clear_reloader()
}
