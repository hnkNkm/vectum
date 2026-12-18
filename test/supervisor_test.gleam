//// Supervisor 木の起動と障害復旧の検証。

import gleam/erlang/process
import gleam/option.{None}
import gleam/result
import gleam/string
import vectum/config
import vectum/config_store
import vectum/delivery
import vectum/log
import vectum/log_worker
import vectum/metrics
import vectum/registry
import vectum/storage
import vectum/supervisor

@external(erlang, "log_capture_ffi", "capture")
fn capture_output(body: fn() -> Nil) -> String

@external(erlang, "process_ffi", "links")
fn process_links(pid: process.Pid) -> List(process.Pid)

const config_path = "tmp/vectum-supervisor-test.toml"

/// `supervisor.start_tree` links the root supervisor to the calling process.
/// Unlink and kill it after each test so its managers cannot react to later
/// global config_store snapshots (and its children do not outlive the test).
fn cleanup_tree() -> Nil {
  let assert Ok(store) = registry.get_store()
  let assert Ok(store_pid) = process.subject_owner(store.subject)
  let sup_pid = case process_links(store_pid) {
    [pid] -> pid
    _ -> panic as "expected storage child linked to root supervisor"
  }
  process.unlink(sup_pid)
  process.kill(sup_pid)
  wait_until(fn() { !process.is_alive(sup_pid) }, 2000)
  config_store.clear_reloader()
  log.clear_worker()
  log.configure(config.default_log_config())
  Nil
}

const toml = "
[storage]
path = \":memory:\"

[[sources]]
name = \"internal\"
type_from_json = \"type\"

[[destinations]]
name = \"audit\"
url = \"http://127.0.0.1:9/events\"

[[routes]]
name = \"all\"
source = \"internal\"
event = \"*\"
destinations = [\"audit\"]
"

fn cfg() -> config.Config {
  let assert Ok(parsed) = config.parse_with(toml, fn(_) { Error(Nil) })
  parsed
}

fn stub_send(_outgoing: delivery.Outgoing) -> delivery.SendResult {
  delivery.Status(200, None)
}

/// Storage actor を強制 kill しても、Supervisor が再起動し、
/// registry 経由で新しい参照が手に入ること。
pub fn supervisor_restarts_storage_after_kill_test() {
  let assert Ok(_) = supervisor.start_tree(cfg(), config_path, stub_send)
  let assert Ok(store) = registry.get_store()
  let assert Ok(metrics_handle) = registry.get_metrics()

  let assert Ok(pid) = process.subject_owner(store.subject)
  let _ = metrics_handle
  process.kill(pid)
  // 再起動を poll で待つ(固定 sleep しない)
  wait_until(fn() { restarted_store_waiting(pid) }, 5000)

  // 再起動後の参照が取得でき、応答すること
  let assert Ok(restarted) = registry.get_store()
  let assert Ok(_) = storage.call_ping(restarted)

  // かつ別プロセスとして動いていること
  let assert Ok(new_pid) = process.subject_owner(restarted.subject)
  assert new_pid != pid

  let assert Ok(_) = storage.call_ping(restarted)
  cleanup_tree()
}

/// Metrics actor も同様に再起動されること。単独実行でも動くよう
/// 自分で監視木を起動する。
pub fn supervisor_restarts_metrics_after_kill_test() {
  let assert Ok(_) = supervisor.start_tree(cfg(), config_path, stub_send)
  let assert Ok(m) = registry.get_metrics()
  let assert Ok(pid) = process.subject_owner(m.subject)
  process.kill(pid)
  // 再起動を poll で待つ(固定 sleep しない)
  wait_until(fn() { restarted_metrics_waiting(pid) }, 5000)

  let assert Ok(restarted) = registry.get_metrics()
  // snapshot が応答すれば再起動済み(カウンタはリセットされる)
  let assert Ok(_) = metrics.snapshot(restarted)
  let assert Ok(new_pid) = process.subject_owner(restarted.subject)
  assert new_pid != pid
  cleanup_tree()
}

fn wait_until(cond: fn() -> Bool, timeout_ms: Int) -> Nil {
  case cond() || timeout_ms <= 0 {
    True -> Nil
    False -> {
      process.sleep(25)
      wait_until(cond, timeout_ms - 25)
    }
  }
}

/// kill した pid とは別プロセスの Store が応答するまで待つ条件。
fn restarted_store_waiting(dead: process.Pid) -> Bool {
  case registry.get_store() {
    Ok(candidate) ->
      case process.subject_owner(candidate.subject) {
        Ok(new_pid) ->
          new_pid != dead && storage.call_ping(candidate) |> result.is_ok
        Error(_) -> False
      }
    Error(_) -> False
  }
}

/// kill した pid とは別プロセスの Metrics が応答するまで待つ条件。
fn restarted_metrics_waiting(dead: process.Pid) -> Bool {
  case registry.get_metrics() {
    Ok(candidate) ->
      case process.subject_owner(candidate.subject) {
        Ok(new_pid) ->
          case new_pid != dead {
            False -> False
            True ->
              case metrics.snapshot(candidate) {
                Ok(_) -> True
                Error(_) -> False
              }
          }
        Error(_) -> False
      }
    Error(_) -> False
  }
}

/// Reloader は RootSupervisor の子として起動され、kill されても再起動されること。
pub fn supervisor_restarts_reloader_after_kill_test() {
  config_store.clear_reloader()
  let assert Ok(_) = supervisor.start_tree(cfg(), config_path, stub_send)
  let assert Ok(old_pid) = config_store.reloader_pid()
  assert process.is_alive(old_pid)
  process.kill(old_pid)
  wait_until(fn() { restarted_reloader_waiting(old_pid) }, 5000)
  let assert Ok(new_pid) = config_store.reloader_pid()
  assert new_pid != old_pid
  assert process.is_alive(new_pid)
  cleanup_tree()
}

fn restarted_reloader_waiting(dead: process.Pid) -> Bool {
  case config_store.reloader_pid() {
    Ok(new_pid) -> new_pid != dead && process.is_alive(new_pid)
    Error(_) -> False
  }
}

/// Logger は同期モードでも RootSupervisor の子として常に起動し、登録される。
/// kill されても再起動して新しい Pid を登録し、非同期ログが継続する。
pub fn supervisor_logger_restarts_and_reregisters_test() {
  log.clear_worker()
  log.configure(config.default_log_config())
  let async_cfg =
    config.Config(..cfg(), log: config.LogConfig(config.Info, True, 32))
  let logs =
    capture_output(fn() {
      let assert Ok(_) =
        supervisor.start_tree(async_cfg, config_path, stub_send)
      let assert Ok(first_pid) = log_worker.worker_pid()
      assert process.is_alive(first_pid)
      assert log.flush(2000) == True
      log.info([#("msg", "logger_before_restart")])
      assert log.flush(2000) == True

      process.kill(first_pid)
      wait_until(fn() { restarted_logger_waiting(first_pid) }, 5000)
      let assert Ok(second_pid) = log_worker.worker_pid()
      assert second_pid != first_pid
      assert process.is_alive(second_pid)

      // 再起動後も producer は新 Pid へ非同期出力できる。
      log.info([#("msg", "logger_after_restart")])
      assert log.flush(2000) == True
      cleanup_tree()
    })
  assert string.contains(logs, "\"msg\":\"logger_before_restart\"")
  assert string.contains(logs, "\"msg\":\"logger_after_restart\"")
  assert string.contains(logs, "\"level\":\"info\"")
  assert log_worker.worker_pid() == Error(Nil)
  log.configure(config.default_log_config())
}

fn restarted_logger_waiting(dead: process.Pid) -> Bool {
  case log_worker.worker_pid() {
    Ok(new_pid) -> new_pid != dead && process.is_alive(new_pid)
    Error(_) -> False
  }
}
