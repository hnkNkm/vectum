import gleam/erlang/process
import gleam/int
import gleam/io
import gleam/list
import gleam/option.{type Option}
import gleam/string
import mist
import sqlight
import vectum/cli
import vectum/clock
import vectum/config.{ConfigError}
import vectum/config_store
import vectum/delivery
import vectum/env
import vectum/id
import vectum/ingress
import vectum/log
import vectum/replay
import vectum/shutdown
import vectum/storage
import vectum/supervisor

pub fn run_command(arguments: List(String)) -> Nil {
  case cli.parse(arguments) {
    cli.Help -> io.println(cli.help_text())
    cli.Usage(message) -> {
      io.println_error(message)
      io.println_error(cli.help_text())
      env.halt(2)
    }
    cli.Validate(path) -> validate(path)
    cli.Run(path) -> run_server(path)
    cli.DeadList(path) -> dead_list(path)
    cli.DeadRetry(path, id) -> dead_retry(path, id)
    cli.DeadDelete(path, id) -> dead_delete(path, id)
    cli.Status(path) -> ops_status(path)
    cli.EventsList(path, source, event_type, limit) ->
      ops_events_list(path, source, event_type, limit)
    cli.EventsShow(path, id) -> ops_events_show(path, id)
    cli.EventsReplay(path, id) -> ops_events_replay(path, id)
    cli.DeliveriesList(path, status, destination, limit) ->
      ops_deliveries_list(path, status, destination, limit)
    cli.DeliveriesShow(path, id) -> ops_deliveries_show(path, id)
    cli.Prune(path, dry_run) -> ops_prune(path, dry_run)
  }
}

pub fn validate(path: String) -> Nil {
  case config.load(path) {
    Ok(parsed) -> {
      print_warnings(parsed)
      io.println(
        "ok: "
        <> path
        <> " ("
        <> int.to_string(list.length(parsed.sources))
        <> " sources, "
        <> int.to_string(list.length(parsed.destinations))
        <> " destinations, "
        <> int.to_string(list.length(parsed.routes))
        <> " routes)",
      )
    }
    Error(ConfigError(messages)) -> halt_config_error(path, messages)
  }
}

pub fn run_server(path: String) -> Nil {
  let parsed = require_config(path)
  print_warnings(parsed)
  // live snapshot を先に公開し、SIGHUP reload も常に旧設定と比較できるようにする。
  config_store.publish(parsed)
  shutdown.init()
  // listen 前にハンドラを入れる。起動直後の SIGTERM / SIGHUP も扱う。
  // SIGHUP は reloader に直列化して渡し、起動時に解決した path を読み直す。
  case config_store.start_reloader(path) {
    Ok(#(reloader, _reloader_pid)) ->
      shutdown.install_handler(shutdown.run_shutdown_sequence, fn() {
        config_store.request_reload(reloader)
      })
    Error(config_store.ReloaderStartTimeout) ->
      fail("failed to start config reloader: ready timeout")
  }
  // 全件復旧はプロセス起動時に一度だけ。actor 再起動では reaper に委ねる
  case storage.open_and_recover(parsed.storage.path, clock.now_ms()) {
    Ok(_) -> Nil
    Error(error) ->
      fail("failed to open storage " <> parsed.storage.path <> ": " <> error)
  }
  case supervisor.start_tree(parsed, delivery.send) {
    Ok(_) -> Nil
    Error(error) -> fail("failed to start services: " <> error)
  }
  case
    ingress.service_from_registry()
    |> mist.new
    |> mist.bind(parsed.server.host)
    |> mist.port(parsed.server.port)
    |> mist.start
  {
    Ok(_) -> Nil
    Error(error) ->
      fail(
        "failed to bind "
        <> parsed.server.host
        <> ":"
        <> int.to_string(parsed.server.port)
        <> ": "
        <> string.inspect(error),
      )
  }
  log.info([
    #("msg", "listening"),
    #("host", parsed.server.host),
    #("port", int.to_string(parsed.server.port)),
    #("config", path),
  ])
  process.sleep_forever()
}

fn dead_list(path: String) -> Nil {
  let store = require_dead_store(path)
  case storage.call_list_dead(store) {
    Ok(items) -> io.println(cli.format_dead(items))
    Error(error) ->
      fail("failed to list dead letters: " <> string.inspect(error))
  }
}

fn dead_retry(path: String, id: String) -> Nil {
  let store = require_dead_store(path)
  case storage.call_retry_dead(store, id, clock.now_ms()) {
    Ok(0) -> fail("no dead-letter delivery with id " <> id)
    Ok(_) -> io.println("requeued " <> id)
    Error(error) ->
      fail("failed to retry " <> id <> ": " <> string.inspect(error))
  }
}

fn dead_delete(path: String, id: String) -> Nil {
  let store = require_dead_store(path)
  case storage.call_delete_dead(store, id) {
    Ok(0) -> fail("no dead-letter delivery with id " <> id)
    Ok(_) -> io.println("deleted " <> id)
    Error(error) ->
      fail("failed to delete " <> id <> ": " <> string.inspect(error))
  }
}

/// dead-letter 系は `[storage] path` のみ読む。secret 検証エラー時も操作できる。
fn require_dead_store(path: String) -> storage.Store {
  require_store(ops_storage_path(path))
}

/// `vectum prune`: `[retention]` の保持日数を過ぎた terminal な Delivery と
/// 孤児 Event を削除する。HMAC secret 不要で `[storage] path` + `[retention]`
/// だけ読む(config.load_retention)。--dry-run は削除せず件数だけ表示する。
fn ops_prune(path: String, dry_run: Bool) -> Nil {
  case config.load_retention(path) {
    Error(ConfigError(messages)) -> halt_config_error(path, messages)
    Ok(#(storage_path, retention)) ->
      case storage.retention_enabled(retention) {
        False ->
          io.println(
            "no retention configured: set [retention] succeeded_days / "
            <> "dead_letter_days / events_days to values > 0 to prune",
          )
        True -> {
          let store = require_store(storage_path)
          let result = case dry_run {
            True -> storage.call_prune_dry_run(store, clock.now_ms(), retention)
            False -> storage.call_prune(store, clock.now_ms(), retention)
          }
          case result {
            Ok(counts) -> io.println(cli.format_prune(counts, dry_run))
            Error(error) -> fail("failed to prune: " <> string.inspect(error))
          }
        }
      }
  }
}

/// read-only 運用系の store。migrate や WAL 設定を行わない `mode=ro` 接続。
fn require_readonly_store(storage_path: String) -> storage.Store {
  case storage.start_readonly(storage_path) {
    Ok(store) -> store
    Error(error) ->
      fail("failed to open storage " <> storage_path <> " read-only: " <> error)
  }
}

/// 運用系コマンドの storage path 解決。失敗時は設定エラーを出して終了する。
fn ops_storage_path(path: String) -> String {
  case config.load_storage_path(path) {
    Ok(storage_path) -> storage_path
    Error(ConfigError(messages)) -> halt_config_error(path, messages)
  }
}

fn ops_status(path: String) -> Nil {
  let storage_path = ops_storage_path(path)
  let store = require_readonly_store(storage_path)
  case storage.call_status_snapshot(store) {
    Ok(snapshot) ->
      io.println(cli.format_status(storage_path, snapshot, clock.now_ms()))
    Error(error) -> fail("failed to read status: " <> string.inspect(error))
  }
}

fn ops_events_list(
  path: String,
  source: Option(String),
  event_type: Option(String),
  limit: Int,
) -> Nil {
  let store = require_readonly_store(ops_storage_path(path))
  case storage.call_list_events(store, source, event_type, limit) {
    Ok(events) -> io.println(cli.format_events(events))
    Error(error) -> fail("failed to list events: " <> string.inspect(error))
  }
}

fn ops_events_show(path: String, id: String) -> Nil {
  let store = require_readonly_store(ops_storage_path(path))
  case storage.call_get_event(store, id) {
    Ok(event) ->
      case storage.call_list_event_deliveries(store, id) {
        Ok(deliveries) -> io.println(cli.format_event_show(event, deliveries))
        Error(error) ->
          fail(
            "failed to load deliveries for event "
            <> id
            <> ": "
            <> string.inspect(error),
          )
      }
    Error(error) -> fail(events_show_error_message(id, error))
  }
}

/// `events show` の Event 読み出しエラーを CLI の表示メッセージにする。
/// 欠損時は従来の `no event with id <id>` を維持する。
pub fn events_show_error_message(
  id: String,
  error: storage.EventReadError,
) -> String {
  case error {
    storage.EventNotFound -> "no event with id " <> id
    storage.EventCorrupt(detail) ->
      "failed to load event " <> id <> ": corrupt event: " <> detail
    storage.EventUnavailable(error) ->
      "failed to load event " <> id <> ": " <> string.inspect(error)
  }
}

/// `vectum events replay <event-id>` (#32)。保存済み Event を新しい Event ID で
/// clone し、現行 routes で再評価した pending Delivery を 1 トランザクションで
/// 追加する。元 Event / Delivery は変更しない。書き込みコマンドなので通常の
/// migrate 済み store を使い、secret は要求しない(config.load_replay)。
fn ops_events_replay(path: String, event_id: String) -> Nil {
  case config.load_replay(path) {
    Error(ConfigError(messages)) -> halt_config_error(path, messages)
    Ok(replay_config) -> {
      let store = require_store(replay_config.storage.path)
      let now_ms = clock.now_ms()
      case
        replay.execute(
          replay_config,
          store,
          event_id,
          now_ms,
          clock.rfc3339_from_ms(now_ms),
          id.event_id(),
        )
      {
        Ok(replayed) -> io.println(cli.format_replay(replayed))
        Error(error) -> fail(replay.error_message(error))
      }
    }
  }
}

fn ops_deliveries_list(
  path: String,
  status: Option(storage.DeliveryStatus),
  destination: Option(String),
  limit: Int,
) -> Nil {
  let store = require_readonly_store(ops_storage_path(path))
  case storage.call_list_deliveries(store, status, destination, limit) {
    Ok(deliveries) -> io.println(cli.format_deliveries(deliveries))
    Error(error) -> fail("failed to list deliveries: " <> string.inspect(error))
  }
}

fn ops_deliveries_show(path: String, id: String) -> Nil {
  let store = require_readonly_store(ops_storage_path(path))
  case storage.call_get_delivery(store, id) {
    Ok(delivery) -> io.println(cli.format_deliveries([delivery]))
    Error(sqlight.SqlightError(sqlight.Notfound, _, _)) ->
      fail("no delivery with id " <> id)
    Error(error) ->
      fail("failed to load delivery " <> id <> ": " <> string.inspect(error))
  }
}

fn require_config(path: String) -> config.Config {
  case config.load(path) {
    Ok(parsed) -> parsed
    Error(ConfigError(messages)) -> halt_config_error(path, messages)
  }
}

/// 設定読み込みエラーを stderr に表示し、終了コード 1 で halt する。
fn halt_config_error(path: String, messages: List(String)) -> a {
  print_errors(path, messages)
  env.halt(1)
  panic as "unreachable"
}

fn require_store(path: String) -> storage.Store {
  case storage.start(path) {
    Ok(store) -> store
    Error(error) -> fail("failed to open storage " <> path <> ": " <> error)
  }
}

fn print_errors(path: String, messages: List(String)) -> Nil {
  io.println_error("invalid config: " <> path)
  list.each(messages, fn(message) { io.println_error("- " <> message) })
}

fn print_warnings(parsed: config.Config) -> Nil {
  list.each(parsed.warnings, fn(warning) {
    io.println_error("warning: " <> warning)
  })
}

fn fail(message: String) -> a {
  io.println_error(message)
  env.halt(1)
  panic as "unreachable"
}
