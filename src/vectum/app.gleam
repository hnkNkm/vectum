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
import vectum/destination_connections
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
    cli.Prune(path, dry_run, json, progress) ->
      ops_prune(path, dry_run, json, progress)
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
  // 起動直後のログから `[log]` 設定を反映する(supervisor 起動時にも再適用)。
  log.configure(parsed.log)
  // live snapshot を先に公開し、SIGHUP reload も常に旧設定と比較できるようにする。
  config_store.publish(parsed)
  shutdown.init()
  // listen 前にハンドラを入れる。起動直後の SIGTERM / SIGHUP も扱う。
  // SIGHUP は RootSupervisor 配下の supervised reloader に直列化して渡す。
  // reloader 起動前/再起動中の SIGHUP は reloader_unavailable として記録される。
  shutdown.install_handler(shutdown.run_shutdown_sequence, fn() {
    let _ = config_store.request_reload_live()
    Nil
  })
  // 全件復旧はプロセス起動時に一度だけ。actor 再起動では reaper に委ねる
  case storage.open_and_recover(parsed.storage.path, clock.now_ms()) {
    Ok(_) -> Nil
    Error(error) ->
      fail("failed to open storage " <> parsed.storage.path <> ": " <> error)
  }
  case supervisor.start_tree(parsed, path, destination_connections.send) {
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
/// --json は結果を 1 行 JSON にし、--progress はライブ実行中にバッチごとの
/// 累計件数を stderr へ出す。
fn ops_prune(path: String, dry_run: Bool, json: Bool, progress: Bool) -> Nil {
  case config.load_retention(path) {
    Error(ConfigError(messages)) -> halt_config_error(path, messages)
    Ok(#(storage_path, retention)) ->
      case storage.retention_enabled(retention) {
        False ->
          case json {
            True ->
              io.println(cli.format_prune_json(
                storage.PruneCounts(succeeded: 0, dead_letter: 0, events: 0),
                dry_run,
              ))
            False ->
              io.println(
                "no retention configured: set [retention] succeeded_days / "
                <> "dead_letter_days / events_days to values > 0 to prune",
              )
          }
        True -> {
          case dry_run {
            True -> {
              // dry-run は読み取り専用接続のみを使い、migrate / WAL 設定 /
              // 新規 DB 作成などの書き込み・スキーマ変更を行わない。
              let store = require_prune_store(storage_path, True)
              let now_ms = clock.now_ms()
              case storage.call_prune_dry_run(store, now_ms, retention) {
                Ok(counts) -> io.println(prune_result_text(counts, True, json))
                Error(error) ->
                  fail("failed to prune: " <> string.inspect(error))
              }
            }
            False -> {
              let store = require_prune_store(storage_path, False)
              let now_ms = clock.now_ms()
              // 手動 prune も自動 prune と同じ有界バッチで実行し、
              // 1 トランザクションで長時間 write lock を保持しない。
              let on_progress: fn(storage.PruneCounts) -> Nil = case progress {
                True -> fn(counts) {
                  io.println_error(cli.format_prune_progress(counts))
                }
                False -> fn(_counts) { Nil }
              }
              case
                prune_batch_loop_with_progress(
                  fn() {
                    storage.call_prune_batch(
                      store,
                      now_ms,
                      retention,
                      storage.prune_batch_size,
                    )
                  },
                  storage.PruneCounts(succeeded: 0, dead_letter: 0, events: 0),
                  on_progress,
                )
              {
                Ok(totals) -> io.println(prune_result_text(totals, False, json))
                Error(#(partial, error)) ->
                  fail(prune_partial_failure_message(partial, error))
              }
            }
          }
        }
      }
  }
}

fn prune_result_text(
  counts: storage.PruneCounts,
  dry_run: Bool,
  json: Bool,
) -> String {
  case json {
    True -> cli.format_prune_json(counts, dry_run)
    False -> cli.format_prune(counts, dry_run)
  }
}

/// 手動 prune のバッチ実行ループ。各 `call_prune_batch` は独立した
/// トランザクションで、`more` が False になるまで繰り返す。途中の
/// storage エラーはコミット済みの累計件数と一緒に返す(部分削除を
/// 成功扱いにも無かったことにもしない)。
pub fn prune_batch_loop(
  fetch: fn() -> Result(storage.PruneBatchOutcome, sqlight.Error),
  totals: storage.PruneCounts,
) -> Result(storage.PruneCounts, #(storage.PruneCounts, sqlight.Error)) {
  prune_batch_loop_with_progress(fetch, totals, fn(_counts) { Nil })
}

/// `prune_batch_loop` の進捗コールバック付き版。1 バッチ完了ごとに累計件数で
/// 呼ぶ。storage エラー時はコミット済みの累計件数を返し、失敗バッチでは
/// コールバックを呼ばない。
pub fn prune_batch_loop_with_progress(
  fetch: fn() -> Result(storage.PruneBatchOutcome, sqlight.Error),
  totals: storage.PruneCounts,
  on_progress: fn(storage.PruneCounts) -> Nil,
) -> Result(storage.PruneCounts, #(storage.PruneCounts, sqlight.Error)) {
  case fetch() {
    Ok(batch) -> {
      let storage.PruneCounts(succeeded:, dead_letter:, events:) = batch.counts
      let accumulated =
        storage.PruneCounts(
          succeeded: totals.succeeded + succeeded,
          dead_letter: totals.dead_letter + dead_letter,
          events: totals.events + events,
        )
      on_progress(accumulated)
      case batch.more {
        True -> prune_batch_loop_with_progress(fetch, accumulated, on_progress)
        False -> Ok(accumulated)
      }
    }
    Error(error) -> Error(#(totals, error))
  }
}

/// バッチ途中で失敗したときの CLI エラーメッセージ。既にコミットされた
/// 削除件数を明記し、部分削除を隠さない。
pub fn prune_partial_failure_message(
  partial: storage.PruneCounts,
  error: sqlight.Error,
) -> String {
  let storage.PruneCounts(succeeded:, dead_letter:, events:) = partial
  "failed to prune (partially deleted "
  <> int.to_string(succeeded + dead_letter)
  <> " deliveries and "
  <> int.to_string(events)
  <> " events): "
  <> string.inspect(error)
}

/// read-only 運用系の store。migrate や WAL 設定を行わない `mode=ro` 接続。
fn require_readonly_store(storage_path: String) -> storage.Store {
  case storage.start_readonly(storage_path) {
    Ok(store) -> store
    Error(error) ->
      fail("failed to open storage " <> storage_path <> " read-only: " <> error)
  }
}

/// prune 用の store を開く。dry-run は読み取り専用接続を使い、migrate・
/// WAL 設定・新規 DB 作成を行わない。live prune は migrate 済みの通常 store を使う。
pub fn open_prune_store(
  storage_path: String,
  dry_run: Bool,
) -> Result(storage.Store, String) {
  case dry_run {
    True ->
      case storage.start_readonly(storage_path) {
        Ok(store) -> Ok(store)
        Error(error) ->
          Error(
            "failed to open storage " <> storage_path <> " read-only: " <> error,
          )
      }
    False ->
      case storage.start(storage_path) {
        Ok(store) -> Ok(store)
        Error(error) ->
          Error("failed to open storage " <> storage_path <> ": " <> error)
      }
  }
}

fn require_prune_store(storage_path: String, dry_run: Bool) -> storage.Store {
  case open_prune_store(storage_path, dry_run) {
    Ok(store) -> store
    Error(message) -> fail(message)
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
