//// NATS / MQTT Source worker の共通実行基盤。
////
//// selector による worker コマンド / manager 監視 / 200ms tick、socket の
//// 起動・再起動・max_bytes 更新・close、shutdown/accept_guard ラッパー、
//// 共通ログ・拒否ヘルパーを提供する。transport 固有のイベント解釈と
//// ingest/ACK は各 adapter module の Ops コールバックに残す。

import gleam/dynamic.{type Dynamic}
import gleam/erlang/atom
import gleam/erlang/process.{type Pid, type Selector}
import gleam/int
import gleam/list
import gleam/option.{type Option, None, Some}
import gleam/string
import vectum/clock
import vectum/config.{type Config, type Source, MqttSource, NatsSource}
import vectum/config_store
import vectum/ingest
import vectum/log
import vectum/metrics
import vectum/registry
import vectum/shutdown
import vectum/source_error
import vectum/source_event

const poll_interval_ms = 200

/// 受信メッセージをまとめて永続化する source batch の上限。
/// 1 件目は上限を超えても受け入れ、追加直後に flush する。
pub const source_batch_max_items = 32

pub const source_batch_max_bytes = 4_194_304

pub const source_batch_wait_ms = 2

pub type Kind {
  Nats
  Mqtt
}

pub type State {
  State(
    config: Config,
    source: Source,
    socket: Option(Pid),
    max_bytes_sent: Int,
    socket_start_failures: Int,
    next_socket_start_ms: Int,
    /// 異常終了した接続プロセスの連続回数。安定稼働後にリセットする。
    socket_exit_failures: Int,
    /// 現在の接続プロセスの起動時刻(ms)。未起動は 0。
    socket_started_at_ms: Int,
  )
}

pub type SocketStart {
  SocketStarted(pid: Pid)
  SocketFailed(reason: source_error.SourceError)
  SocketSkipped
}

pub type Ops(event) {
  Ops(
    kind: Kind,
    broker_of: fn(Source) -> String,
    connecting_fields: fn(Source) -> List(#(String, String)),
    socket_start: fn(Config, Source, Pid) -> SocketStart,
    socket_is_alive: fn(Pid) -> Bool,
    socket_set_max_bytes: fn(Pid, Int) -> Nil,
    socket_close: fn(Pid) -> Nil,
    resume: fn(Pid) -> Nil,
    decode_event: fn(Dynamic) -> Result(event, Nil),
    handle_event: fn(State, event) -> Nil,
    /// batch 可能なら payload バイト数、即時処理なら None。
    batchable: fn(event) -> Option(Int),
    handle_batch: fn(State, List(event)) -> Nil,
    drop_batch: fn(State, List(event)) -> Nil,
  )
}

type PendingBatch(event) {
  PendingBatch(items: List(event), count: Int, bytes: Int, deadline_ms: Int)
}

type Msg {
  Raw(Dynamic)
  WorkerCmd(source_event.WorkerCommand)
  ManagerDown
}

@external(erlang, "vectum_ffi", "run_guarded_value")
fn run_guarded_value(body: fn() -> a, after: fn() -> Nil) -> Result(a, Nil)

pub fn run(
  config: Config,
  source: Source,
  manager: Pid,
  ops: Ops(event),
) -> Nil {
  let manager_monitor = process.monitor(manager)
  let selector =
    process.new_selector()
    |> process.select_other(fn(dynamic) { Raw(dynamic) })
    |> process.select_record(
      atom.create("vectum_worker_cmd"),
      1,
      decode_worker_cmd,
    )
    |> process.select_specific_monitor(manager_monitor, fn(_) { ManagerDown })
  let state =
    State(
      config:,
      source:,
      socket: None,
      max_bytes_sent: 0,
      socket_start_failures: 0,
      next_socket_start_ms: 0,
      socket_exit_failures: 0,
      socket_started_at_ms: 0,
    )
    |> start_socket(ops)
  loop(state, selector, ops, None)
}

fn decode_worker_cmd(dynamic: Dynamic) -> Msg {
  case source_event.decode_worker_command(dynamic) {
    Ok(command) -> WorkerCmd(command)
    Error(_) -> WorkerCmd(source_event.Unknown)
  }
}

fn loop(
  state: State,
  selector: Selector(Msg),
  ops: Ops(event),
  pending: Option(PendingBatch(event)),
) -> Nil {
  let timeout =
    batch_receive_timeout(
      pending_deadline(pending),
      clock.now_ms(),
      poll_interval_ms,
    )
  case process.selector_receive(selector, timeout) {
    Ok(Raw(dynamic)) -> {
      let pending = flush_if_due(state, ops, pending)
      let pending = case ops.decode_event(dynamic) {
        Ok(event) ->
          case ops.batchable(event) {
            Some(item_bytes) ->
              add_to_batch(state, ops, pending, event, item_bytes)
            None -> {
              flush_batch(state, ops, pending)
              ops.handle_event(state, event)
              None
            }
          }
        Error(_) -> {
          flush_batch(state, ops, pending)
          None
        }
      }
      resume_socket(state.socket, ops)
      loop(state, selector, ops, pending)
    }
    Ok(WorkerCmd(source_event.Stop)) -> {
      // pending batch は永続化も ACK もせず破棄する。shutdown 中の停止では
      // flush 経路と同じ drop ログを元の受信順で残す。
      drop_pending_on_shutdown(state, ops, pending)
      close_socket(state.socket, ops)
      Nil
    }
    Ok(WorkerCmd(source_event.Unknown)) -> loop(state, selector, ops, pending)
    Ok(ManagerDown) -> {
      drop_pending_on_shutdown(state, ops, pending)
      close_socket(state.socket, ops)
      Nil
    }
    Error(Nil) -> {
      let pending = flush_if_due(state, ops, pending)
      let state = tick(state, ops)
      loop(state, selector, ops, pending)
    }
  }
}

/// selector の待ち時間。pending batch があれば wait deadline までの残り時間を
/// poll_interval_ms で上界にする。
pub fn batch_receive_timeout(
  deadline_ms: Option(Int),
  now_ms: Int,
  poll_ms: Int,
) -> Int {
  case deadline_ms {
    None -> poll_ms
    Some(deadline) -> int.min(poll_ms, int.max(deadline - now_ms, 0))
  }
}

/// 既存 batch に次の 1 件を足すと上限を超えるか(先頭の 1 件は常に許可)。
pub fn batch_should_flush_before(
  count: Int,
  bytes: Int,
  next_bytes: Int,
) -> Bool {
  case count <= 0 {
    True -> False
    False ->
      count >= source_batch_max_items
      || bytes + next_bytes > source_batch_max_bytes
  }
}

/// 追加後の batch が即時 flush の上限に達したか。
pub fn batch_reached_limit(count: Int, bytes: Int) -> Bool {
  count >= source_batch_max_items || bytes >= source_batch_max_bytes
}

fn pending_deadline(pending: Option(PendingBatch(event))) -> Option(Int) {
  case pending {
    None -> None
    Some(PendingBatch(deadline_ms:, ..)) -> Some(deadline_ms)
  }
}

fn flush_if_due(
  state: State,
  ops: Ops(event),
  pending: Option(PendingBatch(event)),
) -> Option(PendingBatch(event)) {
  case pending {
    None -> None
    Some(PendingBatch(deadline_ms:, ..) as batch) ->
      case clock.now_ms() >= deadline_ms {
        True -> {
          flush_batch(state, ops, Some(batch))
          None
        }
        False -> Some(batch)
      }
  }
}

fn add_to_batch(
  state: State,
  ops: Ops(event),
  pending: Option(PendingBatch(event)),
  event: event,
  item_bytes: Int,
) -> Option(PendingBatch(event)) {
  let now = clock.now_ms()
  case pending {
    None -> start_batch(state, ops, event, item_bytes, now)
    Some(PendingBatch(items:, count:, bytes:, deadline_ms:) as batch) ->
      case batch_should_flush_before(count, bytes, item_bytes) {
        True -> {
          flush_batch(state, ops, Some(batch))
          start_batch(state, ops, event, item_bytes, now)
        }
        False -> {
          let next =
            PendingBatch(
              items: [event, ..items],
              count: count + 1,
              bytes: bytes + item_bytes,
              deadline_ms:,
            )
          case batch_reached_limit(next.count, next.bytes) {
            True -> {
              flush_batch(state, ops, Some(next))
              None
            }
            False -> Some(next)
          }
        }
      }
  }
}

fn start_batch(
  state: State,
  ops: Ops(event),
  event: event,
  item_bytes: Int,
  now: Int,
) -> Option(PendingBatch(event)) {
  let batch =
    PendingBatch(
      items: [event],
      count: 1,
      bytes: item_bytes,
      deadline_ms: now + source_batch_wait_ms,
    )
  case batch_reached_limit(batch.count, batch.bytes) {
    True -> {
      flush_batch(state, ops, Some(batch))
      None
    }
    False -> Some(batch)
  }
}

fn flush_batch(
  state: State,
  ops: Ops(event),
  pending: Option(PendingBatch(event)),
) -> Nil {
  case pending {
    None -> Nil
    Some(PendingBatch(items:, ..)) -> {
      let events = list.reverse(items)
      // guard を取ってから停止フラグを確認する。shutdown が flag を立てて
      // active_accepts 0 を観測する前に、この batch の persist / drop が
      // 始まらない(または完了しない)ことを保証する。guard 内で停止中なら
      // pending を永続化も ACK もせず drop する。
      case
        run_guarded_value(
          fn() {
            shutdown.with_accept_guard(fn() {
              case shutdown.is_shutting_down() {
                True -> ops.drop_batch(state, events)
                False -> ops.handle_batch(state, events)
              }
            })
          },
          fn() { Nil },
        )
      {
        Ok(_) -> Nil
        Error(_) ->
          log_adapter_error(
            ops.kind,
            state.source.name,
            ops.broker_of(state.source),
            "message processing panicked",
          )
      }
    }
  }
}

fn drop_pending_on_shutdown(
  state: State,
  ops: Ops(event),
  pending: Option(PendingBatch(event)),
) -> Nil {
  case pending {
    None -> Nil
    Some(PendingBatch(items:, ..)) -> {
      let events = list.reverse(items)
      // flush_batch と同じく guard 取得後に停止フラグを確認し、drop 中の panic も
      // adapter error として閉じ込める。停止処理は drain 対象の guard 内で行う。
      case
        run_guarded_value(
          fn() {
            shutdown.with_accept_guard(fn() {
              case shutdown.is_shutting_down() {
                True -> ops.drop_batch(state, events)
                False -> Nil
              }
            })
          },
          fn() { Nil },
        )
      {
        Ok(_) -> Nil
        Error(_) ->
          log_adapter_error(
            ops.kind,
            state.source.name,
            ops.broker_of(state.source),
            "message processing panicked",
          )
      }
    }
  }
}

pub fn kind_prefix(kind: Kind) -> String {
  case kind {
    Nats -> "nats"
    Mqtt -> "mqtt"
  }
}

fn target_field(kind: Kind) -> String {
  case kind {
    Nats -> "subject"
    Mqtt -> "topic"
  }
}

pub fn broker_of(kind: Kind, source: Source) -> String {
  case kind, source.adapter {
    Nats, NatsSource(broker:, ..) -> broker
    Mqtt, MqttSource(broker:, ..) -> broker
    _, _ -> ""
  }
}

pub fn log_connected(kind: Kind, source_name: String, broker: String) -> Nil {
  log.info([
    #("msg", kind_prefix(kind) <> "_connected"),
    #("source", source_name),
    #("broker", broker),
  ])
}

pub fn log_disconnected(
  kind: Kind,
  source_name: String,
  broker: String,
  reason: String,
) -> Nil {
  log.error([
    #("msg", kind_prefix(kind) <> "_disconnected"),
    #("source", source_name),
    #("broker", broker),
    #("reason", reason),
  ])
}

pub fn log_reconnecting(
  kind: Kind,
  source_name: String,
  broker: String,
  reason: String,
  backoff_ms: Int,
) -> Nil {
  log.info([
    #("msg", kind_prefix(kind) <> "_reconnecting"),
    #("source", source_name),
    #("broker", broker),
    #("reason", reason),
    #("backoff_ms", int.to_string(backoff_ms)),
  ])
}

pub fn log_adapter_error(
  kind: Kind,
  source_name: String,
  broker: String,
  reason: String,
) -> Nil {
  log.error([
    #("msg", kind_prefix(kind) <> "_error"),
    #("source", source_name),
    #("broker", broker),
    #("reason", reason),
  ])
}

pub fn log_message_dropped(
  kind: Kind,
  source_name: String,
  target: String,
  reason: String,
) -> Nil {
  log.info([
    #("msg", kind_prefix(kind) <> "_message_dropped"),
    #("source", source_name),
    #(target_field(kind), target),
    #("reason", reason),
  ])
}

pub fn log_message_rejected(
  kind: Kind,
  source_name: String,
  target: String,
  status: Int,
  reason: String,
) -> Nil {
  log.error([
    #("msg", kind_prefix(kind) <> "_message_rejected"),
    #("source", source_name),
    #(target_field(kind), target),
    #("status", string.inspect(status)),
    #("reason", reason),
  ])
}

pub fn log_storage_unavailable(
  kind: Kind,
  source_name: String,
  target: String,
) -> Nil {
  log.error([
    #("msg", kind_prefix(kind) <> "_message_rejected"),
    #("source", source_name),
    #(target_field(kind), target),
    #("reason", "storage unavailable"),
  ])
}

/// Metrics actor が生存していれば Some、再起動中など不在なら None。
/// source の永続化は Store だけで続行し、計測はベストエフォートにする。
pub fn optional_metrics() -> Option(metrics.Metrics) {
  case registry.get_metrics_alive() {
    Ok(metrics) -> Some(metrics)
    Error(_) -> None
  }
}

pub fn reject_with_metrics(
  kind: Kind,
  source_name: String,
  target: String,
  metrics: metrics.Metrics,
  status: Int,
  reason: String,
) -> Nil {
  reject_with_optional_metrics(
    kind,
    source_name,
    target,
    Some(metrics),
    status,
    reason,
  )
}

/// 拒否ログは常に出し、Metrics が不在なら計測だけ省略する。
pub fn reject_with_optional_metrics(
  kind: Kind,
  source_name: String,
  target: String,
  metrics: Option(metrics.Metrics),
  status: Int,
  reason: String,
) -> Nil {
  log_message_rejected(kind, source_name, target, status, reason)
  let _ = ingest.reject_optional(metrics, source_name, status, reason)
  Nil
}

pub fn reject_transport(
  kind: Kind,
  state: State,
  target: String,
  status: Int,
  reason: String,
  size: Int,
) -> Nil {
  log.error([
    #("msg", kind_prefix(kind) <> "_message_rejected"),
    #("source", state.source.name),
    #(target_field(kind), target),
    #("status", string.inspect(status)),
    #("reason", reason),
    #("size", string.inspect(size)),
  ])
  reject_with_registry_or_log(state.source.name, status, reason)
}

pub fn reject_without_registry(
  kind: Kind,
  state: State,
  target: String,
  status: Int,
  reason: String,
) -> Nil {
  log_message_rejected(kind, state.source.name, target, status, reason)
  reject_with_registry_or_log(state.source.name, status, reason)
}

fn reject_with_registry_or_log(
  source_name: String,
  status: Int,
  reason: String,
) -> Nil {
  case registry.get_metrics_alive() {
    Ok(metrics) -> {
      let _ = ingest.reject(metrics, source_name, status, reason)
      Nil
    }
    Error(_) -> {
      log.error([
        #("msg", "event_rejected"),
        #("source", source_name),
        #("reason", reason),
        #("status", string.inspect(status)),
      ])
      Nil
    }
  }
}

pub fn run_admitted(body: fn() -> a) -> Result(a, Nil) {
  run_guarded_value(fn() { shutdown.with_accept_guard(body) }, fn() { Nil })
}

pub fn current_config(fallback: Config) -> Config {
  case config_store.current() {
    Ok(config) -> config
    Error(_) -> fallback
  }
}

/// source_start 失敗後の再試行 delay(failures 回数目安、250..5000ms の capped backoff)。
pub fn socket_start_retry_delay_ms(failures: Int) -> Int {
  socket_start_retry_delay_loop(failures, 250)
}

fn socket_start_retry_delay_loop(failures: Int, delay: Int) -> Int {
  case failures <= 1 || delay >= 5000 {
    True -> int.min(delay, 5000)
    False -> socket_start_retry_delay_loop(failures - 1, delay * 2)
  }
}

/// 接続プロセスがこの時間以上生存していれば安定とみなし、異常終了の
/// 連続回数をリセットする(source_manager の failure reset と同じ 10 秒)。
pub const socket_healthy_lifetime_ms = 10_000

/// 異常終了を観測した際の連続 failure 回数。安定稼働後は 1 に戻す。
pub fn next_socket_exit_failures(previous_failures: Int, alive_ms: Int) -> Int {
  case alive_ms >= socket_healthy_lifetime_ms {
    True -> 1
    False -> int.max(previous_failures, 0) + 1
  }
}

/// 異常終了した接続プロセスの再起動 delay(250..5000ms)。
pub fn socket_exit_retry_delay_ms(
  previous_failures: Int,
  alive_ms: Int,
) -> Int {
  socket_start_retry_delay_ms(next_socket_exit_failures(
    previous_failures,
    alive_ms,
  ))
}

fn start_socket(state: State, ops: Ops(event)) -> State {
  let live_config = current_config(state.config)
  let max_bytes = live_config.server.max_body_bytes
  case ops.socket_start(live_config, state.source, process.self()) {
    SocketStarted(pid) -> {
      log.info([
        #("msg", kind_prefix(ops.kind) <> "_connecting"),
        #("source", state.source.name),
        #("broker", ops.broker_of(state.source)),
        ..ops.connecting_fields(state.source)
      ])
      State(
        ..state,
        socket: Some(pid),
        max_bytes_sent: max_bytes,
        socket_start_failures: 0,
        next_socket_start_ms: 0,
        socket_started_at_ms: clock.now_ms(),
      )
    }
    SocketFailed(reason) -> {
      log.error([
        #("msg", kind_prefix(ops.kind) <> "_error"),
        #("source", state.source.name),
        #("broker", ops.broker_of(state.source)),
        #("reason", source_error.message(reason)),
      ])
      let failures = state.socket_start_failures + 1
      let delay = socket_start_retry_delay_ms(failures)
      State(
        ..state,
        socket: None,
        socket_start_failures: failures,
        next_socket_start_ms: clock.now_ms() + delay,
        socket_started_at_ms: 0,
      )
    }
    SocketSkipped -> state
  }
}

fn tick(state: State, ops: Ops(event)) -> State {
  let live_config = current_config(state.config)
  let max_bytes = live_config.server.max_body_bytes
  case shutdown.is_shutting_down() {
    True -> {
      close_socket(state.socket, ops)
      State(..state, socket: None, socket_started_at_ms: 0)
    }
    False ->
      case state.socket {
        None ->
          case clock.now_ms() >= state.next_socket_start_ms {
            True -> start_socket(state, ops)
            False -> state
          }
        Some(pid) ->
          case ops.socket_is_alive(pid) {
            False -> {
              log_adapter_error(
                ops.kind,
                state.source.name,
                ops.broker_of(state.source),
                "connection process exited",
              )
              let now = clock.now_ms()
              let alive_ms = case state.socket_started_at_ms {
                0 -> 0
                started_at -> int.max(now - started_at, 0)
              }
              let failures =
                next_socket_exit_failures(state.socket_exit_failures, alive_ms)
              let delay = socket_start_retry_delay_ms(failures)
              State(
                ..state,
                socket: None,
                socket_exit_failures: failures,
                next_socket_start_ms: now + delay,
                socket_started_at_ms: 0,
              )
            }
            True ->
              case max_bytes != state.max_bytes_sent {
                True -> {
                  ops.socket_set_max_bytes(pid, max_bytes)
                  State(..state, max_bytes_sent: max_bytes)
                }
                False -> state
              }
          }
      }
  }
}

fn close_socket(socket: Option(Pid), ops: Ops(event)) -> Nil {
  case socket {
    None -> Nil
    Some(pid) -> ops.socket_close(pid)
  }
}

fn resume_socket(socket: Option(Pid), ops: Ops(event)) -> Nil {
  case socket {
    None -> Nil
    Some(pid) -> ops.resume(pid)
  }
}
