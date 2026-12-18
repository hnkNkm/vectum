//// NATS Source Adapter の 1 Source 分の worker プロセス。
////
//// Manager から `process.spawn_unlinked` で起動され、Erlang FFI の接続
//// プロセス (`vectum_nats_ffi`) から届く生メッセージを厳密にデコードする。
//// selector / tick / socket lifecycle / 拒否ログなどの共通部分は
//// `source_worker` に委譲し、受信は `accept.normalize_nats` →
//// `ingest.persist` を通る。worker 自身は unlinked で、例外は
//// accept_guard 付きの guarded 実行で捕捉して可能な限り生き残る。

import gleam/erlang/process.{type Pid}
import gleam/option.{None, Some}
import gleam/string
import vectum/accept
import vectum/clock
import vectum/config.{
  type Config, type Source, HttpSource, MqttSource, NatsSource,
}
import vectum/id
import vectum/ingest
import vectum/nats_ffi
import vectum/registry
import vectum/shutdown
import vectum/source_event
import vectum/source_worker

/// 1 NATS Source 分のループ。manager が停止/設定変更時に
/// `vectum_worker_cmd` の "stop" を送るか、manager 自体が死ぬと終了する。
pub fn run(config: Config, source: Source, manager: Pid) -> Nil {
  source_worker.run(config, source, manager, ops())
}

fn ops() -> source_worker.Ops(source_event.NatsEvent) {
  source_worker.Ops(
    kind: source_worker.Nats,
    broker_of: fn(source) {
      source_worker.broker_of(source_worker.Nats, source)
    },
    connecting_fields: fn(_source) { [] },
    socket_start: start_socket,
    socket_is_alive: nats_ffi.source_is_alive,
    socket_set_max_bytes: nats_ffi.source_set_max_bytes,
    socket_close: nats_ffi.source_close,
    resume: nats_ffi.source_resume,
    decode_event: source_event.decode_nats_event,
    handle_event: handle_event,
  )
}

fn handle_event(
  state: source_worker.State,
  event: source_event.NatsEvent,
) -> Nil {
  let source_name = state.source.name
  let broker = source_worker.broker_of(source_worker.Nats, state.source)
  case event {
    source_event.NatsConnected(_) ->
      source_worker.log_connected(source_worker.Nats, source_name, broker)
    source_event.NatsDisconnected(reason) ->
      source_worker.log_disconnected(
        source_worker.Nats,
        source_name,
        broker,
        reason,
      )
    source_event.NatsReconnecting(reason, backoff_ms) ->
      source_worker.log_reconnecting(
        source_worker.Nats,
        source_name,
        broker,
        reason,
        backoff_ms,
      )
    source_event.NatsError(reason) ->
      source_worker.log_adapter_error(
        source_worker.Nats,
        source_name,
        broker,
        reason,
      )
    source_event.NatsMessage(subject:, reply:, payload:, size:) ->
      process_message(state, subject, reply, payload, size)
    source_event.NatsMessageTooLarge(subject:, size:, ..) ->
      source_worker.reject_transport(
        source_worker.Nats,
        state,
        subject,
        413,
        "payload size exceeded",
        size,
      )
    source_event.NatsMessageInvalid(subject:, size:, ..) ->
      source_worker.reject_transport(
        source_worker.Nats,
        state,
        subject,
        400,
        "invalid json",
        size,
      )
  }
}

fn process_message(
  state: source_worker.State,
  subject: String,
  reply: String,
  payload: String,
  size: Int,
) -> Nil {
  case shutdown.is_shutting_down() {
    True ->
      source_worker.log_message_dropped(
        source_worker.Nats,
        state.source.name,
        subject,
        "shutting down",
      )
    False ->
      case
        source_worker.run_admitted(fn() {
          process_message_admitted(state, subject, reply, payload, size)
        })
      {
        Ok(_) -> Nil
        Error(_) ->
          source_worker.log_adapter_error(
            source_worker.Nats,
            state.source.name,
            source_worker.broker_of(source_worker.Nats, state.source),
            "message processing panicked",
          )
      }
  }
}

fn process_message_admitted(
  state: source_worker.State,
  subject: String,
  reply: String,
  payload: String,
  _size: Int,
) -> Nil {
  let live_config = source_worker.current_config(state.config)
  let source_name = state.source.name
  case config.find_source(live_config, source_name) {
    Error(_) ->
      source_worker.reject_without_registry(
        source_worker.Nats,
        state,
        subject,
        404,
        "unknown source",
      )
    Ok(source) ->
      case source.adapter {
        HttpSource | MqttSource(..) ->
          source_worker.reject_without_registry(
            source_worker.Nats,
            state,
            subject,
            404,
            "unknown source",
          )
        NatsSource(queue_group:, ..) ->
          case registry.get_store_alive(), registry.get_metrics_alive() {
            Ok(store), Ok(metrics) -> {
              let planned = payload |> string.byte_size
              case planned > live_config.server.max_body_bytes {
                True ->
                  source_worker.reject_with_metrics(
                    source_worker.Nats,
                    source_name,
                    subject,
                    metrics,
                    413,
                    "payload size exceeded",
                  )
                False -> {
                  let accepted =
                    accept.normalize_nats(
                      live_config,
                      source_name,
                      subject,
                      reply,
                      queue_group,
                      payload,
                      clock.now_rfc3339(),
                      id.event_id(),
                    )
                  case accepted {
                    Error(accept.Reject(status, reason)) ->
                      source_worker.reject_with_metrics(
                        source_worker.Nats,
                        source_name,
                        subject,
                        metrics,
                        status,
                        reason,
                      )
                    Ok(accepted_event) ->
                      case ingest.persist(store, metrics, accepted_event) {
                        Ok(_) -> Nil
                        Error(rejection) -> {
                          source_worker.log_message_rejected(
                            source_worker.Nats,
                            source_name,
                            subject,
                            rejection.status,
                            rejection.reason,
                          )
                          Nil
                        }
                      }
                  }
                }
              }
            }
            _, _ -> {
              source_worker.log_storage_unavailable(
                source_worker.Nats,
                source_name,
                subject,
              )
              Nil
            }
          }
      }
  }
}

fn start_socket(
  config: Config,
  source: Source,
  owner: Pid,
) -> source_worker.SocketStart {
  case source.adapter {
    NatsSource(broker:, subject:, queue_group:, auth:) -> {
      let max_bytes = config.server.max_body_bytes
      let queue = case queue_group {
        Some(group) -> group
        None -> ""
      }
      let #(token, username, password) = nats_ffi.auth_parts(auth)
      case
        nats_ffi.source_start(
          broker,
          token,
          username,
          password,
          subject,
          queue,
          max_bytes,
          owner,
        )
      {
        Ok(pid) -> source_worker.SocketStarted(pid)
        Error(reason) -> source_worker.SocketFailed(reason)
      }
    }
    HttpSource | MqttSource(..) -> source_worker.SocketSkipped
  }
}
