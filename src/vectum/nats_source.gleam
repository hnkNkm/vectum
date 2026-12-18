//// NATS Source Adapter の 1 Source 分の worker プロセス。
////
//// Manager から `process.spawn_unlinked` で起動され、Erlang FFI の接続
//// プロセス (`vectum_nats_ffi`) から届く生メッセージを厳密にデコードする。
//// selector / tick / socket lifecycle / 拒否ログなどの共通部分は
//// `source_worker` に委譲し、受信は `accept.normalize_nats` →
//// `ingest.persist` を通る。worker 自身は unlinked で、例外は
//// accept_guard 付きの guarded 実行で捕捉して可能な限り生き残る。

import gleam/erlang/process.{type Pid}
import gleam/list
import gleam/option.{type Option, None, Some}
import gleam/string
import vectum/accept
import vectum/clock
import vectum/config.{
  type Config, type Source, HttpSource, MqttSource, NatsSource,
}
import vectum/id
import vectum/ingest
import vectum/metrics
import vectum/nats_ffi
import vectum/registry
import vectum/source_event
import vectum/source_worker
import vectum/storage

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
    batchable: batchable,
    handle_batch: handle_batch,
    drop_batch: drop_batch,
  )
}

fn batchable(event: source_event.NatsEvent) -> Option(Int) {
  case event {
    source_event.NatsMessage(payload:, ..) -> Some(string.byte_size(payload))
    _ -> None
  }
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
    source_event.NatsMessage(..) as message -> {
      // 通常は batching 経路で処理される。直接呼ばれた場合も同じ処理を通す。
      let _ =
        source_worker.run_admitted(fn() { handle_batch(state, [message]) })
      Nil
    }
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

type PendingAccept {
  PendingAccept(
    store: storage.Store,
    metrics: metrics.Metrics,
    subject: String,
    accepted: accept.Accepted,
  )
}

fn drop_batch(
  state: source_worker.State,
  events: List(source_event.NatsEvent),
) -> Nil {
  list.each(events, fn(event) {
    case event {
      source_event.NatsMessage(subject:, ..) ->
        source_worker.log_message_dropped(
          source_worker.Nats,
          state.source.name,
          subject,
          "shutting down",
        )
      _ -> Nil
    }
  })
}

fn handle_batch(
  state: source_worker.State,
  events: List(source_event.NatsEvent),
) -> Nil {
  let source_name = state.source.name
  let accepted =
    list.fold(events, [], fn(acc, event) {
      case event {
        source_event.NatsMessage(subject:, reply:, payload:, ..) -> {
          let live_config = source_worker.current_config(state.config)
          case config.find_source(live_config, source_name) {
            Error(_) -> {
              source_worker.reject_without_registry(
                source_worker.Nats,
                state,
                subject,
                404,
                "unknown source",
              )
              acc
            }
            Ok(source) ->
              case source.adapter {
                NatsSource(queue_group:, ..) ->
                  case
                    registry.get_store_alive(),
                    registry.get_metrics_alive()
                  {
                    Ok(store), Ok(metrics) -> {
                      let planned = string.byte_size(payload)
                      case planned > live_config.server.max_body_bytes {
                        True -> {
                          source_worker.reject_with_metrics(
                            source_worker.Nats,
                            source_name,
                            subject,
                            metrics,
                            413,
                            "payload size exceeded",
                          )
                          acc
                        }
                        False -> {
                          let normalized =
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
                          case normalized {
                            Error(accept.Reject(status, reason)) -> {
                              source_worker.reject_with_metrics(
                                source_worker.Nats,
                                source_name,
                                subject,
                                metrics,
                                status,
                                reason,
                              )
                              acc
                            }
                            Ok(accepted_event) -> [
                              PendingAccept(
                                store:,
                                metrics:,
                                subject:,
                                accepted: accepted_event,
                              ),
                              ..acc
                            ]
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
                      acc
                    }
                  }
                _ -> {
                  source_worker.reject_without_registry(
                    source_worker.Nats,
                    state,
                    subject,
                    404,
                    "unknown source",
                  )
                  acc
                }
              }
          }
        }
        _ -> acc
      }
    })
    |> list.reverse()
  case accepted {
    [] -> Nil
    [PendingAccept(store:, metrics:, ..), ..] -> {
      let items = list.map(accepted, fn(item) { item.accepted })
      let results = ingest.persist_many(store, metrics, items)
      log_batch_persist_failures(source_name, accepted, results)
    }
  }
}

fn log_batch_persist_failures(
  source_name: String,
  accepted: List(PendingAccept),
  results: List(Result(ingest.Outcome, ingest.Rejection)),
) -> Nil {
  case accepted {
    [] -> Nil
    [PendingAccept(subject:, ..), ..rest_accepted] ->
      case results {
        [] -> Nil
        [result, ..rest_results] -> {
          case result {
            Ok(_) -> Nil
            Error(rejection) ->
              source_worker.log_message_rejected(
                source_worker.Nats,
                source_name,
                subject,
                rejection.status,
                rejection.reason,
              )
          }
          log_batch_persist_failures(source_name, rest_accepted, rest_results)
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
