//// MQTT Source Adapter の 1 Source 分の worker プロセス。
////
//// Manager から `process.spawn_unlinked` で起動され、Erlang FFI の接続
//// プロセス (`vectum_mqtt_ffi`) から届く生メッセージを厳密にデコードする。
//// selector / tick / socket lifecycle / 拒否ログなどの共通部分は
//// `source_worker` に委譲し、受信は `accept.normalize_mqtt` →
//// `ingest.persist` を通る。QoS 1 の PUBACK は永続化または恒久的な拒否が
//// 確定してから返す(shutdown 破棄・storage 障害・panic 時は ack しない)。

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
import vectum/mqtt_ffi
import vectum/registry
import vectum/shutdown
import vectum/source_event
import vectum/source_worker
import vectum/storage

/// 1 MQTT Source 分のループ。manager が停止/設定変更時に
/// `vectum_worker_cmd` の "stop" を送るか、manager 自体が死ぬと終了する。
pub fn run(config: Config, source: Source, manager: Pid) -> Nil {
  source_worker.run(config, source, manager, ops())
}

fn ops() -> source_worker.Ops(source_event.MqttEvent) {
  source_worker.Ops(
    kind: source_worker.Mqtt,
    broker_of: fn(source) {
      source_worker.broker_of(source_worker.Mqtt, source)
    },
    connecting_fields: fn(source) {
      case source.adapter {
        MqttSource(topic:, ..) -> [#("topic", topic)]
        _ -> []
      }
    },
    socket_start: start_socket,
    socket_is_alive: mqtt_ffi.source_is_alive,
    socket_set_max_bytes: mqtt_ffi.source_set_max_bytes,
    socket_close: mqtt_ffi.source_close,
    resume: mqtt_ffi.source_resume,
    decode_event: source_event.decode_mqtt_event,
    handle_event: handle_event,
    batchable: batchable,
    handle_batch: handle_batch,
    drop_batch: drop_batch,
  )
}

fn batchable(event: source_event.MqttEvent) -> Option(Int) {
  case event {
    source_event.MqttMessage(payload:, ..) -> Some(string.byte_size(payload))
    _ -> None
  }
}

fn handle_event(
  state: source_worker.State,
  event: source_event.MqttEvent,
) -> Nil {
  let source_name = state.source.name
  let broker = source_worker.broker_of(source_worker.Mqtt, state.source)
  case event {
    source_event.MqttConnected(_) ->
      source_worker.log_connected(source_worker.Mqtt, source_name, broker)
    source_event.MqttDisconnected(reason) ->
      source_worker.log_disconnected(
        source_worker.Mqtt,
        source_name,
        broker,
        reason,
      )
    source_event.MqttReconnecting(reason, backoff_ms) ->
      source_worker.log_reconnecting(
        source_worker.Mqtt,
        source_name,
        broker,
        reason,
        backoff_ms,
      )
    source_event.MqttError(reason) ->
      source_worker.log_adapter_error(
        source_worker.Mqtt,
        source_name,
        broker,
        reason,
      )
    source_event.MqttMessage(..) as message -> {
      // 通常は batching 経路で処理される。直接呼ばれた場合も同じ処理を通す。
      let _ =
        source_worker.run_admitted(fn() { handle_batch(state, [message]) })
      Nil
    }
    source_event.MqttMessageTooLarge(topic:, qos:, packet_id:, size:, gen:, ..) -> {
      source_worker.reject_transport(
        source_worker.Mqtt,
        state,
        topic,
        413,
        "payload size exceeded",
        size,
      )
      ack_if(state, True, qos, gen, packet_id)
      Nil
    }
    source_event.MqttMessageInvalid(topic:, qos:, packet_id:, size:, gen:, ..) -> {
      source_worker.reject_transport(
        source_worker.Mqtt,
        state,
        topic,
        400,
        "invalid json",
        size,
      )
      ack_if(state, True, qos, gen, packet_id)
      Nil
    }
  }
}

fn ack_if(
  state: source_worker.State,
  should_ack: Bool,
  qos: Int,
  gen: Int,
  packet_id: Int,
) -> Nil {
  case should_ack && qos == 1 && packet_id > 0 && !shutdown.is_shutting_down() {
    False -> Nil
    True ->
      case state.socket {
        Some(pid) -> mqtt_ffi.source_ack(pid, gen, packet_id)
        None -> Nil
      }
  }
}

type PendingMqttAccept {
  PendingMqttAccept(
    store: storage.Store,
    topic: String,
    qos: Int,
    gen: Int,
    packet_id: Int,
    accepted: accept.Accepted,
  )
}

fn drop_batch(
  state: source_worker.State,
  events: List(source_event.MqttEvent),
) -> Nil {
  list.each(events, fn(event) {
    case event {
      source_event.MqttMessage(topic:, ..) ->
        source_worker.log_message_dropped(
          source_worker.Mqtt,
          state.source.name,
          topic,
          "shutting down",
        )
      _ -> Nil
    }
  })
}

fn handle_batch(
  state: source_worker.State,
  events: List(source_event.MqttEvent),
) -> Nil {
  let source_name = state.source.name
  // Metrics actor は再起動中でも永続化と QoS1 ACK を止めない。Store のみ必須で、
  // 計測は生存していれば記録し、不在なら省略する。
  let available_metrics = source_worker.optional_metrics()
  let accepted =
    list.fold(events, [], fn(acc, event) {
      case event {
        source_event.MqttMessage(
          topic:,
          payload:,
          qos:,
          retain:,
          packet_id:,
          size:,
          gen:,
        ) -> {
          let live_config = source_worker.current_config(state.config)
          case config.find_source(live_config, source_name) {
            Error(_) -> {
              source_worker.reject_without_registry(
                source_worker.Mqtt,
                state,
                topic,
                404,
                "unknown source",
              )
              ack_if(state, True, qos, gen, packet_id)
              acc
            }
            Ok(source) ->
              case source.adapter {
                MqttSource(..) ->
                  case registry.get_store_alive() {
                    Ok(store) ->
                      case size > live_config.server.max_body_bytes {
                        True -> {
                          source_worker.reject_with_optional_metrics(
                            source_worker.Mqtt,
                            source_name,
                            topic,
                            available_metrics,
                            413,
                            "payload size exceeded",
                          )
                          ack_if(state, True, qos, gen, packet_id)
                          acc
                        }
                        False -> {
                          let normalized =
                            accept.normalize_mqtt(
                              live_config,
                              source_name,
                              topic,
                              qos,
                              retain,
                              payload,
                              clock.now_rfc3339(),
                              id.event_id(),
                            )
                          case normalized {
                            Error(accept.Reject(status, reason)) -> {
                              source_worker.reject_with_optional_metrics(
                                source_worker.Mqtt,
                                source_name,
                                topic,
                                available_metrics,
                                status,
                                reason,
                              )
                              ack_if(state, True, qos, gen, packet_id)
                              acc
                            }
                            Ok(accepted_event) -> [
                              PendingMqttAccept(
                                store:,
                                topic:,
                                qos:,
                                gen:,
                                packet_id:,
                                accepted: accepted_event,
                              ),
                              ..acc
                            ]
                          }
                        }
                      }
                    Error(_) -> {
                      source_worker.log_storage_unavailable(
                        source_worker.Mqtt,
                        source_name,
                        topic,
                      )
                      // 一時障害で永続化できていないので ACK しない。
                      acc
                    }
                  }
                _ -> {
                  source_worker.reject_without_registry(
                    source_worker.Mqtt,
                    state,
                    topic,
                    404,
                    "unknown source",
                  )
                  ack_if(state, True, qos, gen, packet_id)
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
    [PendingMqttAccept(store:, ..), ..] -> {
      let items = list.map(accepted, fn(item) { item.accepted })
      let results =
        ingest.persist_many_optional(store, available_metrics, items)
      log_batch_persist_results(state, source_name, accepted, results)
    }
  }
}

fn log_batch_persist_results(
  state: source_worker.State,
  source_name: String,
  accepted: List(PendingMqttAccept),
  results: List(Result(ingest.Outcome, ingest.Rejection)),
) -> Nil {
  case accepted {
    [] -> Nil
    [PendingMqttAccept(topic:, qos:, gen:, packet_id:, ..), ..rest_accepted] ->
      case results {
        [] -> Nil
        [result, ..rest_results] -> {
          case result {
            Ok(_) -> ack_if(state, True, qos, gen, packet_id)
            Error(rejection) -> {
              source_worker.log_message_rejected(
                source_worker.Mqtt,
                source_name,
                topic,
                rejection.status,
                rejection.reason,
              )
              // 永続化失敗の項目は ACK しない(CleanSession=1 のため broker 再配信は保証されない)。
              Nil
            }
          }
          log_batch_persist_results(
            state,
            source_name,
            rest_accepted,
            rest_results,
          )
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
    MqttSource(broker:, topic:, qos:, client_id:, keepalive:, auth:) -> {
      let max_bytes = config.server.max_body_bytes
      let client = case client_id {
        Some(id) -> id
        None -> ""
      }
      let #(username, password) = mqtt_ffi.auth_parts(auth)
      case
        mqtt_ffi.source_start(
          broker,
          username,
          password,
          client,
          topic,
          qos,
          keepalive,
          max_bytes,
          owner,
        )
      {
        Ok(pid) -> source_worker.SocketStarted(pid)
        Error(error) -> source_worker.SocketFailed(error)
      }
    }
    HttpSource | NatsSource(..) -> source_worker.SocketSkipped
  }
}
