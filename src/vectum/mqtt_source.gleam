//// MQTT Source Adapter の 1 Source 分の worker プロセス。
////
//// Manager から `process.spawn_unlinked` で起動され、Erlang FFI の接続
//// プロセス (`vectum_mqtt_ffi`) から届く生メッセージを処理する。
//// 受信は `accept.normalize_mqtt` → `ingest.persist` を通り、HTTP / NATS と
//// 同じ Event 正規化・route 計画・SQLite transaction・metrics/ログを使う。
//// QoS 1 の PUBACK は永続化または恒久的な拒否が確定してから返す
//// (at-least-once。shutdown 破棄・storage 障害・panic 時は ack しない)。
//// worker 自身は supervisor の restart intensity に影響しないよう unlinked で、
//// 例外は run_guarded_value で捕捉して可能な限り生き残る。

import gleam/dynamic.{type Dynamic}
import gleam/dynamic/decode
import gleam/erlang/atom
import gleam/erlang/process.{type Pid, type Selector}
import gleam/option.{type Option, None, Some}
import gleam/result
import gleam/string
import vectum/accept
import vectum/clock
import vectum/config.{
  type Config, type Source, HttpSource, MqttSource, NatsSource,
}
import vectum/config_store
import vectum/id
import vectum/ingest
import vectum/log
import vectum/metrics
import vectum/mqtt_ffi
import vectum/registry
import vectum/shutdown

@external(erlang, "vectum_ffi", "run_guarded_value")
fn run_guarded_value(body: fn() -> a, after: fn() -> Nil) -> Result(a, Nil)

const poll_interval_ms = 200

type Msg {
  Raw(Dynamic)
  WorkerCmd(String)
  ManagerDown
}

type Event {
  Connected(broker: String)
  Disconnected(reason: String)
  Reconnecting(reason: String, backoff_ms: Int)
  Message(
    topic: String,
    payload: String,
    qos: Int,
    retain: Bool,
    packet_id: Int,
    size: Int,
    gen: Int,
  )
  MessageTooLarge(
    topic: String,
    qos: Int,
    retain: Bool,
    packet_id: Int,
    size: Int,
    gen: Int,
  )
  MessageInvalid(
    topic: String,
    reason: String,
    qos: Int,
    retain: Bool,
    packet_id: Int,
    size: Int,
    gen: Int,
  )
  AdapterError(reason: String)
}

type State {
  State(
    config: Config,
    source: Source,
    socket: Option(Pid),
    max_bytes_sent: Int,
  )
}

/// 1 MQTT Source 分のループ。manager が停止/設定変更時に
/// `vectum_worker_cmd` の "stop" を送るか、manager 自体が死ぬと終了する。
pub fn run(config: Config, source: Source, manager: Pid) -> Nil {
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
    State(config:, source:, socket: None, max_bytes_sent: 0)
    |> start_socket
  loop(state, selector)
}

fn loop(state: State, selector: Selector(Msg)) -> Nil {
  case process.selector_receive(selector, poll_interval_ms) {
    Ok(Raw(dynamic)) ->
      case decode_event(dynamic) {
        Ok(event) -> {
          let _ = handle_event(state, event)
          loop(state, selector)
        }
        Error(_) -> loop(state, selector)
      }
    Ok(WorkerCmd(command)) ->
      case command {
        "stop" -> {
          close_socket(state.socket)
          Nil
        }
        _ -> loop(state, selector)
      }
    Ok(ManagerDown) -> {
      close_socket(state.socket)
      Nil
    }
    Error(Nil) -> loop(tick(state), selector)
  }
}

fn decode_worker_cmd(dynamic: Dynamic) -> Msg {
  case decode.run(dynamic, decode.at([1], decode.string)) {
    Ok(command) -> WorkerCmd(command)
    Error(_) -> Raw(dynamic)
  }
}

fn decode_string_at(data: Dynamic, index: Int) -> Result(String, Nil) {
  case decode.run(data, decode.at([index], decode.string)) {
    Ok(value) -> Ok(value)
    Error(_) -> Error(Nil)
  }
}

fn decode_int_at(data: Dynamic, index: Int) -> Result(Int, Nil) {
  case decode.run(data, decode.at([index], decode.int)) {
    Ok(value) -> Ok(value)
    Error(_) -> Error(Nil)
  }
}

fn decode_event(data: Dynamic) -> Result(Event, Nil) {
  use kind <- result.try(decode_string_at(data, 1))
  let a = decode_string_at(data, 2) |> result.unwrap("")
  let b = decode_string_at(data, 3) |> result.unwrap("")
  let c = decode_int_at(data, 4) |> result.unwrap(0)
  let d = decode_int_at(data, 5) |> result.unwrap(0)
  let e = decode_int_at(data, 6) |> result.unwrap(0)
  let f = decode_int_at(data, 7) |> result.unwrap(0)
  let g = decode_int_at(data, 8) |> result.unwrap(0)
  case kind {
    "connected" -> Ok(Connected(a))
    "disconnected" -> Ok(Disconnected(a))
    "reconnecting" -> Ok(Reconnecting(a, f))
    "error" -> Ok(AdapterError(a))
    "message" ->
      Ok(Message(
        topic: a,
        payload: b,
        qos: c,
        retain: d != 0,
        packet_id: e,
        size: f,
        gen: g,
      ))
    "message_too_large" ->
      Ok(MessageTooLarge(
        topic: a,
        qos: c,
        retain: d != 0,
        packet_id: e,
        size: f,
        gen: g,
      ))
    "message_invalid" ->
      Ok(MessageInvalid(
        topic: a,
        reason: b,
        qos: c,
        retain: d != 0,
        packet_id: e,
        size: f,
        gen: g,
      ))
    _ -> Error(Nil)
  }
}

fn source_broker(source: Source) -> String {
  case source.adapter {
    MqttSource(broker:, ..) -> broker
    HttpSource -> ""
    NatsSource(..) -> ""
  }
}

fn handle_event(state: State, event: Event) -> State {
  let source_name = state.source.name
  let broker = source_broker(state.source)
  case event {
    Connected(_) -> {
      log.info([
        #("msg", "mqtt_connected"),
        #("source", source_name),
        #("broker", broker),
      ])
      state
    }
    Disconnected(reason) -> {
      log.error([
        #("msg", "mqtt_disconnected"),
        #("source", source_name),
        #("broker", broker),
        #("reason", reason),
      ])
      state
    }
    Reconnecting(reason, backoff_ms) -> {
      log.info([
        #("msg", "mqtt_reconnecting"),
        #("source", source_name),
        #("broker", broker),
        #("reason", reason),
        #("backoff_ms", string.inspect(backoff_ms)),
      ])
      state
    }
    AdapterError(reason) -> {
      log.error([
        #("msg", "mqtt_error"),
        #("source", source_name),
        #("broker", broker),
        #("reason", reason),
      ])
      state
    }
    Message(topic:, payload:, qos:, retain:, packet_id:, size:, gen:) -> {
      let should_ack = process_message(state, topic, payload, qos, retain, size)
      ack_if(state, should_ack, qos, gen, packet_id)
      state
    }
    MessageTooLarge(topic:, qos:, packet_id:, size:, gen:, ..) -> {
      reject_transport(state, topic, 413, "payload size exceeded", size)
      ack_if(state, True, qos, gen, packet_id)
      state
    }
    MessageInvalid(topic:, qos:, packet_id:, gen:, ..) -> {
      reject_transport(state, topic, 400, "invalid json", -1)
      ack_if(state, True, qos, gen, packet_id)
      state
    }
  }
}

fn ack_if(
  state: State,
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

fn process_message(
  state: State,
  topic: String,
  payload: String,
  qos: Int,
  retain: Bool,
  size: Int,
) -> Bool {
  case shutdown.is_shutting_down() {
    True -> {
      log.info([
        #("msg", "mqtt_message_dropped"),
        #("source", state.source.name),
        #("topic", topic),
        #("reason", "shutting down"),
      ])
      False
    }
    False -> {
      let result =
        run_guarded_value(
          fn() {
            shutdown.with_accept_guard(fn() {
              process_message_admitted(state, topic, payload, qos, retain, size)
            })
          },
          fn() { Nil },
        )
      case result {
        Ok(should_ack) -> should_ack
        Error(_) -> {
          log.error([
            #("msg", "mqtt_error"),
            #("source", state.source.name),
            #("broker", source_broker(state.source)),
            #("reason", "message processing panicked"),
          ])
          False
        }
      }
    }
  }
}

fn process_message_admitted(
  state: State,
  topic: String,
  payload: String,
  qos: Int,
  retain: Bool,
  size: Int,
) -> Bool {
  let live_config = current_config(state.config)
  let source_name = state.source.name
  case config_find_source(live_config, source_name) {
    Error(_) -> {
      let _ = reject_without_registry(state, topic, 404, "unknown source")
      True
    }
    Ok(source) ->
      case source.adapter {
        MqttSource(..) ->
          case registry.get_store_alive(), registry.get_metrics_alive() {
            Ok(store), Ok(metrics) -> {
              case size > live_config.server.max_body_bytes {
                True -> {
                  let _ =
                    reject_with_metrics(
                      metrics,
                      source_name,
                      topic,
                      413,
                      "payload size exceeded",
                    )
                  True
                }
                False -> {
                  let accepted =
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
                  case accepted {
                    Error(accept.Reject(status, reason)) -> {
                      let _ =
                        reject_with_metrics(
                          metrics,
                          source_name,
                          topic,
                          status,
                          reason,
                        )
                      True
                    }
                    Ok(accepted_event) ->
                      case ingest.persist(store, metrics, accepted_event) {
                        Ok(_) -> True
                        Error(rejection) -> {
                          log.error([
                            #("msg", "mqtt_message_rejected"),
                            #("source", source_name),
                            #("topic", topic),
                            #("status", string.inspect(rejection.status)),
                            #("reason", rejection.reason),
                          ])
                          // 永続化失敗は一時障害なので ack せず再配信に委ねる。
                          False
                        }
                      }
                  }
                }
              }
            }
            _, _ -> {
              log.error([
                #("msg", "mqtt_message_rejected"),
                #("source", source_name),
                #("topic", topic),
                #("reason", "storage unavailable"),
              ])
              False
            }
          }
        _ -> {
          let _ = reject_without_registry(state, topic, 404, "unknown source")
          True
        }
      }
  }
}

fn config_find_source(config: Config, name: String) -> Result(Source, Nil) {
  config.find_source(config, name)
}

fn reject_with_metrics(
  metrics: metrics.Metrics,
  source_name: String,
  topic: String,
  status: Int,
  reason: String,
) -> Nil {
  log.error([
    #("msg", "mqtt_message_rejected"),
    #("source", source_name),
    #("topic", topic),
    #("status", string.inspect(status)),
    #("reason", reason),
  ])
  let _ = ingest.reject(metrics, source_name, status, reason)
  Nil
}

fn reject_transport(
  state: State,
  topic: String,
  status: Int,
  reason: String,
  size: Int,
) -> Nil {
  log.error([
    #("msg", "mqtt_message_rejected"),
    #("source", state.source.name),
    #("topic", topic),
    #("status", string.inspect(status)),
    #("reason", reason),
    #("size", string.inspect(size)),
  ])
  case registry.get_metrics_alive() {
    Ok(metrics) -> {
      let _ = ingest.reject(metrics, state.source.name, status, reason)
      Nil
    }
    Error(_) -> {
      log.error([
        #("msg", "event_rejected"),
        #("source", state.source.name),
        #("reason", reason),
        #("status", string.inspect(status)),
      ])
      Nil
    }
  }
}

fn reject_without_registry(
  state: State,
  topic: String,
  status: Int,
  reason: String,
) -> Nil {
  log.error([
    #("msg", "mqtt_message_rejected"),
    #("source", state.source.name),
    #("topic", topic),
    #("status", string.inspect(status)),
    #("reason", reason),
  ])
  case registry.get_metrics_alive() {
    Ok(metrics) -> {
      let _ = ingest.reject(metrics, state.source.name, status, reason)
      Nil
    }
    Error(_) -> {
      log.error([
        #("msg", "event_rejected"),
        #("source", state.source.name),
        #("reason", reason),
        #("status", string.inspect(status)),
      ])
      Nil
    }
  }
}

fn current_config(fallback: Config) -> Config {
  case config_store.current() {
    Ok(config) -> config
    Error(_) -> fallback
  }
}

fn start_socket(state: State) -> State {
  case state.source.adapter {
    MqttSource(broker:, topic:, qos:, client_id:, keepalive:, auth:) -> {
      let live_config = current_config(state.config)
      let max_bytes = live_config.server.max_body_bytes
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
          process.self(),
        )
      {
        Ok(pid) -> {
          log.info([
            #("msg", "mqtt_connecting"),
            #("source", state.source.name),
            #("broker", broker),
            #("topic", topic),
          ])
          State(..state, socket: Some(pid), max_bytes_sent: max_bytes)
        }
        Error(reason) -> {
          log.error([
            #("msg", "mqtt_error"),
            #("source", state.source.name),
            #("broker", broker),
            #("reason", reason),
          ])
          State(..state, socket: None)
        }
      }
    }
    HttpSource -> state
    NatsSource(..) -> state
  }
}

fn tick(state: State) -> State {
  let live_config = current_config(state.config)
  let max_bytes = live_config.server.max_body_bytes
  case shutdown.is_shutting_down() {
    True -> {
      close_socket(state.socket)
      State(..state, socket: None)
    }
    False ->
      case state.socket {
        None -> start_socket(state)
        Some(pid) ->
          case mqtt_ffi.source_is_alive(pid) {
            False -> {
              log.error([
                #("msg", "mqtt_error"),
                #("source", state.source.name),
                #("broker", source_broker(state.source)),
                #("reason", "connection process exited"),
              ])
              start_socket(State(..state, socket: None))
            }
            True ->
              case max_bytes != state.max_bytes_sent {
                True -> {
                  mqtt_ffi.source_set_max_bytes(pid, max_bytes)
                  State(..state, max_bytes_sent: max_bytes)
                }
                False -> state
              }
          }
      }
  }
}

fn close_socket(socket: Option(Pid)) -> Nil {
  case socket {
    None -> Nil
    Some(pid) -> mqtt_ffi.source_close(pid)
  }
}
