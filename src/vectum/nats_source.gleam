//// NATS Source Adapter の 1 Source 分の worker プロセス。
////
//// Manager から `process.spawn_unlinked` で起動され、Erlang FFI の接続
//// プロセス (`vectum_nats_ffi`) から届く生メッセージを処理する。
//// 受信は `accept.normalize_nats` → `ingest.persist` を通り、HTTP Ingress と
//// 同じ Event 正規化・route 計画・SQLite transaction・metrics/ログを使う。
//// worker 自身は supervisor の restart intensity に影響しないよう unlinked で、
//// 例外は run_guarded で捕捉して可能な限り生き残る。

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
import vectum/nats_ffi
import vectum/registry
import vectum/shutdown

@external(erlang, "vectum_ffi", "run_guarded")
fn run_guarded(body: fn() -> a, after: fn() -> Nil) -> Bool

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
  Message(subject: String, reply: String, payload: String, size: Int)
  MessageTooLarge(subject: String, reply: String, size: Int)
  MessageInvalid(subject: String, reply: String, reason: String, size: Int)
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

/// 1 NATS Source 分のループ。manager が停止/設定変更時に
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
  let c = decode_string_at(data, 4) |> result.unwrap("")
  let d = decode_int_at(data, 5) |> result.unwrap(0)
  case kind {
    "connected" -> Ok(Connected(a))
    "disconnected" -> Ok(Disconnected(a))
    "reconnecting" -> Ok(Reconnecting(a, d))
    "message" -> Ok(Message(a, b, c, d))
    "message_too_large" -> Ok(MessageTooLarge(a, b, d))
    "message_invalid" -> Ok(MessageInvalid(a, b, c, d))
    "error" -> Ok(AdapterError(a))
    _ -> Error(Nil)
  }
}

fn source_broker(source: Source) -> String {
  case source.adapter {
    NatsSource(broker:, ..) -> broker
    HttpSource | MqttSource(..) -> ""
  }
}

fn handle_event(state: State, event: Event) -> State {
  let source_name = state.source.name
  let broker = source_broker(state.source)
  case event {
    Connected(_) -> {
      log.info([
        #("msg", "nats_connected"),
        #("source", source_name),
        #("broker", broker),
      ])
      state
    }
    Disconnected(reason) -> {
      log.error([
        #("msg", "nats_disconnected"),
        #("source", source_name),
        #("broker", broker),
        #("reason", reason),
      ])
      state
    }
    Reconnecting(reason, backoff_ms) -> {
      log.info([
        #("msg", "nats_reconnecting"),
        #("source", source_name),
        #("broker", broker),
        #("reason", reason),
        #("backoff_ms", string.inspect(backoff_ms)),
      ])
      state
    }
    AdapterError(reason) -> {
      log.error([
        #("msg", "nats_error"),
        #("source", source_name),
        #("broker", broker),
        #("reason", reason),
      ])
      state
    }
    Message(subject:, reply:, payload:, size:) -> {
      process_message(state, subject, reply, payload, size)
      state
    }
    MessageTooLarge(subject:, size:, ..) -> {
      reject_transport(state, subject, 413, "payload size exceeded", size)
      state
    }
    MessageInvalid(subject:, reason:, size:, ..) -> {
      reject_transport(state, subject, 400, "invalid json", size)
      let _ = reason
      state
    }
  }
}

fn process_message(
  state: State,
  subject: String,
  reply: String,
  payload: String,
  size: Int,
) -> Nil {
  case shutdown.is_shutting_down() {
    True ->
      log.info([
        #("msg", "nats_message_dropped"),
        #("source", state.source.name),
        #("subject", subject),
        #("reason", "shutting down"),
      ])
    False -> {
      let completed =
        run_guarded(
          fn() {
            shutdown.with_accept_guard(fn() {
              process_message_admitted(state, subject, reply, payload, size)
            })
            Nil
          },
          fn() { Nil },
        )
      case completed {
        True -> Nil
        False ->
          log.error([
            #("msg", "nats_error"),
            #("source", state.source.name),
            #("broker", source_broker(state.source)),
            #("reason", "message processing panicked"),
          ])
      }
    }
  }
}

fn process_message_admitted(
  state: State,
  subject: String,
  reply: String,
  payload: String,
  _size: Int,
) -> Nil {
  let live_config = current_config(state.config)
  let source_name = state.source.name
  case config_find_nats_source(live_config, source_name) {
    Error(_) -> reject_without_registry(state, subject, 404, "unknown source")
    Ok(source) ->
      case source.adapter {
        HttpSource ->
          reject_without_registry(state, subject, 404, "unknown source")
        MqttSource(..) ->
          reject_without_registry(state, subject, 404, "unknown source")
        NatsSource(queue_group:, ..) ->
          case registry.get_store_alive(), registry.get_metrics_alive() {
            Ok(store), Ok(metrics) -> {
              let planned = {
                payload |> string.byte_size
              }
              case planned > live_config.server.max_body_bytes {
                True ->
                  reject_with_metrics(
                    metrics,
                    source_name,
                    subject,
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
                      reject_with_metrics(
                        metrics,
                        source_name,
                        subject,
                        status,
                        reason,
                      )
                    Ok(accepted_event) ->
                      case ingest.persist(store, metrics, accepted_event) {
                        Ok(_) -> Nil
                        Error(rejection) -> {
                          log.error([
                            #("msg", "nats_message_rejected"),
                            #("source", source_name),
                            #("subject", subject),
                            #("status", string.inspect(rejection.status)),
                            #("reason", rejection.reason),
                          ])
                          Nil
                        }
                      }
                  }
                }
              }
            }
            _, _ ->
              log.error([
                #("msg", "nats_message_rejected"),
                #("source", source_name),
                #("subject", subject),
                #("reason", "storage unavailable"),
              ])
          }
      }
  }
}

/// live config から source を探す。`config.find_source` の薄いラッパー。
fn config_find_nats_source(
  config: Config,
  name: String,
) -> Result(Source, Nil) {
  config.find_source(config, name)
}

fn reject_with_metrics(
  metrics: metrics.Metrics,
  source_name: String,
  subject: String,
  status: Int,
  reason: String,
) -> Nil {
  log.error([
    #("msg", "nats_message_rejected"),
    #("source", source_name),
    #("subject", subject),
    #("status", string.inspect(status)),
    #("reason", reason),
  ])
  let _ = ingest.reject(metrics, source_name, status, reason)
  Nil
}

fn reject_transport(
  state: State,
  subject: String,
  status: Int,
  reason: String,
  size: Int,
) -> Nil {
  log.error([
    #("msg", "nats_message_rejected"),
    #("source", state.source.name),
    #("subject", subject),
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
  subject: String,
  status: Int,
  reason: String,
) -> Nil {
  log.error([
    #("msg", "nats_message_rejected"),
    #("source", state.source.name),
    #("subject", subject),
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
    NatsSource(broker:, subject:, queue_group:, auth:) -> {
      let live_config = current_config(state.config)
      let max_bytes = live_config.server.max_body_bytes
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
          process.self(),
        )
      {
        Ok(pid) -> {
          log.info([
            #("msg", "nats_connecting"),
            #("source", state.source.name),
            #("broker", broker),
          ])
          State(..state, socket: Some(pid), max_bytes_sent: max_bytes)
        }
        Error(reason) -> {
          log.error([
            #("msg", "nats_error"),
            #("source", state.source.name),
            #("broker", broker),
            #("reason", reason),
          ])
          State(..state, socket: None)
        }
      }
    }
    HttpSource -> state
    MqttSource(..) -> state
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
          case nats_ffi.source_is_alive(pid) {
            False -> {
              log.error([
                #("msg", "nats_error"),
                #("source", state.source.name),
                #("broker", source_broker(state.source)),
                #("reason", "connection process exited"),
              ])
              start_socket(State(..state, socket: None))
            }
            True ->
              case max_bytes != state.max_bytes_sent {
                True -> {
                  nats_ffi.source_set_max_bytes(pid, max_bytes)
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
    Some(pid) -> nats_ffi.source_close(pid)
  }
}
