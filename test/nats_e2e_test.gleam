import gleam/bit_array
import gleam/dict
import gleam/erlang/process
import gleam/int
import gleam/list
import gleam/option.{None}
import gleam/string
import mist
import vectum/config
import vectum/config_store
import vectum/delivery
import vectum/dispatcher
import vectum/event
import vectum/ingress
import vectum/metrics
import vectum/nats_manager
import vectum/registry
import vectum/shutdown
import vectum/storage

@external(erlang, "nats_ffi", "start")
fn nats_server_start() -> Int

@external(erlang, "nats_ffi", "stop")
fn nats_server_stop(port: Int) -> Nil

@external(erlang, "nats_ffi", "publish")
fn nats_server_publish(port: Int, subject: String, payload: String) -> Nil

@external(erlang, "nats_ffi", "active_connections")
fn nats_server_active(port: Int) -> Int

@external(erlang, "nats_ffi", "subscribes")
fn nats_server_subscribes(port: Int) -> List(String)

@external(erlang, "nats_ffi", "published")
fn nats_server_published(port: Int) -> List(#(String, String))

@external(erlang, "http_sink_ffi", "start")
fn sink_start() -> Int

@external(erlang, "http_sink_ffi", "stop")
fn sink_stop(port: Int) -> Nil

@external(erlang, "http_sink_ffi", "requests")
fn sink_requests(port: Int) -> List(#(String, String))

@external(erlang, "http_ffi", "send_raw_fast")
fn http_send_raw(port: Int, packet: BitArray) -> BitArray

type Saved {
  Saved(
    live: Result(config.Config, Nil),
    store: Result(storage.Store, Nil),
    metrics: Result(metrics.Metrics, Nil),
    shutdown: Bool,
  )
}

fn save_globals() -> Saved {
  let saved_shutdown = shutdown.is_shutting_down()
  shutdown.set_shutting_down(False)
  Saved(
    live: config_store.current(),
    store: registry.get_store(),
    metrics: registry.get_metrics(),
    shutdown: saved_shutdown,
  )
}

fn restore_globals(saved: Saved) -> Nil {
  case saved.live {
    Ok(live) -> config_store.publish(live)
    Error(_) -> config_store.clear()
  }
  case saved.store {
    Ok(store) -> registry.put_store(store)
    Error(_) -> Nil
  }
  case saved.metrics {
    Ok(m) -> registry.put_metrics(m)
    Error(_) -> Nil
  }
  shutdown.set_shutting_down(saved.shutdown)
  Nil
}

fn kill_subject(subject: process.Subject(a)) -> Nil {
  case process.subject_owner(subject) {
    Ok(pid) -> {
      process.unlink(pid)
      process.kill(pid)
    }
    Error(_) -> Nil
  }
  Nil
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

fn post_packet(path: String, body: String) -> BitArray {
  bit_array.from_string(
    "POST "
    <> path
    <> " HTTP/1.1\r\n"
    <> "host: 127.0.0.1\r\n"
    <> "content-type: application/json\r\n"
    <> "content-length: "
    <> int.to_string(string.byte_size(body))
    <> "\r\n"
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

pub fn nats_to_vectum_to_http_destination_test() {
  let saved = save_globals()
  let nats_port = nats_server_start()
  let sink_port = sink_start()
  let toml =
    "[server]\n"
    <> "host = \"127.0.0.1\"\n"
    <> "max_body_bytes = 1024\n\n"
    <> "[storage]\n"
    <> "path = \":memory:\"\n\n"
    <> "[[sources]]\n"
    <> "name = \"bus\"\n"
    <> "type = \"nats\"\n"
    <> "broker = \"nats://127.0.0.1:"
    <> int.to_string(nats_port)
    <> "\"\n"
    <> "subject = \"events.>\"\n"
    <> "type_from_json = \"type\"\n\n"
    <> "[[destinations]]\n"
    <> "name = \"sink\"\n"
    <> "type = \"http\"\n"
    <> "url = \"http://127.0.0.1:"
    <> int.to_string(sink_port)
    <> "/hook\"\n\n"
    <> "[[routes]]\n"
    <> "name = \"all\"\n"
    <> "source = \"bus\"\n"
    <> "event = \"*\"\n"
    <> "destinations = [\"sink\"]\n\n"
    <> "[routes.transform]\n"
    <> "set.\"via\" = \"nats-source\"\n\n"
    <> "[delivery]\n"
    <> "max_attempts = 2\n"
    <> "timeout_ms = 2000\n"
    <> "initial_backoff_ms = 1\n"
    <> "max_backoff_ms = 1\n"
    <> "jitter = false\n"
  let assert Ok(cfg) = config.parse_with(toml, fn(_) { Error(Nil) })
  let assert Ok(store) = storage.start(":memory:")
  let assert Ok(m) = metrics.start()
  registry.put_store(store)
  registry.put_metrics(m)
  config_store.publish(cfg)
  let assert Ok(started) = nats_manager.start_supervised(cfg)
  let manager = started.data
  assert wait_until(
    fn() {
      nats_server_active(nats_port) == 1
      && list.length(nats_server_subscribes(nats_port)) >= 1
    },
    5000,
  )

  let _ =
    nats_server_publish(
      nats_port,
      "events.created",
      "{\"type\":\"ping\",\"n\":{\"k\":\"v\"}}",
    )
  assert wait_until(
    fn() {
      case storage.call_list_events(store, None, None, 10) {
        Ok(events) -> list.length(events) == 1
        _ -> False
      }
    },
    4000,
  )
  let assert Ok([stored]) = storage.call_list_events(store, None, None, 10)

  let assert Ok(1) = dispatcher.tick(cfg, store, m, delivery.send)
  assert wait_until(
    fn() {
      case sink_requests(sink_port), storage.call_pending_count(store) {
        requests, Ok(0) -> list.is_empty(requests) == False
        _, _ -> False
      }
    },
    5000,
  )
  let assert [#(path, body)] = sink_requests(sink_port)
  assert path == "/hook"
  let assert Ok(envelope) = event.parse_json(body)
  assert event.get_path(envelope, "id") == Ok(event.String(stored.id))
  assert event.get_path(envelope, "source") == Ok(event.String("bus"))
  assert event.get_path(envelope, "type") == Ok(event.String("ping"))
  assert event.get_path(envelope, "data.n.k") == Ok(event.String("v"))
  assert event.get_path(envelope, "data.via") == Ok(event.String("nats-source"))
  let assert Ok(event.Object(metadata)) = event.get_path(envelope, "metadata")
  assert dict.get(metadata, "nats.subject")
    == Ok(event.String("events.created"))
  let assert Ok(snap) = metrics.snapshot(m)
  assert snap.events_received == 1
  assert snap.deliveries_success == 1

  nats_manager.stop(manager)
  let _ = wait_until(fn() { nats_server_active(nats_port) == 0 }, 2000)
  nats_server_stop(nats_port)
  sink_stop(sink_port)
  restore_globals(saved)
  kill_subject(store.subject)
  kill_subject(m.subject)
}

pub fn http_to_vectum_to_nats_destination_test() {
  let saved = save_globals()
  let nats_port = nats_server_start()
  let toml =
    "[server]\n"
    <> "host = \"127.0.0.1\"\n"
    <> "max_body_bytes = 1024\n\n"
    <> "[storage]\n"
    <> "path = \":memory:\"\n\n"
    <> "[[sources]]\n"
    <> "name = \"internal\"\n"
    <> "type_from_json = \"type\"\n\n"
    <> "[[destinations]]\n"
    <> "name = \"out\"\n"
    <> "type = \"nats\"\n"
    <> "broker = \"nats://127.0.0.1:"
    <> int.to_string(nats_port)
    <> "\"\n"
    <> "subject = \"out.events\"\n"
    <> "timeout_ms = 2000\n\n"
    <> "[[routes]]\n"
    <> "name = \"all\"\n"
    <> "source = \"internal\"\n"
    <> "event = \"*\"\n"
    <> "destinations = [\"out\"]\n\n"
    <> "[routes.transform]\n"
    <> "set.\"channel\" = \"http-to-nats\"\n\n"
    <> "[delivery]\n"
    <> "max_attempts = 2\n"
    <> "timeout_ms = 2000\n"
    <> "initial_backoff_ms = 1\n"
    <> "max_backoff_ms = 1\n"
    <> "jitter = false\n"
  let assert Ok(cfg) = config.parse_with(toml, fn(_) { Error(Nil) })
  let assert Ok(store) = storage.start(":memory:")
  let assert Ok(m) = metrics.start()

  let port_subject = process.new_subject()
  let assert Ok(started) =
    ingress.service(cfg, store, m)
    |> mist.new
    |> mist.after_start(fn(port, _scheme, _address) {
      process.send(port_subject, port)
      Nil
    })
    |> mist.bind("127.0.0.1")
    |> mist.port(0)
    |> mist.start
  let assert Ok(http_port) = process.receive(port_subject, 5000)

  let response =
    http_send_raw(
      http_port,
      post_packet("/events/internal", "{\"type\":\"ping\",\"n\":2}"),
    )
  assert string.starts_with(status_line(response), "HTTP/1.1 202")
  assert wait_until(
    fn() {
      case storage.call_list_events(store, None, None, 10) {
        Ok(events) -> list.length(events) == 1
        _ -> False
      }
    },
    2000,
  )
  let assert Ok([stored]) = storage.call_list_events(store, None, None, 10)

  let assert Ok(1) = dispatcher.tick(cfg, store, m, delivery.send)
  assert wait_until(
    fn() { list.length(nats_server_published(nats_port)) == 1 },
    4000,
  )
  assert wait_until(fn() { storage.call_pending_count(store) == Ok(0) }, 3000)
  let assert [#(subject, payload)] = nats_server_published(nats_port)
  assert subject == "out.events"
  let assert Ok(envelope) = event.parse_json(payload)
  assert event.get_path(envelope, "id") == Ok(event.String(stored.id))
  assert event.get_path(envelope, "source") == Ok(event.String("internal"))
  assert event.get_path(envelope, "type") == Ok(event.String("ping"))
  assert event.get_path(envelope, "data.n") == Ok(event.Int(2))
  assert event.get_path(envelope, "data.channel")
    == Ok(event.String("http-to-nats"))
  let assert Ok(snap) = metrics.snapshot(m)
  assert snap.events_received == 1
  assert snap.deliveries_success == 1

  process.unlink(started.pid)
  process.kill(started.pid)
  nats_server_stop(nats_port)
  restore_globals(saved)
  kill_subject(store.subject)
  kill_subject(m.subject)
}
