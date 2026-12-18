//// Production integration tests: dispatcher/root tree uses the persistent
//// destination wrapper and reuses NATS/MQTT connections across events.

import gleam/dict
import gleam/erlang/process
import gleam/int
import gleam/list
import gleam/option.{None, Some}
import gleam/string
import vectum/accept
import vectum/clock
import vectum/config
import vectum/config_store
import vectum/delivery
import vectum/destination_connections
import vectum/destination_manager
import vectum/dispatcher
import vectum/ingest
import vectum/log
import vectum/metrics
import vectum/registry
import vectum/shutdown
import vectum/storage
import vectum/supervisor

@external(erlang, "log_capture_ffi", "capture")
fn capture_output(body: fn() -> Nil) -> String

@external(erlang, "process_ffi", "links")
fn process_links(pid: process.Pid) -> List(process.Pid)

@external(erlang, "http_keepalive_ffi", "start")
fn http_keepalive_start(scenario: String) -> Int

@external(erlang, "http_keepalive_ffi", "stop")
fn http_keepalive_stop(port: Int) -> Nil

@external(erlang, "http_keepalive_ffi", "connection_count")
fn http_keepalive_connections(port: Int) -> Int

@external(erlang, "nats_ffi", "start")
fn nats_start() -> Int

@external(erlang, "nats_ffi", "start_auth_error")
fn nats_start_auth_error() -> Int

@external(erlang, "nats_ffi", "stop")
fn nats_stop(port: Int) -> Nil

@external(erlang, "nats_ffi", "published")
fn nats_published(port: Int) -> List(#(String, String))

@external(erlang, "nats_ffi", "connections")
fn nats_connections(port: Int) -> Int

@external(erlang, "mqtt_ffi", "start")
fn mqtt_start() -> Int

@external(erlang, "mqtt_ffi", "start_auth_error")
fn mqtt_start_auth_error() -> Int

@external(erlang, "mqtt_ffi", "stop")
fn mqtt_stop(port: Int) -> Nil

@external(erlang, "mqtt_ffi", "published")
fn mqtt_published(port: Int) -> List(#(String, String, Int, Bool, Int))

@external(erlang, "mqtt_ffi", "connections")
fn mqtt_connections(port: Int) -> Int

type Saved {
  Saved(
    live: Result(config.Config, Nil),
    store: Result(storage.Store, Nil),
    metrics: Result(metrics.Metrics, Nil),
    shutdown: Bool,
  )
}

fn save_globals() -> Saved {
  Saved(
    live: config_store.current(),
    store: registry.get_store(),
    metrics: registry.get_metrics(),
    shutdown: shutdown.is_shutting_down(),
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

fn cleanup_root_tree(session_pids: List(process.Pid)) -> Nil {
  case registry.get_store() {
    Ok(store) ->
      case process.subject_owner(store.subject) {
        Ok(store_pid) ->
          case process_links(store_pid) {
            [sup_pid] -> {
              process.unlink(sup_pid)
              process.kill(sup_pid)
              let _ = wait_until(fn() { !process.is_alive(sup_pid) }, 2000)
              let _ =
                wait_until(
                  fn() {
                    list.all(session_pids, fn(pid) { !process.is_alive(pid) })
                  },
                  2000,
                )
              Nil
            }
            _ -> Nil
          }
        Error(_) -> Nil
      }
    Error(_) -> Nil
  }
  destination_connections.clear_session_map()
  destination_connections.clear_manager_pid()
  config_store.clear_reloader()
  log.clear_worker()
  log.configure(config.default_log_config())
  Nil
}

fn fanout_toml(nats_broker: String, mqtt_broker: String) -> String {
  "[storage]\n"
  <> "path = \":memory:\"\n\n"
  <> "[[sources]]\n"
  <> "name = \"internal\"\n"
  <> "type_from_json = \"type\"\n\n"
  <> "[[destinations]]\n"
  <> "name = \"nats-out\"\n"
  <> "type = \"nats\"\n"
  <> "broker = \""
  <> nats_broker
  <> "\"\n"
  <> "subject = \"fanout.events\"\n"
  <> "timeout_ms = 1000\n\n"
  <> "[[destinations]]\n"
  <> "name = \"mqtt-out\"\n"
  <> "type = \"mqtt\"\n"
  <> "broker = \""
  <> mqtt_broker
  <> "\"\n"
  <> "topic = \"fanout/events\"\n"
  <> "qos = 1\n"
  <> "retain = true\n"
  <> "timeout_ms = 1000\n\n"
  <> "[[routes]]\n"
  <> "name = \"all\"\n"
  <> "source = \"internal\"\n"
  <> "event = \"*\"\n"
  <> "destinations = [\"nats-out\", \"mqtt-out\"]\n\n"
  <> "[delivery]\n"
  <> "max_attempts = 2\n"
  <> "timeout_ms = 1000\n"
  <> "jitter = false\n"
  <> "initial_backoff_ms = 10\n"
  <> "max_backoff_ms = 10\n"
  <> "concurrency = 8\n"
}

pub fn root_tree_dispatcher_fanout_reuses_nats_and_mqtt_connections_test() {
  let saved = save_globals()
  let nats_port = nats_start()
  let mqtt_port = mqtt_start()
  let natrs_broker = "nats://127.0.0.1:" <> int.to_string(nats_port)
  let mqtt_broker = "mqtt://127.0.0.1:" <> int.to_string(mqtt_port)
  let toml = fanout_toml(natrs_broker, mqtt_broker)
  let assert Ok(cfg) = config.parse_with(toml, fn(_) { Error(Nil) })
  config_store.publish(cfg)
  let assert Ok(_) =
    supervisor.start_tree(
      cfg,
      "tmp/vectum-destination-integration.toml",
      destination_connections.send,
    )
  assert wait_until(
    fn() {
      case registry.get_store_alive(), registry.get_metrics_alive() {
        Ok(_), Ok(_) ->
          dict.size(destination_connections.current_session_map()) == 2
        _, _ -> False
      }
    },
    3000,
  )
  let assert Ok(store) = registry.get_store_alive()
  let assert Ok(m) = registry.get_metrics_alive()
  let session_pids =
    list.map(
      dict.to_list(destination_connections.current_session_map()),
      fn(entry) { entry.1 },
    )

  list.each([1, 2, 3], fn(i) {
    let body = "{\"type\":\"ping\",\"n\":" <> int.to_string(i) <> "}"
    let event_id = "evt-fanout-" <> int.to_string(i)
    let assert Ok(accepted) =
      accept.normalize(
        cfg,
        "internal",
        "application/json",
        [],
        body,
        "2026-01-01T00:00:00.000Z",
        event_id,
      )
    let assert Ok(_) = ingest.persist(store, m, accepted)
    Nil
  })
  let succeeded =
    wait_until(
      fn() {
        case metrics.snapshot(m) {
          Ok(snap) -> snap.deliveries_success >= 6
          Error(_) -> False
        }
      },
      6000,
    )
  assert wait_until(
    fn() {
      list.length(nats_published(nats_port)) == 3
      && list.length(mqtt_published(mqtt_port)) == 3
    },
    3000,
  )
  let nats_entries = nats_published(nats_port)
  let mqtt_entries = mqtt_published(mqtt_port)
  let nats_conns = nats_connections(nats_port)
  let mqtt_conns = mqtt_connections(mqtt_port)
  cleanup_root_tree(session_pids)
  nats_stop(nats_port)
  mqtt_stop(mqtt_port)
  restore_globals(saved)

  assert succeeded
  assert nats_conns == 1
  assert mqtt_conns == 1
  assert list.all(nats_entries, fn(entry) { entry.0 == "fanout.events" })
  assert list.all(mqtt_entries, fn(entry) {
    entry.0 == "fanout/events" && entry.2 == 1 && entry.3 == True
  })
  assert list.any(nats_entries, fn(entry) {
    string.contains(entry.1, "\"id\":\"evt-fanout-1\"")
  })
  assert list.any(mqtt_entries, fn(entry) {
    string.contains(entry.1, "\"id\":\"evt-fanout-3\"")
  })
}

pub fn production_dispatcher_auth_failures_dead_letter_with_exact_errors_test() {
  let saved = save_globals()
  let nats_port = nats_start_auth_error()
  let mqtt_port = mqtt_start_auth_error()
  let nats_secret = "dispatcher-nats-secret-token"
  let mqtt_secret = "dispatcher-mqtt-secret-pass"
  let toml =
    "[storage]\npath = \":memory:\"\n\n"
    <> "[[sources]]\n"
    <> "name = \"internal\"\n"
    <> "type_from_json = \"type\"\n\n"
    <> "[[destinations]]\n"
    <> "name = \"nats-auth\"\n"
    <> "type = \"nats\"\n"
    <> "broker = \"nats://127.0.0.1:"
    <> int.to_string(nats_port)
    <> "\"\n"
    <> "subject = \"out.events\"\n"
    <> "token = \""
    <> nats_secret
    <> "\"\n"
    <> "timeout_ms = 1000\n\n"
    <> "[[destinations]]\n"
    <> "name = \"mqtt-auth\"\n"
    <> "type = \"mqtt\"\n"
    <> "broker = \"mqtt://127.0.0.1:"
    <> int.to_string(mqtt_port)
    <> "\"\n"
    <> "topic = \"out/events\"\n"
    <> "qos = 1\n"
    <> "username = \"alice\"\n"
    <> "password = \""
    <> mqtt_secret
    <> "\"\n"
    <> "timeout_ms = 1000\n\n"
    <> "[[routes]]\n"
    <> "name = \"all\"\n"
    <> "source = \"internal\"\n"
    <> "event = \"*\"\n"
    <> "destinations = [\"nats-auth\", \"mqtt-auth\"]\n\n"
    <> "[delivery]\n"
    <> "max_attempts = 5\n"
    <> "timeout_ms = 1000\n"
    <> "jitter = false\n"
    <> "initial_backoff_ms = 10\n"
    <> "max_backoff_ms = 10\n"
  let assert Ok(cfg) = config.parse_with(toml, fn(_) { Error(Nil) })
  config_store.publish(cfg)
  let assert Ok(store) = storage.start(":memory:")
  let assert Ok(m) = metrics.start()
  let assert Ok(accepted) =
    accept.normalize(
      cfg,
      "internal",
      "application/json",
      [],
      "{\"type\":\"ping\"}",
      "2026-01-01T00:00:00.000Z",
      "evt-auth-dead",
    )
  let assert Ok(_) = ingest.persist(store, m, accepted)
  let assert Ok([first, second]) =
    storage.call_claim_due(store, clock.now_ms(), 10)
  let manager_subject = process.new_subject()
  let logs =
    capture_output(fn() {
      let assert Ok(started) = destination_manager.start_supervised(cfg)
      process.send(manager_subject, started.data)
      dispatcher.process_one(cfg, store, m, destination_connections.send, first)
      dispatcher.process_one(
        cfg,
        store,
        m,
        destination_connections.send,
        second,
      )
      Nil
    })
  let assert Ok(manager) = process.receive(manager_subject, 1000)
  let assert Ok(dead) = storage.call_list_dead(store)
  let nats_conns = nats_connections(nats_port)
  let mqtt_conns = mqtt_connections(mqtt_port)
  destination_manager.stop(manager)
  let _ =
    wait_until(
      fn() { dict.size(destination_connections.current_session_map()) == 0 },
      2000,
    )
  destination_connections.clear_session_map()
  destination_connections.clear_manager_pid()
  kill_subject(store.subject)
  kill_subject(m.subject)
  nats_stop(nats_port)
  mqtt_stop(mqtt_port)
  restore_globals(saved)

  assert list.length(dead) == 2
  assert list.all(dead, fn(delivery_row) { delivery_row.attempts == 1 })
  let nats_dead =
    list.find(dead, fn(delivery_row) { delivery_row.destination == "nats-auth" })
  let mqtt_dead =
    list.find(dead, fn(delivery_row) { delivery_row.destination == "mqtt-auth" })
  let assert Ok(nats_row) = nats_dead
  let assert Ok(mqtt_row) = mqtt_dead
  assert nats_row.last_error
    == Some("nats publish failed: permanent: Authorization Violation")
  assert mqtt_row.last_error
    == Some("mqtt publish failed: permanent: connack: not authorized")
  assert nats_conns == 1
  assert mqtt_conns == 1
  assert string.contains(logs, "nats_publish_failed")
  assert string.contains(logs, "mqtt_publish_failed")
  assert !string.contains(logs, nats_secret)
  assert !string.contains(logs, mqtt_secret)
}

pub fn production_wrapper_http_outgoing_uses_keepalive_test() {
  let port = http_keepalive_start("ok")
  let outgoing =
    delivery.HttpOutgoing(
      url: "http://127.0.0.1:" <> int.to_string(port) <> "/events",
      headers: [
        #("content-type", "application/json"),
        #("user-agent", "vectum/0.1.0"),
        #("x-event-id", "evt-http-wrapper"),
        #("idempotency-key", "evt-http-wrapper"),
      ],
      body: "{\"ok\":true}",
      timeout_ms: 2000,
    )
  let results =
    list.map([outgoing, outgoing, outgoing], destination_connections.send)
  let conns = http_keepalive_connections(port)
  http_keepalive_stop(port)
  assert results
    == [
      delivery.Status(200, None),
      delivery.Status(200, None),
      delivery.Status(200, None),
    ]
  assert conns == 1
}
