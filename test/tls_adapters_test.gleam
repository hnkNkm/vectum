import gleam/dict
import gleam/erlang/process
import gleam/int
import gleam/list
import gleam/option.{None}
import gleam/string
import vectum/config
import vectum/config_store
import vectum/delivery
import vectum/destination_connections
import vectum/destination_manager
import vectum/metrics
import vectum/mqtt_manager
import vectum/nats_manager
import vectum/publish_error
import vectum/registry
import vectum/retry.{type Policy, Policy}
import vectum/shutdown
import vectum/storage

@external(erlang, "log_capture_ffi", "capture")
fn capture_output(body: fn() -> Nil) -> String

@external(erlang, "tls_proxy_ffi", "start")
fn tls_start(target_port: Int) -> Int

@external(erlang, "tls_proxy_ffi", "stop")
fn tls_stop(port: Int) -> Nil

@external(erlang, "tls_proxy_ffi", "handshake_ok")
fn tls_handshake_ok(port: Int) -> Int

@external(erlang, "tls_proxy_ffi", "handshake_failed")
fn tls_handshake_failed(port: Int) -> Int

@external(erlang, "tls_proxy_ffi", "with_trusted_ca")
fn with_trusted_ca(body: fn() -> Nil) -> Nil

@external(erlang, "tls_proxy_ffi", "connections")
fn tls_connections(port: Int) -> Int

@external(erlang, "source_test_ffi", "repeat_binary")
fn repeat_binary(chunk: String, times: Int) -> String

@external(erlang, "source_test_ffi", "now_ms")
fn now_ms() -> Int

@external(erlang, "vectum_nats_ffi", "publish")
fn nats_publish_raw(
  broker: String,
  token: String,
  username: String,
  password: String,
  subject: String,
  payload: String,
  timeout_ms: Int,
) -> Result(Nil, publish_error.PublishError)

@external(erlang, "vectum_mqtt_ffi", "publish")
fn mqtt_publish_raw(
  broker: String,
  username: String,
  password: String,
  client_id: String,
  topic: String,
  payload: String,
  qos: Int,
  retain: Bool,
  keepalive: Int,
  timeout_ms: Int,
) -> Result(Nil, publish_error.PublishError)

@external(erlang, "nats_ffi", "start")
fn nats_server_start() -> Int

@external(erlang, "nats_ffi", "start_no_read")
fn nats_server_start_no_read() -> Int

@external(erlang, "nats_ffi", "stop")
fn nats_server_stop(port: Int) -> Nil

@external(erlang, "nats_ffi", "publish")
fn nats_server_publish(port: Int, subject: String, payload: String) -> Nil

@external(erlang, "nats_ffi", "published")
fn nats_server_published(port: Int) -> List(#(String, String))

@external(erlang, "nats_ffi", "connections")
fn nats_server_connections(port: Int) -> Int

@external(erlang, "nats_ffi", "active_connections")
fn nats_server_active_connections(port: Int) -> Int

@external(erlang, "nats_ffi", "connects")
fn nats_server_connects(port: Int) -> List(String)

@external(erlang, "nats_ffi", "subscribes")
fn nats_server_subscribes(port: Int) -> List(String)

@external(erlang, "mqtt_ffi", "start")
fn mqtt_server_start() -> Int

@external(erlang, "mqtt_ffi", "start_no_read")
fn mqtt_server_start_no_read() -> Int

@external(erlang, "mqtt_ffi", "stop")
fn mqtt_server_stop(port: Int) -> Nil

@external(erlang, "mqtt_ffi", "publish_qos")
fn mqtt_server_publish_qos(
  port: Int,
  topic: String,
  payload: String,
  qos: Int,
  retain: Bool,
) -> Nil

@external(erlang, "mqtt_ffi", "published")
fn mqtt_server_published(port: Int) -> List(#(String, String, Int, Bool, Int))

@external(erlang, "mqtt_ffi", "connections")
fn mqtt_server_connections(port: Int) -> Int

@external(erlang, "mqtt_ffi", "active_connections")
fn mqtt_server_active_connections(port: Int) -> Int

@external(erlang, "mqtt_ffi", "connects")
fn mqtt_server_connects(port: Int) -> List(#(String, String, String, Int, Bool))

@external(erlang, "mqtt_ffi", "subscribes")
fn mqtt_server_subscribes(port: Int) -> List(#(Int, String, Int))

@external(erlang, "mqtt_ffi", "pubacks")
fn mqtt_server_pubacks(port: Int) -> List(Int)

const nats_secret = "nats-tls-dest-secret-token"

const mqtt_secret = "mqtt-tls-dest-secret-pass"

fn no_env(_name: String) -> Result(String, Nil) {
  Error(Nil)
}

fn policy() -> Policy {
  Policy(3, 1000, 60_000, 10_000, False)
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
    Ok(metrics) -> registry.put_metrics(metrics)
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

fn reject_self_signed_reason(reason: String, secret: String, prefix: String) {
  assert string.starts_with(reason, prefix)
  assert !string.starts_with(reason, "permanent:")
  assert !string.contains(reason, "permanent:")
  assert !string.contains(reason, secret)
  assert string.contains(reason, "tls_alert")
    || string.contains(reason, "unknown_ca")
    || string.contains(reason, "certificate")
}

pub fn nats_destination_tls_rejects_untrusted_self_signed_cert_test() {
  let broker_port = nats_server_start()
  let tls_port = tls_start(broker_port)
  let outgoing =
    delivery.NatsOutgoing(
      broker: "tls://127.0.0.1:" <> int.to_string(tls_port),
      subject: "out.events",
      auth: config.NatsTokenAuth(nats_secret),
      body: "{\"ok\":true}",
      timeout_ms: 2000,
    )
  let result_subject = process.new_subject()
  let logs =
    capture_output(fn() {
      process.send(result_subject, delivery.send_nats(outgoing))
      Nil
    })
  let assert Ok(result) = process.receive(result_subject, 2000)
  assert wait_until(fn() { tls_handshake_failed(tls_port) >= 1 }, 2000)
  let ok_handshakes = tls_handshake_ok(tls_port)
  let failed_handshakes = tls_handshake_failed(tls_port)
  let target_connections = nats_server_connections(broker_port)
  let published = nats_server_published(broker_port)
  tls_stop(tls_port)
  nats_server_stop(broker_port)

  case result {
    delivery.ConnectFailed(reason) ->
      reject_self_signed_reason(
        reason,
        nats_secret,
        "nats publish failed: connect: ",
      )
    _ -> panic as "expected ConnectFailed for untrusted TLS NATS broker"
  }
  let assert delivery.RetryScheduled(1, 1000, _) =
    delivery.decide(policy(), 0, result, 0, 0.0)
  assert ok_handshakes == 0
  assert failed_handshakes >= 1
  assert target_connections == 0
  assert published == []
  assert string.contains(logs, "nats_publish_failed")
  assert !string.contains(logs, nats_secret)
}

pub fn mqtt_destination_tls_rejects_untrusted_self_signed_cert_test() {
  let broker_port = mqtt_server_start()
  let tls_port = tls_start(broker_port)
  let outgoing =
    delivery.MqttOutgoing(
      broker: "mqtts://127.0.0.1:" <> int.to_string(tls_port),
      topic: "out/events",
      qos: 1,
      retain: False,
      client_id: None,
      keepalive: 30,
      auth: config.MqttUserPassAuth("alice", mqtt_secret),
      body: "{\"ok\":true}",
      timeout_ms: 2000,
    )
  let result_subject = process.new_subject()
  let logs =
    capture_output(fn() {
      process.send(result_subject, delivery.send_mqtt(outgoing))
      Nil
    })
  let assert Ok(result) = process.receive(result_subject, 2000)
  assert wait_until(fn() { tls_handshake_failed(tls_port) >= 1 }, 2000)
  let ok_handshakes = tls_handshake_ok(tls_port)
  let failed_handshakes = tls_handshake_failed(tls_port)
  let target_connections = mqtt_server_connections(broker_port)
  let published = mqtt_server_published(broker_port)
  tls_stop(tls_port)
  mqtt_server_stop(broker_port)

  case result {
    delivery.ConnectFailed(reason) ->
      reject_self_signed_reason(
        reason,
        mqtt_secret,
        "mqtt publish failed: connect: ",
      )
    _ -> panic as "expected ConnectFailed for untrusted TLS MQTT broker"
  }
  let assert delivery.RetryScheduled(1, 1000, _) =
    delivery.decide(policy(), 0, result, 0, 0.0)
  assert ok_handshakes == 0
  assert failed_handshakes >= 1
  assert target_connections == 0
  assert published == []
  assert string.contains(logs, "mqtt_publish_failed")
  assert !string.contains(logs, mqtt_secret)
}

fn source_config(
  host: String,
  nats_tls_port: Int,
  mqtt_tls_port: Int,
) -> String {
  "[server]\n"
  <> "host = \"127.0.0.1\"\n"
  <> "max_body_bytes = 1024\n\n"
  <> "[storage]\n"
  <> "path = \":memory:\"\n\n"
  <> "[[sources]]\n"
  <> "name = \"nats-bus\"\n"
  <> "type = \"nats\"\n"
  <> "broker = \"tls://"
  <> host
  <> ":"
  <> int.to_string(nats_tls_port)
  <> "\"\n"
  <> "subject = \"events.>\"\n"
  <> "token = \""
  <> nats_secret
  <> "\"\n"
  <> "type_fixed = \"ping\"\n\n"
  <> "[[sources]]\n"
  <> "name = \"mqtt-bus\"\n"
  <> "type = \"mqtt\"\n"
  <> "broker = \"mqtts://"
  <> host
  <> ":"
  <> int.to_string(mqtt_tls_port)
  <> "\"\n"
  <> "topic = \"sensors/#\"\n"
  <> "qos = 1\n"
  <> "username = \"alice\"\n"
  <> "password = \""
  <> mqtt_secret
  <> "\"\n"
  <> "type_fixed = \"ping\"\n\n"
  <> "[[destinations]]\n"
  <> "name = \"http-out\"\n"
  <> "url = \"http://127.0.0.1:9/out\"\n\n"
  <> "[[routes]]\n"
  <> "name = \"nats\"\n"
  <> "source = \"nats-bus\"\n"
  <> "event = \"*\"\n"
  <> "destinations = [\"http-out\"]\n\n"
  <> "[[routes]]\n"
  <> "name = \"mqtt\"\n"
  <> "source = \"mqtt-bus\"\n"
  <> "event = \"*\"\n"
  <> "destinations = [\"http-out\"]\n"
}

pub fn sources_reject_untrusted_tls_and_log_without_secret_test() {
  let nats_port = nats_server_start()
  let nats_tls = tls_start(nats_port)
  let mqtt_port = mqtt_server_start()
  let mqtt_tls = tls_start(mqtt_port)
  let saved = save_globals()
  let assert Ok(cfg) =
    config.parse_with(source_config("127.0.0.1", nats_tls, mqtt_tls), no_env)
  let assert Ok(store) = storage.start(":memory:")
  let assert Ok(m) = metrics.start()
  registry.put_store(store)
  registry.put_metrics(m)
  config_store.publish(cfg)

  let logs =
    capture_output(fn() {
      let assert Ok(nats_started) = nats_manager.start_supervised(cfg)
      let assert Ok(mqtt_started) = mqtt_manager.start_supervised(cfg)
      let nats_mgr = nats_started.data
      let mqtt_mgr = mqtt_started.data
      let nats_workers =
        list.map(nats_manager.worker_pids(nats_mgr), fn(item) { item.1 })
      let mqtt_workers =
        list.map(mqtt_manager.worker_pids(mqtt_mgr), fn(item) { item.1 })
      // Two handshake attempts guarantee the worker consumed and logged the
      // first disconnected/reconnecting event before shutdown.
      assert wait_until(
        fn() {
          tls_handshake_failed(nats_tls) >= 2
          && tls_handshake_failed(mqtt_tls) >= 2
        },
        6000,
      )
      nats_manager.stop(nats_mgr)
      mqtt_manager.stop(mqtt_mgr)
      assert wait_until(
        fn() {
          !process.is_alive(nats_started.pid)
          && !process.is_alive(mqtt_started.pid)
          && list.all(nats_workers, fn(pid) { !process.is_alive(pid) })
          && list.all(mqtt_workers, fn(pid) { !process.is_alive(pid) })
        },
        4000,
      )
      Nil
    })
  let nats_failed = tls_handshake_failed(nats_tls)
  let nats_ok = tls_handshake_ok(nats_tls)
  let mqtt_failed = tls_handshake_failed(mqtt_tls)
  let mqtt_ok = tls_handshake_ok(mqtt_tls)
  let nats_target_connections = nats_server_connections(nats_port)
  let mqtt_target_connections = mqtt_server_connections(mqtt_port)
  tls_stop(nats_tls)
  tls_stop(mqtt_tls)
  nats_server_stop(nats_port)
  mqtt_server_stop(mqtt_port)
  kill_subject(store.subject)
  kill_subject(m.subject)
  restore_globals(saved)

  assert nats_ok == 0
  assert mqtt_ok == 0
  assert nats_failed >= 2
  assert mqtt_failed >= 2
  assert nats_target_connections == 0
  assert mqtt_target_connections == 0
  assert string.contains(logs, "nats_disconnected")
  assert string.contains(logs, "mqtt_disconnected")
  assert !string.contains(logs, "nats_connected")
  assert !string.contains(logs, "mqtt_connected")
  assert string.contains(logs, "tls_alert")
    || string.contains(logs, "unknown_ca")
    || string.contains(logs, "certificate")
  assert !string.contains(logs, nats_secret)
  assert !string.contains(logs, mqtt_secret)
}

pub fn trusted_ca_allows_tls_destination_publish_test() {
  let nats_port = nats_server_start()
  let nats_tls = tls_start(nats_port)
  let mqtt_port = mqtt_server_start()
  let mqtt_tls = tls_start(mqtt_port)
  let result_subject = process.new_subject()
  with_trusted_ca(fn() {
    let nats_out =
      delivery.NatsOutgoing(
        broker: "tls://localhost:" <> int.to_string(nats_tls),
        subject: "out.events",
        auth: config.NatsTokenAuth(nats_secret),
        body: "{\"ok\":true}",
        timeout_ms: 3000,
      )
    let mqtt_out =
      delivery.MqttOutgoing(
        broker: "mqtts://localhost:" <> int.to_string(mqtt_tls),
        topic: "out/events",
        qos: 1,
        retain: False,
        client_id: None,
        keepalive: 30,
        auth: config.MqttUserPassAuth("alice", mqtt_secret),
        body: "{\"ok\":true}",
        timeout_ms: 3000,
      )
    process.send(result_subject, #(
      delivery.send_nats(nats_out),
      delivery.send_mqtt(mqtt_out),
    ))
    Nil
  })
  let assert Ok(#(nats_result, mqtt_result)) =
    process.receive(result_subject, 5000)
  let nats_ok = tls_handshake_ok(nats_tls)
  let nats_failed = tls_handshake_failed(nats_tls)
  let mqtt_ok = tls_handshake_ok(mqtt_tls)
  let mqtt_failed = tls_handshake_failed(mqtt_tls)
  let nats_published = nats_server_published(nats_port)
  let nats_connects = nats_server_connects(nats_port)
  let mqtt_published = mqtt_server_published(mqtt_port)
  let mqtt_connects = mqtt_server_connects(mqtt_port)
  tls_stop(nats_tls)
  tls_stop(mqtt_tls)
  nats_server_stop(nats_port)
  mqtt_server_stop(mqtt_port)

  assert nats_result == delivery.Published
  assert mqtt_result == delivery.Published
  assert nats_ok >= 1
  assert nats_failed == 0
  assert mqtt_ok >= 1
  assert mqtt_failed == 0
  assert nats_published == [#("out.events", "{\"ok\":true}")]
  assert mqtt_published == [#("out/events", "{\"ok\":true}", 1, False, 1)]
  assert list.any(nats_connects, fn(json) {
    string.contains(json, "\"auth_token\":\"" <> nats_secret <> "\"")
  })
  let assert [connect] = mqtt_connects
  let #(client_id, username, password, keepalive, clean) = connect
  assert string.starts_with(client_id, "vectum-dst-")
  assert username == "alice"
  assert password == mqtt_secret
  assert keepalive == 30
  assert clean
}

pub fn trusted_ca_still_rejects_hostname_mismatch_test() {
  let nats_port = nats_server_start()
  let nats_tls = tls_start(nats_port)
  let mqtt_port = mqtt_server_start()
  let mqtt_tls = tls_start(mqtt_port)
  let result_subject = process.new_subject()
  with_trusted_ca(fn() {
    let nats_out =
      delivery.NatsOutgoing(
        broker: "tls://127.0.0.1:" <> int.to_string(nats_tls),
        subject: "out.events",
        auth: config.NatsTokenAuth(nats_secret),
        body: "{}",
        timeout_ms: 2000,
      )
    let mqtt_out =
      delivery.MqttOutgoing(
        broker: "mqtts://127.0.0.1:" <> int.to_string(mqtt_tls),
        topic: "out/events",
        qos: 0,
        retain: False,
        client_id: None,
        keepalive: 30,
        auth: config.MqttUserPassAuth("alice", mqtt_secret),
        body: "{}",
        timeout_ms: 2000,
      )
    process.send(result_subject, #(
      delivery.send_nats(nats_out),
      delivery.send_mqtt(mqtt_out),
    ))
    Nil
  })
  let assert Ok(#(nats_result, mqtt_result)) =
    process.receive(result_subject, 5000)
  assert wait_until(
    fn() {
      tls_handshake_failed(nats_tls) >= 1 && tls_handshake_failed(mqtt_tls) >= 1
    },
    2000,
  )
  let nats_ok = tls_handshake_ok(nats_tls)
  let mqtt_ok = tls_handshake_ok(mqtt_tls)
  let nats_failed = tls_handshake_failed(nats_tls)
  let mqtt_failed = tls_handshake_failed(mqtt_tls)
  let nats_target_connections = nats_server_connections(nats_port)
  let mqtt_target_connections = mqtt_server_connections(mqtt_port)
  tls_stop(nats_tls)
  tls_stop(mqtt_tls)
  nats_server_stop(nats_port)
  mqtt_server_stop(mqtt_port)

  case nats_result {
    delivery.ConnectFailed(reason) -> {
      assert string.contains(reason, "bad_certificate")
        || string.contains(reason, "hostname")
    }
    _ -> panic as "expected NATS hostname mismatch failure"
  }
  case mqtt_result {
    delivery.ConnectFailed(reason) -> {
      assert string.contains(reason, "bad_certificate")
        || string.contains(reason, "hostname")
    }
    _ -> panic as "expected MQTT hostname mismatch failure"
  }
  assert nats_ok == 0
  assert mqtt_ok == 0
  assert nats_failed >= 1
  assert mqtt_failed >= 1
  assert nats_target_connections == 0
  assert mqtt_target_connections == 0
}

pub fn trusted_ca_allows_tls_sources_to_receive_test() {
  let nats_port = nats_server_start()
  let nats_tls = tls_start(nats_port)
  let mqtt_port = mqtt_server_start()
  let mqtt_tls = tls_start(mqtt_port)
  let saved = save_globals()
  let assert Ok(cfg) =
    config.parse_with(source_config("localhost", nats_tls, mqtt_tls), no_env)
  let assert Ok(store) = storage.start(":memory:")
  let assert Ok(m) = metrics.start()
  registry.put_store(store)
  registry.put_metrics(m)
  config_store.publish(cfg)

  let logs =
    capture_output(fn() {
      with_trusted_ca(fn() {
        let assert Ok(nats_started) = nats_manager.start_supervised(cfg)
        let assert Ok(mqtt_started) = mqtt_manager.start_supervised(cfg)
        let nats_mgr = nats_started.data
        let mqtt_mgr = mqtt_started.data
        let nats_workers =
          list.map(nats_manager.worker_pids(nats_mgr), fn(item) { item.1 })
        let mqtt_workers =
          list.map(mqtt_manager.worker_pids(mqtt_mgr), fn(item) { item.1 })
        assert wait_until(
          fn() {
            nats_server_active_connections(nats_port) == 1
            && list.any(nats_server_subscribes(nats_port), fn(line) {
              string.contains(line, "events.>")
            })
            && mqtt_server_active_connections(mqtt_port) == 1
            && list.any(mqtt_server_subscribes(mqtt_port), fn(entry) {
              let #(_pid, topic, _qos) = entry
              topic == "sensors/#"
            })
          },
          5000,
        )
        nats_server_publish(nats_port, "events.ok", "{}")
        mqtt_server_publish_qos(mqtt_port, "sensors/ok", "{}", 1, False)
        assert wait_until(fn() { event_count(store) == 2 }, 5000)
        assert wait_until(
          fn() { list.length(mqtt_server_pubacks(mqtt_port)) == 1 },
          3000,
        )
        nats_manager.stop(nats_mgr)
        mqtt_manager.stop(mqtt_mgr)
        assert wait_until(
          fn() {
            !process.is_alive(nats_started.pid)
            && !process.is_alive(mqtt_started.pid)
            && list.all(nats_workers, fn(pid) { !process.is_alive(pid) })
            && list.all(mqtt_workers, fn(pid) { !process.is_alive(pid) })
          },
          4000,
        )
        Nil
      })
    })
  let events_result = storage.call_list_events(store, None, None, 10)
  let nats_ok = tls_handshake_ok(nats_tls)
  let nats_failed = tls_handshake_failed(nats_tls)
  let mqtt_ok = tls_handshake_ok(mqtt_tls)
  let mqtt_failed = tls_handshake_failed(mqtt_tls)
  let nats_connects = nats_server_connects(nats_port)
  let mqtt_connects = mqtt_server_connects(mqtt_port)
  let mqtt_pubacks = mqtt_server_pubacks(mqtt_port)
  let nats_connected_count =
    list.length(string.split(logs, "\"msg\":\"nats_connected\""))
  let mqtt_connected_count =
    list.length(string.split(logs, "\"msg\":\"mqtt_connected\""))
  tls_stop(nats_tls)
  tls_stop(mqtt_tls)
  nats_server_stop(nats_port)
  mqtt_server_stop(mqtt_port)
  kill_subject(store.subject)
  kill_subject(m.subject)
  restore_globals(saved)

  let assert Ok(events) = events_result
  assert list.length(events) == 2
  assert list.any(events, fn(item) { item.source == "mqtt-bus" })
  assert list.any(events, fn(item) { item.source == "nats-bus" })
  assert list.any(events, fn(item) {
    item.source == "nats-bus"
    && dict.get(item.metadata, "nats.subject") == Ok("events.ok")
  })
  assert list.any(events, fn(item) {
    item.source == "mqtt-bus"
    && dict.get(item.metadata, "mqtt.topic") == Ok("sensors/ok")
  })
  assert mqtt_pubacks == [1]
  assert nats_ok >= 1
  assert mqtt_ok >= 1
  assert nats_failed == 0
  assert mqtt_failed == 0
  assert list.any(nats_connects, fn(json) {
    string.contains(json, "\"auth_token\":\"" <> nats_secret <> "\"")
  })
  let assert [connect] = mqtt_connects
  let #(_client_id, username, password, _keepalive, _clean) = connect
  assert username == "alice"
  assert password == mqtt_secret
  assert nats_connected_count >= 2
  assert mqtt_connected_count >= 2
  assert !string.contains(logs, nats_secret)
  assert !string.contains(logs, mqtt_secret)
}

pub fn tls_publish_timeout_is_bounded_when_broker_stops_reading_test() {
  let payload = repeat_binary("0123456789", 800_000)
  let nats_target = nats_server_start_no_read()
  let nats_tls = tls_start(nats_target)
  let mqtt_target = mqtt_server_start_no_read()
  let mqtt_tls = tls_start(mqtt_target)
  let nats_subject = process.new_subject()
  let started_nats = now_ms()
  with_trusted_ca(fn() {
    process.send(
      nats_subject,
      nats_publish_raw(
        "tls://localhost:" <> int.to_string(nats_tls),
        "",
        "",
        "",
        "out.events",
        payload,
        300,
      ),
    )
    Nil
  })
  let nats_elapsed = now_ms() - started_nats
  let assert Ok(nats_result) = process.receive(nats_subject, 2000)
  let mqtt_subject = process.new_subject()
  let started_mqtt = now_ms()
  with_trusted_ca(fn() {
    process.send(
      mqtt_subject,
      mqtt_publish_raw(
        "mqtts://localhost:" <> int.to_string(mqtt_tls),
        "",
        "",
        "tls-timeout-client",
        "out/events",
        payload,
        1,
        False,
        60,
        300,
      ),
    )
    Nil
  })
  let mqtt_elapsed = now_ms() - started_mqtt
  let assert Ok(mqtt_result) = process.receive(mqtt_subject, 2000)
  tls_stop(nats_tls)
  tls_stop(mqtt_tls)
  nats_server_stop(nats_target)
  mqtt_server_stop(mqtt_target)
  assert nats_result == Error(publish_error.Timeout)
  assert mqtt_result == Error(publish_error.Timeout)
  assert nats_elapsed < 2500
  assert mqtt_elapsed < 2500
}

fn event_count(store: storage.Store) -> Int {
  case storage.call_list_events(store, None, None, 100) {
    Ok(events) -> list.length(events)
    Error(_) -> -1
  }
}

fn persistent_tls_config(
  nats_broker: String,
  mqtt_broker: String,
  timeout_ms: Int,
) -> config.Config {
  let toml =
    "[storage]\npath = \":memory:\"\n\n"
    <> "[[destinations]]\n"
    <> "name = \"nats-tls\"\n"
    <> "type = \"nats\"\n"
    <> "broker = \""
    <> nats_broker
    <> "\"\n"
    <> "subject = \"tls.events\"\n"
    <> "token = \""
    <> nats_secret
    <> "\"\n"
    <> "timeout_ms = "
    <> int.to_string(timeout_ms)
    <> "\n\n"
    <> "[[destinations]]\n"
    <> "name = \"mqtt-tls\"\n"
    <> "type = \"mqtt\"\n"
    <> "broker = \""
    <> mqtt_broker
    <> "\"\n"
    <> "topic = \"tls/events\"\n"
    <> "qos = 1\n"
    <> "username = \"alice\"\n"
    <> "password = \""
    <> mqtt_secret
    <> "\"\n"
    <> "timeout_ms = "
    <> int.to_string(timeout_ms)
    <> "\n\n"
    <> "[delivery]\n"
    <> "timeout_ms = "
    <> int.to_string(timeout_ms)
    <> "\n"
  let assert Ok(cfg) = config.parse_with(toml, no_env)
  cfg
}

pub fn persistent_destinations_reuse_trusted_tls_connection_test() {
  let saved = save_globals()
  let nats_target = nats_server_start()
  let mqtt_target = mqtt_server_start()
  let nats_tls = tls_start(nats_target)
  let mqtt_tls = tls_start(mqtt_target)
  let nats_broker = "tls://localhost:" <> int.to_string(nats_tls)
  let mqtt_broker = "mqtts://localhost:" <> int.to_string(mqtt_tls)
  let cfg = persistent_tls_config(nats_broker, mqtt_broker, 2000)
  config_store.publish(cfg)
  let manager_subject = process.new_subject()
  let result_subject = process.new_subject()
  let nats_out =
    delivery.NatsOutgoing(
      broker: nats_broker,
      subject: "tls.events",
      auth: config.NatsTokenAuth(nats_secret),
      body: "nats-one",
      timeout_ms: 2000,
    )
  let mqtt_out =
    delivery.MqttOutgoing(
      broker: mqtt_broker,
      topic: "tls/events",
      qos: 1,
      retain: False,
      client_id: None,
      keepalive: 60,
      auth: config.MqttUserPassAuth("alice", mqtt_secret),
      body: "mqtt-one",
      timeout_ms: 2000,
    )
  let logs =
    capture_output(fn() {
      with_trusted_ca(fn() {
        let assert Ok(started) = destination_manager.start_supervised(cfg)
        process.send(manager_subject, started.data)
        let results = #(
          destination_connections.send(nats_out),
          destination_connections.send(nats_out),
          destination_connections.send(mqtt_out),
          destination_connections.send(mqtt_out),
        )
        process.send(result_subject, results)
        Nil
      })
    })
  let assert Ok(manager) = process.receive(manager_subject, 2000)
  let assert Ok(#(n1, n2, m1, m2)) = process.receive(result_subject, 4000)
  let nats_handshakes = tls_handshake_ok(nats_tls)
  let mqtt_handshakes = tls_handshake_ok(mqtt_tls)
  let nats_tls_conns = tls_connections(nats_tls)
  let mqtt_tls_conns = tls_connections(mqtt_tls)
  let nats_published = nats_server_published(nats_target)
  let mqtt_published = mqtt_server_published(mqtt_target)
  let nats_conns = nats_server_connections(nats_target)
  let mqtt_conns = mqtt_server_connections(mqtt_target)
  let keys = dict.keys(destination_connections.current_session_map())
  destination_manager.stop(manager)
  let _ =
    wait_until(
      fn() { dict.size(destination_connections.current_session_map()) == 0 },
      2000,
    )
  destination_connections.clear_session_map()
  destination_connections.clear_manager_pid()
  tls_stop(nats_tls)
  tls_stop(mqtt_tls)
  nats_server_stop(nats_target)
  mqtt_server_stop(mqtt_target)
  restore_globals(saved)

  assert n1 == delivery.Published
  assert n2 == delivery.Published
  assert m1 == delivery.Published
  assert m2 == delivery.Published
  assert nats_handshakes >= 1
  assert mqtt_handshakes >= 1
  assert nats_tls_conns == 1
  assert mqtt_tls_conns == 1
  assert nats_conns == 1
  assert mqtt_conns == 1
  assert nats_published
    == [
      #("tls.events", "nats-one"),
      #("tls.events", "nats-one"),
    ]
  assert mqtt_published
    == [
      #("tls/events", "mqtt-one", 1, False, 1),
      #("tls/events", "mqtt-one", 1, False, 2),
    ]
  assert list.length(keys) == 2
  assert list.all(keys, fn(key) {
    string.length(key) == 64
    && !string.contains(key, nats_secret)
    && !string.contains(key, mqtt_secret)
  })
  assert !string.contains(logs, nats_secret)
  assert !string.contains(logs, mqtt_secret)
}

pub fn persistent_destinations_reject_untrusted_tls_without_publishing_test() {
  let saved = save_globals()
  let nats_target = nats_server_start()
  let mqtt_target = mqtt_server_start()
  let nats_tls = tls_start(nats_target)
  let mqtt_tls = tls_start(mqtt_target)
  let nats_broker = "tls://127.0.0.1:" <> int.to_string(nats_tls)
  let mqtt_broker = "mqtts://127.0.0.1:" <> int.to_string(mqtt_tls)
  let cfg = persistent_tls_config(nats_broker, mqtt_broker, 300)
  config_store.publish(cfg)
  let assert Ok(started) = destination_manager.start_supervised(cfg)
  let manager = started.data
  let nats_key =
    destination_connections.nats_connection_key(
      nats_broker,
      config.NatsTokenAuth(nats_secret),
    )
  let mqtt_key =
    destination_connections.mqtt_connection_key(
      mqtt_broker,
      config.MqttUserPassAuth("alice", mqtt_secret),
      None,
      60,
    )
  assert wait_until(
    fn() {
      case
        dict.get(destination_connections.current_session_map(), nats_key),
        dict.get(destination_connections.current_session_map(), mqtt_key)
      {
        Ok(npid), Ok(mpid) -> process.is_alive(npid) && process.is_alive(mpid)
        _, _ -> False
      }
    },
    2000,
  )
  let nats_out =
    delivery.NatsOutgoing(
      broker: nats_broker,
      subject: "tls.events",
      auth: config.NatsTokenAuth(nats_secret),
      body: "nats-one",
      timeout_ms: 300,
    )
  let mqtt_out =
    delivery.MqttOutgoing(
      broker: mqtt_broker,
      topic: "tls/events",
      qos: 1,
      retain: False,
      client_id: None,
      keepalive: 60,
      auth: config.MqttUserPassAuth("alice", mqtt_secret),
      body: "mqtt-one",
      timeout_ms: 300,
    )
  let result_subject = process.new_subject()
  let logs =
    capture_output(fn() {
      process.send(result_subject, #(
        destination_connections.send(nats_out),
        destination_connections.send(mqtt_out),
      ))
      Nil
    })
  let assert Ok(#(nats_result, mqtt_result)) =
    process.receive(result_subject, 2000)
  assert wait_until(
    fn() {
      tls_handshake_failed(nats_tls) >= 1 && tls_handshake_failed(mqtt_tls) >= 1
    },
    3000,
  )
  let nats_failed = tls_handshake_failed(nats_tls)
  let mqtt_failed = tls_handshake_failed(mqtt_tls)
  let nats_conns = nats_server_connections(nats_target)
  let mqtt_conns = mqtt_server_connections(mqtt_target)
  let nats_published = nats_server_published(nats_target)
  let mqtt_published = mqtt_server_published(mqtt_target)
  destination_manager.stop(manager)
  let _ =
    wait_until(
      fn() { dict.size(destination_connections.current_session_map()) == 0 },
      2000,
    )
  destination_connections.clear_session_map()
  destination_connections.clear_manager_pid()
  tls_stop(nats_tls)
  tls_stop(mqtt_tls)
  nats_server_stop(nats_target)
  mqtt_server_stop(mqtt_target)
  restore_globals(saved)

  assert nats_failed >= 1
  assert mqtt_failed >= 1
  assert nats_conns == 0
  assert mqtt_conns == 0
  assert nats_published == []
  assert mqtt_published == []
  case nats_result {
    delivery.ConnectFailed(reason) -> {
      assert !string.contains(reason, "permanent:")
      assert !string.contains(reason, nats_secret)
    }
    _ -> panic as "expected NATS untrusted TLS ConnectFailed"
  }
  case mqtt_result {
    delivery.ConnectFailed(reason) -> {
      assert !string.contains(reason, "permanent:")
      assert !string.contains(reason, mqtt_secret)
    }
    _ -> panic as "expected MQTT untrusted TLS ConnectFailed"
  }
  assert string.contains(logs, "nats_publish_failed")
  assert string.contains(logs, "mqtt_publish_failed")
  assert !string.contains(logs, nats_secret)
  assert !string.contains(logs, mqtt_secret)
}
