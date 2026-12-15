import gleam/dict
import gleam/erlang/process
import gleam/int
import gleam/list
import gleam/option.{None, Some}
import gleam/otp/actor
import gleam/string
import vectum/accept
import vectum/clock
import vectum/config
import vectum/config_store
import vectum/delivery
import vectum/dispatcher
import vectum/event
import vectum/ingest
import vectum/metrics
import vectum/registry
import vectum/retry.{type Policy, Policy}
import vectum/shutdown
import vectum/storage

@external(erlang, "log_capture_ffi", "capture")
fn capture_output(body: fn() -> Nil) -> String

@external(erlang, "mqtt_ffi", "start")
fn server_start() -> Int

@external(erlang, "mqtt_ffi", "start_auth_error")
fn server_start_auth_error() -> Int

@external(erlang, "mqtt_ffi", "start_no_puback")
fn server_start_no_puback() -> Int

@external(erlang, "mqtt_ffi", "stop")
fn server_stop(port: Int) -> Nil

@external(erlang, "mqtt_ffi", "published")
fn server_published(port: Int) -> List(#(String, String, Int, Bool, Int))

@external(erlang, "mqtt_ffi", "connects")
fn server_connects(port: Int) -> List(#(String, String, String, Int, Bool))

fn broker(port: Int) -> String {
  "mqtt://127.0.0.1:" <> int.to_string(port)
}

fn ev() -> event.Event {
  event.Event(
    id: "evt-mqtt-dest",
    source: "internal",
    event_type: "ping",
    timestamp: "t",
    data: event.Object(dict.from_list([#("n", event.Int(1))])),
    metadata: dict.new(),
  )
}

fn policy() -> Policy {
  Policy(8, 1000, 60_000, 10_000, False)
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

fn base_config(
  broker_url: String,
  topic: String,
  extra_dest: String,
  max_attempts: Int,
  timeout_ms: Int,
  transform: String,
) -> String {
  "[storage]\n"
  <> "path = \":memory:\"\n\n"
  <> "[[sources]]\n"
  <> "name = \"internal\"\n"
  <> "type_from_json = \"type\"\n\n"
  <> "[[destinations]]\n"
  <> "name = \"out\"\n"
  <> "type = \"mqtt\"\n"
  <> "broker = \""
  <> broker_url
  <> "\"\n"
  <> "topic = \""
  <> topic
  <> "\"\n"
  <> extra_dest
  <> "timeout_ms = "
  <> int.to_string(timeout_ms)
  <> "\n\n"
  <> "[[routes]]\n"
  <> "name = \"all\"\n"
  <> "source = \"internal\"\n"
  <> "event = \"*\"\n"
  <> "destinations = [\"out\"]\n"
  <> transform
  <> "\n"
  <> "[delivery]\n"
  <> "max_attempts = "
  <> int.to_string(max_attempts)
  <> "\n"
  <> "initial_backoff_ms = 1\n"
  <> "max_backoff_ms = 1\n"
  <> "jitter = false\n"
  <> "timeout_ms = "
  <> int.to_string(timeout_ms)
  <> "\n"
}

fn parse_config(toml: String) -> config.Config {
  let assert Ok(parsed) = config.parse_with(toml, fn(_) { Error(Nil) })
  parsed
}

fn persist_and_claim(
  cfg: config.Config,
  store: storage.Store,
  m: metrics.Metrics,
  event_id: String,
  body: String,
) -> List(storage.Delivery) {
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
  let assert Ok(claimed) = storage.call_claim_due(store, clock.now_ms(), 10)
  claimed
}

pub fn build_outgoing_mqtt_uses_envelope_and_timeout_test() {
  let toml =
    "
[[destinations]]
name = \"out\"
type = \"mqtt\"
broker = \"mqtt://127.0.0.1:1883\"
topic = \"out/events\"
qos = 1
retain = true
client_id = \"vectum-dest\"
keepalive = 30
timeout_ms = 1234
username = \"alice\"
password = \"pass\"
"
  let cfg = parse_config(toml)
  let assert Ok(dest) = config.find_destination(cfg, "out")
  let outgoing = delivery.build_outgoing(dest, ev(), 9999)
  let assert delivery.MqttOutgoing(
    broker: "mqtt://127.0.0.1:1883",
    topic: "out/events",
    qos: 1,
    retain: True,
    client_id: Some("vectum-dest"),
    keepalive: 30,
    auth: config.MqttUserPassAuth("alice", "pass"),
    body: body,
    timeout_ms: 1234,
  ) = outgoing
  assert string.contains(body, "\"id\":\"evt-mqtt-dest\"")
  assert string.contains(body, "\"source\":\"internal\"")
  assert string.contains(body, "\"type\":\"ping\"")
}

pub fn decide_handles_mqtt_published_and_permanent_failure_test() {
  let p = policy()
  let assert delivery.Succeeded(1) =
    delivery.decide(p, 0, delivery.Published, 0, 0.0)
  let assert delivery.DeadLettered(1, "mqtt publish failed: permanent: auth") =
    delivery.decide(
      p,
      0,
      delivery.PermanentFailure("mqtt publish failed: permanent: auth"),
      0,
      0.0,
    )
}

pub fn dispatcher_publishes_transformed_envelope_with_qos_retain_test() {
  let port = server_start()
  let cfg =
    parse_config(base_config(
      broker(port),
      "out/events",
      "qos = 1\nretain = true\nclient_id = \"dest-client\"\nusername = \"bob\"\npassword = \"dest-pass\"\n",
      3,
      2000,
      "[routes.transform]\nset.\"channel\" = \"mqtt\"\n",
    ))
  let assert Ok(store) = storage.start(":memory:")
  let assert Ok(m) = metrics.start()
  let assert [claimed] =
    persist_and_claim(
      cfg,
      store,
      m,
      "evt-mqtt-pub",
      "{\"type\":\"ping\",\"n\":1}",
    )
  assert claimed.destination == "out"
  assert claimed.payload != None

  dispatcher.process_one(cfg, store, m, delivery.send, claimed)
  let published_ok =
    wait_until(fn() { list.length(server_published(port)) == 1 }, 3000)
  let published = server_published(port)
  assert published_ok
  let assert [entry] = published
  let #(topic, payload, qos, retain, packet_id) = entry
  assert topic == "out/events"
  assert qos == 1
  assert retain
  assert packet_id == 1
  let assert [#(client_id, username, password, keepalive, clean)] =
    server_connects(port)
  server_stop(port)
  assert client_id == "dest-client"
  assert username == "bob"
  assert password == "dest-pass"
  assert keepalive == 60
  assert clean

  let assert Ok(envelope) = event.parse_json(payload)
  assert event.get_path(envelope, "id") == Ok(event.String("evt-mqtt-pub"))
  assert event.get_path(envelope, "source") == Ok(event.String("internal"))
  assert event.get_path(envelope, "type") == Ok(event.String("ping"))
  assert event.get_path(envelope, "data.n") == Ok(event.Int(1))
  assert event.get_path(envelope, "data.channel") == Ok(event.String("mqtt"))

  let assert Ok(stored) = storage.call_get_event(store, "evt-mqtt-pub")
  assert event.get_path(stored.data, "channel") == Error(Nil)
  let assert Ok(actual) = storage.call_get_delivery(store, claimed.id)
  assert actual.status == storage.Succeeded
  let assert Ok(snap) = metrics.snapshot(m)
  assert snap.deliveries_success == 1
}

pub fn dispatcher_publishes_qos0_destination_test() {
  let port = server_start()
  let cfg =
    parse_config(base_config(broker(port), "out/events", "", 2, 2000, ""))
  let assert Ok(store) = storage.start(":memory:")
  let assert Ok(m) = metrics.start()
  let assert [claimed] =
    persist_and_claim(cfg, store, m, "evt-mqtt-qos0", "{\"type\":\"ping\"}")
  dispatcher.process_one(cfg, store, m, delivery.send, claimed)
  assert wait_until(fn() { list.length(server_published(port)) == 1 }, 3000)
  let assert [#(topic, _payload, qos, retain, packet_id)] =
    server_published(port)
  server_stop(port)
  assert topic == "out/events"
  assert qos == 0
  assert !retain
  assert packet_id == 0
  let assert Ok(row) = storage.call_get_delivery(store, claimed.id)
  assert row.status == storage.Succeeded
}

pub fn mqtt_retry_reuses_persisted_transformed_payload_test() {
  let cfg =
    parse_config(base_config(
      "mqtt://127.0.0.1:1883",
      "out/events",
      "qos = 1\n",
      3,
      1000,
      "[routes.transform]\nrename.\"old\" = \"new\"\nset.\"channel\" = \"mqtt\"\n",
    ))
  let assert Ok(store) = storage.start(":memory:")
  let assert Ok(m) = metrics.start()
  let assert [claimed] =
    persist_and_claim(
      cfg,
      store,
      m,
      "evt-mqtt-retry",
      "{\"type\":\"ping\",\"old\":\"v\"}",
    )

  let subject = process.new_subject()
  dispatcher.process_one(
    cfg,
    store,
    m,
    fn(outgoing) {
      process.send(subject, outgoing)
      delivery.TimedOut
    },
    claimed,
  )
  let assert Ok(first) = process.receive(subject, 1000)
  let assert delivery.MqttOutgoing(body: first_body, ..) = first
  assert string.contains(
      first_body,
      "\"data\":{\"new\":\"v\",\"channel\":\"mqtt\"}",
    )
    || string.contains(first_body, "\"channel\":\"mqtt\"")

  let assert Ok(retry_row) = storage.call_get_delivery(store, claimed.id)
  assert retry_row.status == storage.RetryScheduled
  assert retry_row.last_error == Some("timeout")

  let assert Ok([again]) =
    storage.call_claim_due(store, clock.now_ms() + 10, 10)
  dispatcher.process_one(
    cfg,
    store,
    m,
    fn(outgoing) {
      process.send(subject, outgoing)
      delivery.Published
    },
    again,
  )
  let assert Ok(second) = process.receive(subject, 1000)
  let assert delivery.MqttOutgoing(body: second_body, ..) = second
  assert second_body == first_body
  let assert Ok(envelope) = event.parse_json(second_body)
  assert event.get_path(envelope, "data.new") == Ok(event.String("v"))
  assert event.get_path(envelope, "data.channel") == Ok(event.String("mqtt"))

  let assert Ok(done) = storage.call_get_delivery(store, claimed.id)
  assert done.status == storage.Succeeded
}

pub fn mqtt_connect_failure_retries_then_dead_letters_test() {
  let port = server_start()
  server_stop(port)
  let cfg =
    parse_config(base_config(broker(port), "out/events", "", 2, 500, ""))
  let assert Ok(store) = storage.start(":memory:")
  let assert Ok(m) = metrics.start()
  let assert [claimed] =
    persist_and_claim(cfg, store, m, "evt-mqtt-down", "{\"type\":\"ping\"}")

  dispatcher.process_one(cfg, store, m, delivery.send, claimed)
  let assert Ok(row1) = storage.call_get_delivery(store, claimed.id)
  assert row1.status == storage.RetryScheduled
  assert row1.attempts == 1
  let assert Some(err1) = row1.last_error
  assert string.contains(err1, "mqtt publish failed")
  assert string.contains(err1, "connect:")

  let assert Ok([again]) =
    storage.call_claim_due(store, clock.now_ms() + 1000, 10)
  dispatcher.process_one(cfg, store, m, delivery.send, again)
  let assert Ok([dead]) = storage.call_list_dead(store)
  assert dead.id == claimed.id
  assert dead.attempts == 2
  let assert Some(err2) = dead.last_error
  assert string.contains(err2, "mqtt publish failed")

  let assert Ok(snap) = metrics.snapshot(m)
  assert snap.deliveries_retry == 1
  assert snap.deliveries_dead == 1
}

pub fn mqtt_timeout_without_puback_is_retryable_test() {
  let port = server_start_no_puback()
  let cfg =
    parse_config(base_config(
      broker(port),
      "out/events",
      "qos = 1\n",
      2,
      200,
      "",
    ))
  let assert Ok(store) = storage.start(":memory:")
  let assert Ok(m) = metrics.start()
  let assert [claimed] =
    persist_and_claim(cfg, store, m, "evt-mqtt-timeout", "{\"type\":\"ping\"}")
  dispatcher.process_one(cfg, store, m, delivery.send, claimed)
  let published = server_published(port)
  server_stop(port)
  // PUBLISH は届いたが PUBACK が返らないため timeout。
  assert list.length(published) == 1
  let assert Ok(row) = storage.call_get_delivery(store, claimed.id)
  assert row.status == storage.RetryScheduled
  assert row.last_error == Some("timeout")
}

pub fn mqtt_auth_error_dead_letters_immediately_without_secret_test() {
  let port = server_start_auth_error()
  let cfg =
    parse_config(base_config(
      broker(port),
      "out/events",
      "qos = 1\nusername = \"alice\"\npassword = \"dest-secret-pass\"\n",
      5,
      1000,
      "",
    ))
  let assert Ok(store) = storage.start(":memory:")
  let assert Ok(m) = metrics.start()
  let assert [claimed] =
    persist_and_claim(cfg, store, m, "evt-mqtt-auth", "{\"type\":\"ping\"}")
  dispatcher.process_one(cfg, store, m, delivery.send, claimed)
  server_stop(port)
  let assert Ok([dead]) = storage.call_list_dead(store)
  assert dead.id == claimed.id
  assert dead.attempts == 1
  let assert Some(error) = dead.last_error
  assert string.contains(error, "mqtt publish failed: permanent:")
  assert string.contains(error, "not authorized")
  assert !string.contains(error, "dest-secret-pass")
  let assert Ok(snap) = metrics.snapshot(m)
  assert snap.deliveries_dead == 1
  assert snap.deliveries_retry == 0
}

pub fn http_and_nats_and_mqtt_destinations_fan_out_test() {
  let toml =
    "
[[sources]]
name = \"internal\"
type_from_json = \"type\"

[[destinations]]
name = \"http-out\"
type = \"http\"
url = \"http://127.0.0.1:9/out\"

[[destinations]]
name = \"nats-out\"
type = \"nats\"
broker = \"nats://127.0.0.1:4222\"
subject = \"fanout.events\"

[[destinations]]
name = \"mqtt-out\"
type = \"mqtt\"
broker = \"mqtt://127.0.0.1:1883\"
topic = \"fanout/events\"
qos = 1
retain = true

[[routes]]
name = \"all\"
source = \"internal\"
event = \"*\"
destinations = [\"http-out\", \"nats-out\", \"mqtt-out\"]

[routes.transform]
set.\"via\" = \"vectum\"
"
  let cfg = parse_config(toml)
  let assert Ok(store) = storage.start(":memory:")
  let assert Ok(m) = metrics.start()
  let claimed =
    persist_and_claim(cfg, store, m, "evt-fanout", "{\"type\":\"ping\"}")
  assert list.length(claimed) == 3

  let assert [http_item, nats_item, mqtt_item] = claimed
  let http_subject = process.new_subject()
  let nats_subject = process.new_subject()
  let mqtt_subject = process.new_subject()

  dispatcher.process_one(
    cfg,
    store,
    m,
    fn(outgoing) {
      process.send(http_subject, outgoing)
      delivery.Status(200, None)
    },
    http_item,
  )
  dispatcher.process_one(
    cfg,
    store,
    m,
    fn(outgoing) {
      process.send(nats_subject, outgoing)
      delivery.Published
    },
    nats_item,
  )
  dispatcher.process_one(
    cfg,
    store,
    m,
    fn(outgoing) {
      process.send(mqtt_subject, outgoing)
      delivery.Published
    },
    mqtt_item,
  )
  let assert Ok(http_out) = process.receive(http_subject, 1000)
  let assert Ok(nats_out) = process.receive(nats_subject, 1000)
  let assert Ok(mqtt_out) = process.receive(mqtt_subject, 1000)
  let assert delivery.HttpOutgoing(body: http_body, ..) = http_out
  let assert delivery.NatsOutgoing(body: nats_body, ..) = nats_out
  let assert delivery.MqttOutgoing(
    topic: mqtt_topic,
    qos: 1,
    retain: True,
    body: mqtt_body,
    ..,
  ) = mqtt_out
  assert mqtt_topic == "fanout/events"
  assert http_body == nats_body
  assert http_body == mqtt_body
  assert string.contains(http_body, "\"via\":\"vectum\"")

  let assert Ok(snap) = metrics.snapshot(m)
  assert snap.deliveries_success == 3
  let assert Ok(0) = storage.call_pending_count(store)
}

pub fn mqtt_publish_failed_logs_without_secret_test() {
  let port = server_start_auth_error()
  let secret = "mqtt-dest-secret-password"
  let cfg =
    parse_config(base_config(
      broker(port),
      "out/events",
      "username = \"alice\"\npassword = \"" <> secret <> "\"\n",
      2,
      500,
      "",
    ))
  let assert Ok(store) = storage.start(":memory:")
  let assert Ok(m) = metrics.start()
  let assert [claimed] =
    persist_and_claim(cfg, store, m, "evt-mqtt-log", "{\"type\":\"ping\"}")
  let logs =
    capture_output(fn() {
      dispatcher.process_one(cfg, store, m, delivery.send, claimed)
      Nil
    })
  server_stop(port)
  assert string.contains(logs, "mqtt_publish_failed")
  assert !string.contains(logs, secret)
  let assert Ok(row) = storage.call_get_delivery(store, claimed.id)
  let assert Some(error) = row.last_error
  assert !string.contains(error, secret)
}

pub fn stale_after_ms_uses_mqtt_destination_timeout_test() {
  let cfg =
    parse_config(base_config(
      "mqtt://127.0.0.1:1883",
      "out/events",
      "",
      2,
      60_000,
      "",
    ))
  assert dispatcher.stale_after_ms(cfg) == 120_000
}

pub fn dispatcher_applies_reloaded_mqtt_destination_test() {
  let saved_live = config_store.current()
  let saved_store = registry.get_store()
  let saved_metrics = registry.get_metrics()
  let saved_shutdown = shutdown.is_shutting_down()
  shutdown.set_shutting_down(False)
  let port = server_start()
  let old_cfg =
    parse_config(base_config("mqtt://127.0.0.1:9", "old/events", "", 2, 500, ""))
  config_store.publish(old_cfg)
  let assert Ok(store) = storage.start(":memory:")
  let assert Ok(m) = metrics.start()
  registry.put_store(store)
  registry.put_metrics(m)
  let assert Ok(accepted) =
    accept.normalize(
      old_cfg,
      "internal",
      "application/json",
      [],
      "{\"type\":\"ping\"}",
      "2026-01-01T00:00:00.000Z",
      "evt-mqtt-reload",
    )
  let assert Ok(_) = ingest.persist(store, m, accepted)
  let assert Ok([pending_row]) =
    storage.call_list_event_deliveries(store, "evt-mqtt-reload")
  let claimed = pending_row

  let new_cfg =
    parse_config(base_config(broker(port), "new/events", "", 2, 1000, ""))
  config_store.publish(new_cfg)
  let assert Ok(actor.Started(pid: dispatcher_pid, ..)) =
    dispatcher.start_supervised(old_cfg, delivery.send)
  let published_ok =
    wait_until(fn() { list.length(server_published(port)) == 1 }, 4000)
  let published = server_published(port)
  server_stop(port)
  assert published_ok
  let assert [#(topic, payload, _qos, _retain, _packet_id)] = published
  assert topic == "new/events"
  assert string.contains(payload, "\"id\":\"evt-mqtt-reload\"")
  assert wait_until(
    fn() {
      case storage.call_get_delivery(store, claimed.id) {
        Ok(row) -> row.status == storage.Succeeded
        Error(_) -> False
      }
    },
    3000,
  )

  process.unlink(dispatcher_pid)
  process.kill(dispatcher_pid)
  case saved_store {
    Ok(value) -> registry.put_store(value)
    Error(_) -> Nil
  }
  case saved_metrics {
    Ok(value) -> registry.put_metrics(value)
    Error(_) -> Nil
  }
  case saved_live {
    Ok(value) -> config_store.publish(value)
    Error(_) -> config_store.clear()
  }
  shutdown.set_shutting_down(saved_shutdown)
  kill_subject(store.subject)
  kill_subject(m.subject)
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

pub fn mqtt_destination_builds_outgoing_through_dispatcher_payload_test() {
  let toml =
    "
[[destinations]]
name = \"out\"
type = \"mqtt\"
broker = \"mqtt://127.0.0.1:1883\"
topic = \"out/events\"
"
  let cfg = parse_config(toml)
  let assert Ok(dest) = config.find_destination(cfg, "out")
  let outgoing =
    delivery.build_outgoing_payload(
      dest,
      ev(),
      Some("{\"transformed\":true}"),
      5000,
    )
  let assert delivery.MqttOutgoing(
    body:,
    timeout_ms:,
    qos: 0,
    retain: False,
    ..,
  ) = outgoing
  assert body == "{\"transformed\":true}"
  assert timeout_ms == 5000
}
