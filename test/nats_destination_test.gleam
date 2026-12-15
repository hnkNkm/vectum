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

@external(erlang, "nats_ffi", "start")
fn server_start() -> Int

@external(erlang, "nats_ffi", "start_silent")
fn server_start_silent() -> Int

@external(erlang, "nats_ffi", "start_auth_error")
fn server_start_auth_error() -> Int

@external(erlang, "nats_ffi", "stop")
fn server_stop(port: Int) -> Nil

@external(erlang, "nats_ffi", "published")
fn server_published(port: Int) -> List(#(String, String))

fn broker(port: Int) -> String {
  "nats://127.0.0.1:" <> int.to_string(port)
}

fn ev() -> event.Event {
  event.Event(
    id: "evt-nats-dest",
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
  subject: String,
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
  <> "type = \"nats\"\n"
  <> "broker = \""
  <> broker_url
  <> "\"\n"
  <> "subject = \""
  <> subject
  <> "\"\n"
  <> "timeout_ms = "
  <> int.to_string(timeout_ms)
  <> "\n"
  <> extra_dest
  <> "\n"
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

pub fn build_outgoing_nats_uses_envelope_and_timeout_test() {
  let toml =
    "
[[destinations]]
name = \"out\"
type = \"nats\"
broker = \"nats://127.0.0.1:4222\"
subject = \"out.events\"
timeout_ms = 1234
token = \"tok\"
"
  let cfg = parse_config(toml)
  let assert Ok(dest) = config.find_destination(cfg, "out")
  let outgoing = delivery.build_outgoing(dest, ev(), 9999)
  let assert delivery.NatsOutgoing(
    broker: "nats://127.0.0.1:4222",
    subject: "out.events",
    auth: config.NatsTokenAuth("tok"),
    body: body,
    timeout_ms: 1234,
  ) = outgoing
  assert string.contains(body, "\"id\":\"evt-nats-dest\"")
  assert string.contains(body, "\"source\":\"internal\"")
  assert string.contains(body, "\"type\":\"ping\"")
}

pub fn decide_handles_published_and_permanent_failure_test() {
  let p = policy()
  let assert delivery.Succeeded(1) =
    delivery.decide(p, 0, delivery.Published, 0, 0.0)
  let assert delivery.DeadLettered(1, "nats publish failed: permanent: auth") =
    delivery.decide(
      p,
      0,
      delivery.PermanentFailure("nats publish failed: permanent: auth"),
      0,
      0.0,
    )
}

pub fn dispatcher_publishes_transformed_envelope_to_nats_test() {
  let port = server_start()
  let cfg =
    parse_config(base_config(
      broker(port),
      "out.events",
      "",
      3,
      2000,
      "[routes.transform]\nset.\"channel\" = \"nats\"\n",
    ))
  let assert Ok(store) = storage.start(":memory:")
  let assert Ok(m) = metrics.start()
  let assert [claimed] =
    persist_and_claim(
      cfg,
      store,
      m,
      "evt-nats-pub",
      "{\"type\":\"ping\",\"n\":1}",
    )
  assert claimed.destination == "out"
  assert claimed.payload != None

  dispatcher.process_one(cfg, store, m, delivery.send, claimed)
  let published_ok =
    wait_until(fn() { list.length(server_published(port)) == 1 }, 3000)
  let published = server_published(port)
  server_stop(port)
  assert published_ok
  let assert [#(subject, payload)] = published
  assert subject == "out.events"
  let assert Ok(envelope) = event.parse_json(payload)
  assert event.get_path(envelope, "id") == Ok(event.String("evt-nats-pub"))
  assert event.get_path(envelope, "source") == Ok(event.String("internal"))
  assert event.get_path(envelope, "type") == Ok(event.String("ping"))
  assert event.get_path(envelope, "data.n") == Ok(event.Int(1))
  assert event.get_path(envelope, "data.channel") == Ok(event.String("nats"))

  // 元 Event は変換前のまま保持される。
  let assert Ok(stored) = storage.call_get_event(store, "evt-nats-pub")
  assert event.get_path(stored.data, "channel") == Error(Nil)

  let assert Ok(actual) = storage.call_get_delivery(store, claimed.id)
  assert actual.status == storage.Succeeded
  let assert Ok(snap) = metrics.snapshot(m)
  assert snap.deliveries_success == 1
}

pub fn nats_retry_reuses_persisted_transformed_payload_test() {
  let cfg =
    parse_config(base_config(
      "nats://127.0.0.1:4222",
      "out.events",
      "",
      3,
      1000,
      "[routes.transform]\nrename.\"old\" = \"new\"\nset.\"channel\" = \"nats\"\n",
    ))
  let assert Ok(store) = storage.start(":memory:")
  let assert Ok(m) = metrics.start()
  let assert [claimed] =
    persist_and_claim(
      cfg,
      store,
      m,
      "evt-nats-retry",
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
  let assert delivery.NatsOutgoing(body: first_body, ..) = first
  assert string.contains(
      first_body,
      "\"data\":{\"new\":\"v\",\"channel\":\"nats\"}",
    )
    || string.contains(first_body, "\"channel\":\"nats\"")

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
  let assert delivery.NatsOutgoing(body: second_body, ..) = second
  assert second_body == first_body
  let assert Ok(envelope) = event.parse_json(second_body)
  assert event.get_path(envelope, "data.new") == Ok(event.String("v"))
  assert event.get_path(envelope, "data.channel") == Ok(event.String("nats"))

  let assert Ok(done) = storage.call_get_delivery(store, claimed.id)
  assert done.status == storage.Succeeded
}

pub fn nats_connect_failure_retries_then_dead_letters_test() {
  let port = server_start()
  server_stop(port)
  let cfg =
    parse_config(base_config(broker(port), "out.events", "", 2, 500, ""))
  let assert Ok(store) = storage.start(":memory:")
  let assert Ok(m) = metrics.start()
  let assert [claimed] =
    persist_and_claim(cfg, store, m, "evt-nats-down", "{\"type\":\"ping\"}")

  dispatcher.process_one(cfg, store, m, delivery.send, claimed)
  let assert Ok(row1) = storage.call_get_delivery(store, claimed.id)
  assert row1.status == storage.RetryScheduled
  assert row1.attempts == 1
  let assert Some(err1) = row1.last_error
  assert string.contains(err1, "nats publish failed")
  assert string.contains(err1, "connect:")

  let assert Ok([again]) =
    storage.call_claim_due(store, clock.now_ms() + 1000, 10)
  dispatcher.process_one(cfg, store, m, delivery.send, again)
  let assert Ok([dead]) = storage.call_list_dead(store)
  assert dead.id == claimed.id
  assert dead.attempts == 2
  let assert Some(err2) = dead.last_error
  assert string.contains(err2, "nats publish failed")

  let assert Ok(snap) = metrics.snapshot(m)
  assert snap.deliveries_retry == 1
  assert snap.deliveries_dead == 1
}

pub fn nats_timeout_is_retryable_test() {
  let port = server_start_silent()
  let cfg =
    parse_config(base_config(broker(port), "out.events", "", 2, 120, ""))
  let assert Ok(store) = storage.start(":memory:")
  let assert Ok(m) = metrics.start()
  let assert [claimed] =
    persist_and_claim(cfg, store, m, "evt-nats-timeout", "{\"type\":\"ping\"}")
  dispatcher.process_one(cfg, store, m, delivery.send, claimed)
  server_stop(port)
  let assert Ok(row) = storage.call_get_delivery(store, claimed.id)
  assert row.status == storage.RetryScheduled
  assert row.last_error == Some("timeout")
}

pub fn nats_auth_error_dead_letters_immediately_test() {
  let port = server_start_auth_error()
  let cfg =
    parse_config(base_config(
      broker(port),
      "out.events",
      "token = \"bad-token\"\n",
      5,
      1000,
      "",
    ))
  let assert Ok(store) = storage.start(":memory:")
  let assert Ok(m) = metrics.start()
  let assert [claimed] =
    persist_and_claim(cfg, store, m, "evt-nats-auth", "{\"type\":\"ping\"}")
  dispatcher.process_one(cfg, store, m, delivery.send, claimed)
  server_stop(port)
  let assert Ok([dead]) = storage.call_list_dead(store)
  assert dead.id == claimed.id
  assert dead.attempts == 1
  let assert Some(error) = dead.last_error
  assert string.contains(error, "nats publish failed: permanent:")
  assert string.contains(error, "Authorization Violation")
  let assert Ok(snap) = metrics.snapshot(m)
  assert snap.deliveries_dead == 1
  assert snap.deliveries_retry == 0
}

pub fn http_and_nats_destinations_fan_out_test() {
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

[[routes]]
name = \"all\"
source = \"internal\"
event = \"*\"
destinations = [\"http-out\", \"nats-out\"]

[routes.transform]
set.\"via\" = \"vectum\"
"
  let cfg = parse_config(toml)
  let assert Ok(store) = storage.start(":memory:")
  let assert Ok(m) = metrics.start()
  let assert [http_item, nats_item] =
    persist_and_claim(cfg, store, m, "evt-fanout", "{\"type\":\"ping\"}")
  let http_subject = process.new_subject()
  let nats_subject = process.new_subject()

  // HTTP destination via stub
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
  // NATS destination via stub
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
  let assert Ok(http_out) = process.receive(http_subject, 1000)
  let assert Ok(nats_out) = process.receive(nats_subject, 1000)
  let assert delivery.HttpOutgoing(headers: http_headers, body: http_body, ..) =
    http_out
  let assert delivery.NatsOutgoing(
    subject: nats_subject_name,
    body: nats_body,
    ..,
  ) = nats_out
  assert nats_subject_name == "fanout.events"
  assert http_body == nats_body
  assert string.contains(http_body, "\"via\":\"vectum\"")
  assert list.key_find(http_headers, "x-event-id") == Ok("evt-fanout")

  let assert Ok(snap) = metrics.snapshot(m)
  assert snap.deliveries_success == 2
  let assert Ok(0) = storage.call_pending_count(store)
}

pub fn nats_publish_failed_logs_without_secret_test() {
  let port = server_start()
  server_stop(port)
  let secret = "nats-dest-secret-token"
  let cfg =
    parse_config(base_config(
      broker(port),
      "out.events",
      "token = \"" <> secret <> "\"\n",
      2,
      300,
      "",
    ))
  let assert Ok(store) = storage.start(":memory:")
  let assert Ok(m) = metrics.start()
  let assert [claimed] =
    persist_and_claim(cfg, store, m, "evt-nats-log", "{\"type\":\"ping\"}")
  let logs =
    capture_output(fn() {
      dispatcher.process_one(cfg, store, m, delivery.send, claimed)
      Nil
    })
  assert string.contains(logs, "nats_publish_failed")
  assert !string.contains(logs, secret)
  let assert Ok(row) = storage.call_get_delivery(store, claimed.id)
  let assert Some(error) = row.last_error
  assert !string.contains(error, secret)
}

pub fn stale_after_ms_uses_nats_destination_timeout_test() {
  let cfg =
    parse_config(base_config(
      "nats://127.0.0.1:4222",
      "out.events",
      "",
      2,
      60_000,
      "",
    ))
  assert dispatcher.stale_after_ms(cfg) == 120_000
}

pub fn dispatcher_applies_reloaded_nats_destination_test() {
  let saved_live = config_store.current()
  let saved_store = registry.get_store()
  let saved_metrics = registry.get_metrics()
  let saved_shutdown = shutdown.is_shutting_down()
  shutdown.set_shutting_down(False)
  let port = server_start()
  let old_cfg =
    parse_config(base_config("nats://127.0.0.1:9", "old.events", "", 2, 500, ""))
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
      "evt-nats-reload",
    )
  let assert Ok(_) = ingest.persist(store, m, accepted)
  let assert Ok([pending_row]) =
    storage.call_list_event_deliveries(store, "evt-nats-reload")
  let claimed = pending_row

  let new_cfg =
    parse_config(base_config(broker(port), "new.events", "", 2, 1000, ""))
  config_store.publish(new_cfg)
  let assert Ok(actor.Started(pid: dispatcher_pid, ..)) =
    dispatcher.start_supervised(old_cfg, delivery.send)
  let published_ok =
    wait_until(fn() { list.length(server_published(port)) == 1 }, 4000)
  let published = server_published(port)
  server_stop(port)
  assert published_ok
  let assert [#(subject, payload)] = published
  assert subject == "new.events"
  assert string.contains(payload, "\"id\":\"evt-nats-reload\"")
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

pub fn nats_destination_builds_nats_outgoing_through_dispatcher_payload_test() {
  // build_outgoing_payload 経由でも NATS Outgoing の body に snapshot が使われる。
  let toml =
    "
[[destinations]]
name = \"out\"
type = \"nats\"
broker = \"nats://127.0.0.1:4222\"
subject = \"out.events\"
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
  let assert delivery.NatsOutgoing(body:, timeout_ms:, ..) = outgoing
  assert body == "{\"transformed\":true}"
  assert timeout_ms == 5000
}
