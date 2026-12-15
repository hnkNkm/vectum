import gleam/erlang/process
import gleam/list
import gleam/option.{None}
import gleam/string
import vectum/accept
import vectum/clock
import vectum/config
import vectum/delivery
import vectum/dispatcher
import vectum/event
import vectum/hmac
import vectum/id
import vectum/metrics
import vectum/storage

const toml = "
[storage]
path = \":memory:\"

[[sources]]
name = \"shop\"
type_from_json = \"type\"

[[destinations]]
name = \"erp\"
url = \"http://127.0.0.1:9/erp\"
hmac_secret = \"erp-secret\"

[[destinations]]
name = \"audit\"
url = \"http://127.0.0.1:9/audit\"

[[routes]]
name = \"order-erp\"
source = \"shop\"
event = \"order.created\"
destinations = [\"erp\"]

[routes.transform]
rename.\"orderNo\" = \"order_id\"
map.\"customer.email\" = \"contact.email\"
drop = [\"internal.debug\"]
set.\"channel\" = \"erp\"
type = \"order.synced\"

[[routes]]
name = \"order-audit\"
source = \"shop\"
event = \"order.created\"
destinations = [\"audit\"]

[delivery]
max_attempts = 3
initial_backoff_ms = 1
max_backoff_ms = 1
jitter = false
timeout_ms = 1000
"

const body = "{\"type\":\"order.created\",\"orderNo\":\"A-1\",\"customer\":{\"email\":\"ada@example.com\"},\"internal\":{\"debug\":true,\"keep\":1}}"

fn cfg() -> config.Config {
  let assert Ok(parsed) = config.parse_with(toml, fn(_) { Error(Nil) })
  parsed
}

fn accept_and_persist(
  config: config.Config,
  store: storage.Store,
  event_id: String,
) -> event.Event {
  let assert Ok(accept.Accepted(event: original, deliveries: planned)) =
    accept.normalize(
      config,
      "shop",
      "application/json",
      [],
      body,
      "2026-01-01T00:00:00.000Z",
      event_id,
    )
  let assert Ok(_) =
    storage.call_accept_with_payloads(
      store,
      original,
      list.map(planned, fn(item) { item.destination }),
      list.map(planned, fn(item) { item.payload }),
      clock.now_ms(),
      list.map(planned, fn(_) { id.delivery_id() }),
    )
  original
}

type Captured {
  Captured(url: String, headers: List(#(String, String)), body: String)
}

fn capture_one(
  config: config.Config,
  store: storage.Store,
  metrics: metrics.Metrics,
  item: storage.Delivery,
  response: delivery.SendResult,
) -> Captured {
  let subject = process.new_subject()
  dispatcher.process_one(
    config,
    store,
    metrics,
    fn(outgoing) {
      process.send(subject, outgoing)
      response
    },
    item,
  )
  let assert Ok(outgoing) = process.receive(subject, 1000)
  let assert delivery.HttpOutgoing(url:, headers:, body:, ..) = outgoing
  Captured(url:, headers:, body:)
}

pub fn transformed_payload_is_delivered_and_original_event_is_kept_test() {
  let config = cfg()
  let assert Ok(store) = storage.start(":memory:")
  let assert Ok(m) = metrics.start()
  let original = accept_and_persist(config, store, "evt-transform-1")

  let assert Ok(claimed) = storage.call_claim_due(store, clock.now_ms(), 10)
  assert list.length(claimed) == 2
  let captured =
    list.map(claimed, fn(item) {
      capture_one(config, store, m, item, delivery.Status(200, None))
    })
  let assert Ok(erp) =
    list.find(captured, fn(outgoing) { string.contains(outgoing.url, "/erp") })
  let assert Ok(audit) =
    list.find(captured, fn(outgoing) { string.contains(outgoing.url, "/audit") })

  // ERP には transform 済み Envelope を送る
  let assert Ok(erp_envelope) = event.parse_json(erp.body)
  assert event.get_path(erp_envelope, "type")
    == Ok(event.String("order.synced"))
  assert event.get_path(erp_envelope, "data.order_id")
    == Ok(event.String("A-1"))
  assert event.get_path(erp_envelope, "data.orderNo") == Error(Nil)
  assert event.get_path(erp_envelope, "data.customer.email")
    == Ok(event.String("ada@example.com"))
  assert event.get_path(erp_envelope, "data.contact.email")
    == Ok(event.String("ada@example.com"))
  assert event.get_path(erp_envelope, "data.internal.debug") == Error(Nil)
  assert event.get_path(erp_envelope, "data.internal.keep") == Ok(event.Int(1))
  assert event.get_path(erp_envelope, "data.channel") == Ok(event.String("erp"))
  assert event.get_path(erp_envelope, "id")
    == Ok(event.String("evt-transform-1"))
  // Headers は元 Event ID、HMAC は変換後 body に対して計算される
  assert list.key_find(erp.headers, "x-event-id") == Ok("evt-transform-1")
  assert list.key_find(erp.headers, "idempotency-key") == Ok("evt-transform-1")
  let assert Ok(signature) = list.key_find(erp.headers, "x-vectum-signature")
  assert hmac.verify_string("erp-secret", erp.body, signature)

  // Audit には元の Envelope をそのまま送る
  let assert Ok(audit_envelope) = event.parse_json(audit.body)
  assert event.get_path(audit_envelope, "type")
    == Ok(event.String("order.created"))
  assert event.get_path(audit_envelope, "data.orderNo")
    == Ok(event.String("A-1"))
  assert event.get_path(audit_envelope, "data.order_id") == Error(Nil)
  assert event.get_path(audit_envelope, "data.channel") == Error(Nil)
  assert list.key_find(audit.headers, "x-vectum-signature") == Error(Nil)

  // SQLite の元 Event は変換前のまま保持される
  let assert Ok(stored) = storage.call_get_event(store, "evt-transform-1")
  assert stored.event_type == "order.created"
  assert event.get_path(stored.data, "orderNo") == Ok(event.String("A-1"))
  assert event.get_path(stored.data, "order_id") == Error(Nil)
  assert event.get_path(stored.data, "customer.email")
    == Ok(event.String("ada@example.com"))
  assert event.equal(stored.data, original.data)
  assert original.metadata == stored.metadata

  process.sleep(20)
  let assert Ok(snap) = metrics.snapshot(m)
  assert snap.deliveries_success == 2
  let assert Ok(pending) = storage.call_pending_count(store)
  assert pending == 0
}

pub fn retry_reuses_persisted_transformed_payload_test() {
  let config = cfg()
  let assert Ok(store) = storage.start(":memory:")
  let assert Ok(m) = metrics.start()
  let _ = accept_and_persist(config, store, "evt-retry-transform")

  let assert Ok(claimed) = storage.call_claim_due(store, clock.now_ms(), 10)
  let assert Ok(erp_item) =
    list.find(claimed, fn(item) { item.destination == "erp" })
  let first =
    capture_one(config, store, m, erp_item, delivery.Status(500, None))

  process.sleep(5)
  let assert Ok(claimed_again) =
    storage.call_claim_due(store, clock.now_ms(), 10)
  let assert Ok(erp_retry) =
    list.find(claimed_again, fn(item) {
      item.id == erp_item.id && item.destination == "erp"
    })
  let second =
    capture_one(config, store, m, erp_retry, delivery.Status(200, None))
  assert second.body == first.body
  assert second.headers == first.headers
  let assert Ok(envelope) = event.parse_json(second.body)
  assert event.get_path(envelope, "data.order_id") == Ok(event.String("A-1"))
  assert event.get_path(envelope, "type") == Ok(event.String("order.synced"))
  assert list.any(second.headers, fn(header) { header.0 == "x-event-id" })
}
