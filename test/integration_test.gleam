import gleam/erlang/process
import gleam/list
import gleam/option.{None, Some, unwrap}
import gleam/string
import vectum/accept
import vectum/clock
import vectum/config
import vectum/delivery
import vectum/dispatcher
import vectum/id
import vectum/metrics
import vectum/storage

@external(erlang, "log_capture_ffi", "capture")
fn capture_output(body: fn() -> Nil) -> String

const toml = "
[storage]
path = \":memory:\"

[[sources]]
name = \"internal\"
type_from_json = \"type\"

[[destinations]]
name = \"audit\"
url = \"http://127.0.0.1:9/events\"

[[routes]]
name = \"all\"
source = \"internal\"
event = \"*\"
destinations = [\"audit\"]

[delivery]
max_attempts = 2
jitter = false
initial_backoff_ms = 1
max_backoff_ms = 1
"

fn cfg() -> config.Config {
  let assert Ok(parsed) = config.parse_with(toml, fn(_) { Error(Nil) })
  parsed
}

pub fn accept_then_successful_delivery_test() {
  let assert Ok(store) = storage.start(":memory:")
  let assert Ok(metrics) = metrics.start()
  let assert Ok(accepted) =
    accept.normalize(
      cfg(),
      "internal",
      "application/json",
      [],
      "{\"type\":\"ping\",\"n\":1}",
      clock.now_rfc3339(),
      "evt-int",
    )
  let assert Ok([_queued]) =
    storage.call_accept_with_payloads(
      store,
      accepted.event,
      list.map(accepted.deliveries, fn(item) { item.destination }),
      list.map(accepted.deliveries, fn(item) { item.payload }),
      clock.now_ms(),
      [id.delivery_id()],
    )
  let assert Ok(1) = storage.call_pending_count(store)

  // mark_* は delivering の行にしか効かないため、実フローどおり claim する
  let assert Ok([claimed]) = storage.call_claim_due(store, clock.now_ms(), 10)
  dispatcher.process_one(
    cfg(),
    store,
    metrics,
    fn(_outgoing) { delivery.Status(200, None) },
    claimed,
  )
  process.sleep(20)
  let assert Ok(0) = storage.call_pending_count(store)
  let assert Ok(snap) = metrics.snapshot(metrics)
  assert snap.deliveries_success == 1
}

pub fn failed_4xx_goes_to_dead_letter_test() {
  let assert Ok(store) = storage.start(":memory:")
  let assert Ok(metrics) = metrics.start()
  let assert Ok(accepted) =
    accept.normalize(
      cfg(),
      "internal",
      "application/json",
      [],
      "{\"type\":\"ping\"}",
      clock.now_rfc3339(),
      "evt-dead",
    )
  let assert Ok([_queued]) =
    storage.call_accept_with_payloads(
      store,
      accepted.event,
      list.map(accepted.deliveries, fn(item) { item.destination }),
      list.map(accepted.deliveries, fn(item) { item.payload }),
      clock.now_ms(),
      ["dead-int"],
    )
  // mark_* は delivering の行にしか効かないため、実フローどおり claim する
  let assert Ok([queued]) = storage.call_claim_due(store, clock.now_ms(), 10)
  dispatcher.process_one(
    cfg(),
    store,
    metrics,
    fn(_outgoing) { delivery.Status(400, None) },
    queued,
  )
  process.sleep(20)
  let assert Ok([dead]) = storage.call_list_dead(store)
  assert dead.id == "dead-int"
  assert dead.last_error == Some("http 400")
}

fn accept_and_claim(
  store: storage.Store,
  event_id: String,
  delivery_id: String,
) -> storage.Delivery {
  let assert Ok(accepted) =
    accept.normalize(
      cfg(),
      "internal",
      "application/json",
      [],
      "{\"type\":\"ping\"}",
      clock.now_rfc3339(),
      event_id,
    )
  let assert Ok([_queued]) =
    storage.call_accept_with_payloads(
      store,
      accepted.event,
      list.map(accepted.deliveries, fn(item) { item.destination }),
      list.map(accepted.deliveries, fn(item) { item.payload }),
      clock.now_ms(),
      [delivery_id],
    )
  let assert Ok([claimed]) = storage.call_claim_due(store, clock.now_ms(), 10)
  claimed
}

/// #68b: TimedOut は retry になり、原因 timeout が残ること。
pub fn timed_out_goes_to_retry_test() {
  let assert Ok(store) = storage.start(":memory:")
  let assert Ok(metrics) = metrics.start()
  let claimed = accept_and_claim(store, "evt-tmout", "tmout-1")
  dispatcher.process_one(
    cfg(),
    store,
    metrics,
    fn(_outgoing) { delivery.TimedOut },
    claimed,
  )
  process.sleep(20)
  let assert Ok(1) = storage.call_pending_count(store)
  let assert Ok(snap) = metrics.snapshot(metrics)
  assert snap.deliveries_retry == 1
  // backoff(1ms) 経過後は再 claim でき、原因が残る
  let assert Ok([again]) =
    storage.call_claim_due(store, clock.now_ms() + 1000, 10)
  assert again.id == "tmout-1"
  assert again.last_error == Some("timeout")
}

/// #68b: ConnectFailed は retry になり、原因が残ること。
pub fn connect_failed_goes_to_retry_test() {
  let assert Ok(store) = storage.start(":memory:")
  let assert Ok(metrics) = metrics.start()
  let claimed = accept_and_claim(store, "evt-connfail", "connfail-1")
  dispatcher.process_one(
    cfg(),
    store,
    metrics,
    fn(_outgoing) { delivery.ConnectFailed("connection refused") },
    claimed,
  )
  process.sleep(20)
  let assert Ok(1) = storage.call_pending_count(store)
  let assert Ok(snap) = metrics.snapshot(metrics)
  assert snap.deliveries_retry == 1
  let assert Ok([again]) =
    storage.call_claim_due(store, clock.now_ms() + 1000, 10)
  assert again.id == "connfail-1"
  assert again.last_error == Some("connection refused")
}

/// #68c: reaper が戻した delivering は再 claim・再送され、数が数わること。
pub fn reaped_delivery_redelivers_and_counts_test() {
  let assert Ok(store) = storage.start(":memory:")
  let assert Ok(metrics) = metrics.start()
  let claimed = accept_and_claim(store, "evt-reap-int", "reap-int-1")

  // delivering のまま滞留させ、reaper 相当で pending に戻す
  let now = clock.now_ms()
  let assert Ok(1) = storage.call_reap_stale(store, now + 1000, now + 2000)
  metrics.record_reaped(metrics, 1)

  // 再 claim → 再送 → 成功
  let assert Ok([again]) = storage.call_claim_due(store, now + 2000, 10)
  assert again.id == claimed.id
  dispatcher.process_one(
    cfg(),
    store,
    metrics,
    fn(_outgoing) { delivery.Status(200, None) },
    again,
  )
  process.sleep(20)
  let assert Ok(0) = storage.call_pending_count(store)
  let assert Ok(snap) = metrics.snapshot(metrics)
  assert snap.reaped == 1
  assert snap.deliveries_success == 1
}

// --- #79: Destination Bearer token の漏洩防止 ---

const bearer_dest_token = "tok-last-error-secret"

const bearer_dest_toml = "
[storage]
path = \":memory:\"

[[sources]]
name = \"internal\"
type_from_json = \"type\"

[[destinations]]
name = \"audit\"
url = \"http://127.0.0.1:9/events\"
auth_bearer = \"tok-last-error-secret\"

[[routes]]
name = \"all\"
source = \"internal\"
event = \"*\"
destinations = [\"audit\"]

[delivery]
max_attempts = 2
jitter = false
initial_backoff_ms = 1
max_backoff_ms = 1
"

/// #79: Destination の token は Authorization ヘッダ以外 (URL / body /
/// 他ヘッダ) に出ず、配送ログ・last_error にも現れない。
pub fn bearer_token_does_not_leak_into_last_error_or_logs_test() {
  let assert Ok(parsed) =
    config.parse_with(bearer_dest_toml, fn(_) { Error(Nil) })
  let assert Ok(store) = storage.start(":memory:")
  let assert Ok(metrics) = metrics.start()
  let assert Ok(accepted) =
    accept.normalize(
      parsed,
      "internal",
      "application/json",
      [],
      "{\"type\":\"ping\"}",
      clock.now_rfc3339(),
      "evt-bearer-leak",
    )
  let assert Ok([_queued]) =
    storage.call_accept_with_payloads(
      store,
      accepted.event,
      list.map(accepted.deliveries, fn(item) { item.destination }),
      list.map(accepted.deliveries, fn(item) { item.payload }),
      clock.now_ms(),
      ["bearer-leak-d"],
    )
  let assert Ok([claimed]) = storage.call_claim_due(store, clock.now_ms(), 10)

  let captured =
    capture_output(fn() {
      dispatcher.process_one(
        parsed,
        store,
        metrics,
        fn(outgoing) {
          let assert delivery.HttpOutgoing(url:, headers:, body:, ..) = outgoing
          assert list.key_find(headers, "authorization")
            == Ok("Bearer " <> bearer_dest_token)
          let leaked =
            list.filter(headers, fn(pair) {
              pair.0 != "authorization"
              && string.contains(pair.1, bearer_dest_token)
            })
          assert leaked == []
          assert !string.contains(body, bearer_dest_token)
          assert !string.contains(url, bearer_dest_token)
          delivery.Status(400, None)
        },
        claimed,
      )
      Nil
    })
  assert string.contains(captured, "delivery_dead")
  assert !string.contains(captured, bearer_dest_token)

  let assert Ok([dead]) = storage.call_list_dead(store)
  assert dead.last_error == Some("http 400")
  assert !string.contains(unwrap(dead.last_error, or: ""), bearer_dest_token)
}
