import gleam/dict
import gleam/erlang/process
import gleam/list
import gleam/option.{None}
import gleam/string
import vectum/accept
import vectum/event
import vectum/ingest
import vectum/metrics
import vectum/route
import vectum/storage

@external(erlang, "log_capture_ffi", "capture")
fn capture_output(body: fn() -> Nil) -> String

fn wait_until(cond: fn() -> Bool, timeout_ms: Int) -> Bool {
  case cond() || timeout_ms <= 0 {
    True -> cond()
    False -> {
      process.sleep(10)
      wait_until(cond, timeout_ms - 10)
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

fn event_of(id: String) -> event.Event {
  event.Event(
    id:,
    source: "github",
    event_type: "push",
    timestamp: "2026-01-01T00:00:00.000Z",
    data: event.Object(dict.from_list([#("n", event.Int(1))])),
    metadata: dict.from_list([#("x-github-event", "push")]),
  )
}

fn accepted(id: String, destinations: List(String)) -> accept.Accepted {
  accept.Accepted(
    event: event_of(id),
    deliveries: list.map(destinations, fn(destination) {
      route.PlannedDelivery(destination:, payload: None)
    }),
  )
}

fn count_occurrences(haystack: String, needle: String) -> Int {
  list.length(string.split(haystack, needle)) - 1
}

pub fn persist_many_batch_success_logs_and_metrics_test() {
  let assert Ok(store) = storage.start(":memory:")
  let assert Ok(m) = metrics.start()
  let first = accepted("ingest-1", ["ci", "audit"])
  let second = accepted("ingest-2", ["ci"])
  let logs =
    capture_output(fn() {
      let results = ingest.persist_many(store, m, [first, second])
      assert results
        == [
          Ok(ingest.Outcome(event_id: "ingest-1", deliveries: 2)),
          Ok(ingest.Outcome(event_id: "ingest-2", deliveries: 1)),
        ]
      Nil
    })
  let assert Ok(snap) = metrics.snapshot(m)
  assert snap.events_received == 2
  assert snap.events_rejected == 0
  assert count_occurrences(logs, "event_accepted") == 2
  assert count_occurrences(logs, "persist_failed") == 0
  assert string.contains(logs, "ingest-1")
  assert string.contains(logs, "ingest-2")
  let assert Ok(events) = storage.call_list_events(store, None, None, 10)
  assert list.length(events) == 2
  let assert Ok(deliveries_1) =
    storage.call_list_event_deliveries(store, "ingest-1")
  assert list.length(deliveries_1) == 2
  kill_subject(store.subject)
  kill_subject(m.subject)
  Nil
}

pub fn persist_many_item_failure_logs_and_continues_test() {
  let assert Ok(store) = storage.start(":memory:")
  let assert Ok(m) = metrics.start()
  let assert Ok([_]) =
    storage.call_accept_with_payloads(
      store,
      event_of("ingest-dup"),
      ["ci"],
      [None],
      1000,
      ["d-seed"],
    )
  let first = accepted("ingest-ok-1", ["ci"])
  let dup = accepted("ingest-dup", ["ci"])
  let last = accepted("ingest-ok-2", ["ci", "audit"])
  let logs =
    capture_output(fn() {
      let results = ingest.persist_many(store, m, [first, dup, last])
      assert results
        == [
          Ok(ingest.Outcome(event_id: "ingest-ok-1", deliveries: 1)),
          Error(ingest.Rejection(status: 500, reason: "persist failed")),
          Ok(ingest.Outcome(event_id: "ingest-ok-2", deliveries: 2)),
        ]
      Nil
    })
  let assert Ok(snap) = metrics.snapshot(m)
  assert snap.events_received == 2
  assert snap.events_rejected == 1
  assert count_occurrences(logs, "event_accepted") == 2
  assert count_occurrences(logs, "persist_failed") == 1
  assert string.contains(logs, "\"source\":\"github\"")
  let assert Ok(events) = storage.call_list_events(store, None, None, 10)
  assert list.length(events) == 3
  let assert Ok(deliveries_ok_2) =
    storage.call_list_event_deliveries(store, "ingest-ok-2")
  assert list.length(deliveries_ok_2) == 2
  let assert Ok(deliveries_dup) =
    storage.call_list_event_deliveries(store, "ingest-dup")
  assert list.length(deliveries_dup) == 1
  kill_subject(store.subject)
  kill_subject(m.subject)
  Nil
}

pub fn persist_many_outer_error_marks_every_item_and_empty_is_noop_test() {
  let assert Ok(store) = storage.start(":memory:")
  let assert Ok(m) = metrics.start()
  let assert Ok(store_pid) = process.subject_owner(store.subject)
  process.unlink(store_pid)
  process.kill(store_pid)
  assert wait_until(fn() { !process.is_alive(store_pid) }, 1000)
  let logs =
    capture_output(fn() {
      assert ingest.persist_many(store, m, []) == []
      let results =
        ingest.persist_many(store, m, [
          accepted("ingest-dead-1", ["ci"]),
          accepted("ingest-dead-2", ["ci", "audit"]),
        ])
      assert results
        == [
          Error(ingest.Rejection(status: 500, reason: "persist failed")),
          Error(ingest.Rejection(status: 500, reason: "persist failed")),
        ]
      Nil
    })
  let assert Ok(snap) = metrics.snapshot(m)
  assert snap.events_received == 0
  assert snap.events_rejected == 2
  assert count_occurrences(logs, "persist_failed") == 2
  assert count_occurrences(logs, "event_accepted") == 0
  kill_subject(m.subject)
  Nil
}
