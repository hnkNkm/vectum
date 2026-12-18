import gleam/dict
import gleam/dynamic/decode
import gleam/erlang/process
import gleam/list
import gleam/option.{type Option, None, Some}
import gleam/string
import simplifile
import sqlight
import vectum/config.{
  type Config, type Destination, Config, HttpDestination, ServerConfig,
  StorageConfig,
}
import vectum/delivery
import vectum/dispatcher
import vectum/event
import vectum/hmac
import vectum/metrics
import vectum/retry.{Policy}
import vectum/storage

const default_timeout_ms = 9999

fn erp_dest() -> Destination {
  HttpDestination(
    name: "erp",
    url: "http://127.0.0.1:9/erp",
    timeout_ms: Some(4321),
    hmac_secret: Some("erp-secret"),
    hmac_header: "X-Erp-Signature",
    bearer_token: Some("erp-token"),
  )
}

fn cfg() -> Config {
  Config(
    server: ServerConfig("127.0.0.1", 8080, 1024),
    storage: StorageConfig(":memory:"),
    sources: [],
    destinations: [erp_dest()],
    routes: [],
    delivery: Policy(2, 1000, 60_000, default_timeout_ms, False),
    concurrency: 8,
    retention: storage.Retention(0, 0, 0),
    log: config.LogConfig(config.Info, False, 1024),
    warnings: [],
  )
}

fn delivery_item(payload: Option(String)) -> storage.Delivery {
  storage.Delivery(
    id: "d-snap",
    event_id: "evt-snapshot",
    destination: "erp",
    status: storage.Delivering,
    attempts: 0,
    next_attempt_at: 1000,
    last_attempt_at: None,
    last_error: None,
    created_at: 1000,
    updated_at: 1001,
    payload:,
  )
}

type FakeEvent {
  StoreRequest(storage.Message)
  CapturedOutgoing(delivery.Outgoing)
  WorkerDone
}

type FakeStoreState {
  FakeStoreState(
    get_event_calls: Int,
    get_event_body_calls: Int,
    mark_success_calls: Int,
    mark_retry_calls: Int,
    mark_dead_calls: Int,
    outgoings: List(delivery.Outgoing),
  )
}

fn serve_fake_store(
  store_subject: process.Subject(storage.Message),
  outgoing_subject: process.Subject(delivery.Outgoing),
  done_subject: process.Subject(Nil),
  state: FakeStoreState,
  body_reply: Result(String, storage.EventReadError),
) -> FakeStoreState {
  let selector =
    process.new_selector()
    |> process.select_map(store_subject, StoreRequest)
    |> process.select_map(outgoing_subject, CapturedOutgoing)
    |> process.select_map(done_subject, fn(_) { WorkerDone })
  case process.selector_receive(selector, 10_000) {
    Ok(StoreRequest(storage.GetEvent(reply, ..))) -> {
      process.send(reply, Error(storage.EventNotFound))
      serve_fake_store(
        store_subject,
        outgoing_subject,
        done_subject,
        FakeStoreState(..state, get_event_calls: state.get_event_calls + 1),
        body_reply,
      )
    }
    Ok(StoreRequest(storage.GetEventBody(reply, ..))) -> {
      process.send(reply, body_reply)
      serve_fake_store(
        store_subject,
        outgoing_subject,
        done_subject,
        FakeStoreState(
          ..state,
          get_event_body_calls: state.get_event_body_calls + 1,
        ),
        body_reply,
      )
    }
    Ok(StoreRequest(storage.MarkSuccess(reply, ..))) -> {
      process.send(reply, Ok(1))
      serve_fake_store(
        store_subject,
        outgoing_subject,
        done_subject,
        FakeStoreState(
          ..state,
          mark_success_calls: state.mark_success_calls + 1,
        ),
        body_reply,
      )
    }
    Ok(StoreRequest(storage.MarkRetry(reply, ..))) -> {
      process.send(reply, Ok(1))
      serve_fake_store(
        store_subject,
        outgoing_subject,
        done_subject,
        FakeStoreState(..state, mark_retry_calls: state.mark_retry_calls + 1),
        body_reply,
      )
    }
    Ok(StoreRequest(storage.MarkDead(reply, ..))) -> {
      process.send(reply, Ok(1))
      serve_fake_store(
        store_subject,
        outgoing_subject,
        done_subject,
        FakeStoreState(..state, mark_dead_calls: state.mark_dead_calls + 1),
        body_reply,
      )
    }
    Ok(StoreRequest(_)) ->
      serve_fake_store(
        store_subject,
        outgoing_subject,
        done_subject,
        state,
        body_reply,
      )
    Ok(CapturedOutgoing(outgoing)) ->
      serve_fake_store(
        store_subject,
        outgoing_subject,
        done_subject,
        FakeStoreState(..state, outgoings: [outgoing, ..state.outgoings]),
        body_reply,
      )
    Ok(WorkerDone) -> state
    Error(_) -> panic as "timed out waiting for fake storage"
  }
}

fn run_with_fake_store(
  item: storage.Delivery,
  send_result: delivery.SendResult,
  body_reply: Result(String, storage.EventReadError),
) -> #(FakeStoreState, metrics.Metrics) {
  let store_subject = process.new_subject()
  let fake_store = storage.Store(store_subject)
  let outgoing_subject = process.new_subject()
  let done_subject = process.new_subject()
  let assert Ok(m) = metrics.start()
  let _ =
    process.spawn_unlinked(fn() {
      dispatcher.process_one(
        cfg(),
        fake_store,
        m,
        fn(outgoing) {
          process.send(outgoing_subject, outgoing)
          send_result
        },
        item,
      )
      process.send(done_subject, Nil)
    })
  let state =
    serve_fake_store(
      store_subject,
      outgoing_subject,
      done_subject,
      FakeStoreState(
        get_event_calls: 0,
        get_event_body_calls: 0,
        mark_success_calls: 0,
        mark_retry_calls: 0,
        mark_dead_calls: 0,
        outgoings: [],
      ),
      body_reply,
    )
  #(state, m)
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

fn remove_db(path: String) -> Nil {
  let _ = simplifile.delete(path)
  let _ = simplifile.delete(path <> "-wal")
  let _ = simplifile.delete(path <> "-shm")
  let _ = simplifile.delete(path <> "-journal")
  Nil
}

/// payload snapshot がある配送は Event 行を一切読まず(GetEvent /
/// GetEventBody を送らず)、ヘッダ・HMAC・Bearer・タイムアウトを従来どおり
/// 組み立てて送信する。
pub fn payload_snapshot_skips_event_lookup_and_builds_exact_outgoing_test() {
  let body = "{\"transformed\":true,\"n\":1}"
  let item = delivery_item(Some(body))
  let #(state, m) =
    run_with_fake_store(
      item,
      delivery.Status(200, None),
      Error(storage.EventNotFound),
    )

  assert state.get_event_calls == 0
  assert state.get_event_body_calls == 0
  assert state.mark_success_calls == 1
  let assert [outgoing] = list.reverse(state.outgoings)
  let expected =
    delivery.build_outgoing_snapshot(
      erp_dest(),
      item.event_id,
      body,
      default_timeout_ms,
    )
  assert outgoing == expected
  let assert delivery.HttpOutgoing(url:, headers:, body: out_body, timeout_ms:) =
    outgoing
  assert url == "http://127.0.0.1:9/erp"
  assert out_body == body
  assert timeout_ms == 4321
  assert list.key_find(headers, "x-event-id") == Ok(item.event_id)
  assert list.key_find(headers, "idempotency-key") == Ok(item.event_id)
  assert list.key_find(headers, "content-type") == Ok("application/json")
  assert list.key_find(headers, "user-agent") == Ok("vectum/0.1.0")
  assert list.key_find(headers, "authorization") == Ok("Bearer erp-token")
  let assert Ok(signature) = list.key_find(headers, "x-erp-signature")
  assert hmac.verify_string("erp-secret", body, signature)
  let assert Ok(snap) = metrics.snapshot(m)
  assert snap.deliveries_success == 1
  kill_subject(m.subject)
}

/// payload が無い配送は GetEventBody だけを使い(GetEvent は使わない)、
/// 保存済み Envelope 本文と item.event_id のヘッダで送信する。
pub fn payload_none_uses_get_event_body_envelope_path_test() {
  let envelope = "{\"id\":\"evt-snapshot\",\"type\":\"ping\"}"
  let item = delivery_item(None)
  let #(state, m) =
    run_with_fake_store(item, delivery.Status(200, None), Ok(envelope))

  assert state.get_event_body_calls == 1
  assert state.get_event_calls == 0
  assert state.mark_success_calls == 1
  let assert [outgoing] = list.reverse(state.outgoings)
  let assert delivery.HttpOutgoing(headers:, body:, timeout_ms:, ..) = outgoing
  assert body == envelope
  assert timeout_ms == 4321
  assert list.key_find(headers, "x-event-id") == Ok(item.event_id)
  assert list.key_find(headers, "idempotency-key") == Ok(item.event_id)
  kill_subject(m.subject)
}

/// 変換済み payload の再試行は同じ snapshot を再利用し、再度 Event を
/// 読むことも本文を作り直すこともない。
pub fn payload_snapshot_retry_reuses_snapshot_without_event_read_test() {
  let body = "{\"transformed\":\"retry\"}"
  let first_item = delivery_item(Some(body))
  let #(first_state, first_metrics) =
    run_with_fake_store(
      first_item,
      delivery.Status(500, None),
      Error(storage.EventNotFound),
    )
  assert first_state.get_event_calls == 0
  assert first_state.get_event_body_calls == 0
  assert first_state.mark_retry_calls == 1
  let assert [first_outgoing] = list.reverse(first_state.outgoings)

  let retry_item = storage.Delivery(..first_item, attempts: 1, updated_at: 1002)
  let #(second_state, second_metrics) =
    run_with_fake_store(
      retry_item,
      delivery.Status(200, None),
      Error(storage.EventNotFound),
    )
  assert second_state.get_event_calls == 0
  assert second_state.get_event_body_calls == 0
  assert second_state.mark_success_calls == 1
  let assert [second_outgoing] = list.reverse(second_state.outgoings)
  assert second_outgoing == first_outgoing
  let assert delivery.HttpOutgoing(body: second_body, ..) = second_outgoing
  assert second_body == body
  kill_subject(first_metrics.subject)
  kill_subject(second_metrics.subject)
}

/// 変換済み payload snapshot は自己完結しており、Event 行が欠損・破損して
/// いても配送成功できる。
pub fn payload_snapshot_succeeds_with_corrupt_and_missing_event_rows_test() {
  let path = "tmp/vectum-envelope-snapshot-row-test.db"
  let _ = simplifile.create_directory("tmp")
  remove_db(path)
  let assert Ok(conn) = storage.connect(path)
  let assert Ok(_) = storage.migrate(conn)
  let assert Ok(_) =
    sqlight.query(
      "insert into events
       (id, source, event_type, timestamp, received_at, payload, metadata)
       values ('evt-corr', 'internal', 'ping', 't', 1000, '{broken', '{bad')",
      on: conn,
      with: [],
      expecting: decode.success(Nil),
    )
  let insert_delivery = fn(id: String, event_id: String, payload: String) {
    let assert Ok(_) =
      sqlight.query(
        "insert into deliveries
         (id, event_id, destination, status, attempts, next_attempt_at,
          last_attempt_at, last_error, created_at, updated_at, payload)
         values (?, ?, 'erp', 'pending', 0, 1000, null, null, 1000, 1000, ?)",
        on: conn,
        with: [
          sqlight.text(id),
          sqlight.text(event_id),
          sqlight.text(payload),
        ],
        expecting: decode.success(Nil),
      )
    Nil
  }
  insert_delivery("d-corr", "evt-corr", "{\"snapshot\":\"corrupt\"}")
  // 欠損 Event 行を参照する Delivery を用意するため FK を切って挿入する。
  let assert Ok(Nil) = sqlight.exec("pragma foreign_keys = off", conn)
  insert_delivery("d-missing", "evt-missing", "{\"snapshot\":\"missing\"}")
  let assert Ok(_) = sqlight.close(conn)

  let assert Ok(store) = storage.start(path)
  let assert Ok(m) = metrics.start()
  let assert Ok(claimed) = storage.call_claim_due(store, 1000, 10)
  let assert Ok(corr_item) =
    list.find(claimed, fn(item) { item.id == "d-corr" })
  let assert Ok(missing_item) =
    list.find(claimed, fn(item) { item.id == "d-missing" })
  let capture = fn(item: storage.Delivery) {
    let subject = process.new_subject()
    dispatcher.process_one(
      cfg(),
      store,
      m,
      fn(outgoing) {
        process.send(subject, outgoing)
        delivery.Status(200, None)
      },
      item,
    )
    let assert Ok(outgoing) = process.receive(subject, 1000)
    outgoing
  }
  let assert delivery.HttpOutgoing(headers: corr_headers, body: corr_body, ..) =
    capture(corr_item)
  assert corr_body == "{\"snapshot\":\"corrupt\"}"
  assert list.key_find(corr_headers, "x-event-id") == Ok("evt-corr")
  let assert delivery.HttpOutgoing(
    headers: missing_headers,
    body: missing_body,
    ..,
  ) = capture(missing_item)
  assert missing_body == "{\"snapshot\":\"missing\"}"
  assert list.key_find(missing_headers, "x-event-id") == Ok("evt-missing")

  let assert Ok(corr_delivery) = storage.call_get_delivery(store, "d-corr")
  assert corr_delivery.status == storage.Succeeded
  let assert Ok(missing_delivery) =
    storage.call_get_delivery(store, "d-missing")
  assert missing_delivery.status == storage.Succeeded
  kill_subject(store.subject)
  kill_subject(m.subject)
  remove_db(path)
}

/// payload None でも新規 row の保存済み envelope snapshot はpayload/metadata
/// 列の破損に影響されず、従来の Event envelope と同一の送信内容になる。
pub fn payload_none_uses_stored_envelope_despite_corrupt_columns_test() {
  let path = "tmp/vectum-envelope-authority-dispatch-test.db"
  let _ = simplifile.create_directory("tmp")
  remove_db(path)
  let ev =
    event.Event(
      id: "evt-auth",
      source: "internal",
      event_type: "ping",
      timestamp: "2026-01-01T00:00:00.000Z",
      data: event.Object(dict.from_list([#("n", event.Int(1))])),
      metadata: dict.from_list([#("x-key", "v")]),
    )
  let assert Ok(setup) = storage.connect(path)
  let assert Ok(_) = storage.migrate(setup)
  let assert Ok(_) = storage.accept(setup, ev, ["erp"], 1000, ["d-auth"])
  let assert Ok(_) = sqlight.close(setup)

  let assert Ok(store) = storage.start(path)
  let assert Ok(m) = metrics.start()
  let assert Ok(conn) = storage.connect(path)
  let assert Ok(Nil) =
    sqlight.exec(
      "update events
       set payload = '{broken', metadata = '{broken'
       where id = 'evt-auth'",
      conn,
    )
  let assert Ok(_) = sqlight.close(conn)

  let assert Ok([claimed]) = storage.call_claim_due(store, 1000, 10)
  assert claimed.payload == None
  let subject = process.new_subject()
  dispatcher.process_one(
    cfg(),
    store,
    m,
    fn(outgoing) {
      process.send(subject, outgoing)
      delivery.Status(200, None)
    },
    claimed,
  )
  let assert Ok(outgoing) = process.receive(subject, 1000)
  let envelope = event.envelope_string(ev)
  let expected =
    delivery.build_outgoing_snapshot(
      erp_dest(),
      "evt-auth",
      envelope,
      default_timeout_ms,
    )
  assert outgoing == expected
  let assert delivery.HttpOutgoing(headers:, body:, ..) = outgoing
  assert body == envelope
  assert list.key_find(headers, "x-event-id") == Ok("evt-auth")
  assert list.key_find(headers, "idempotency-key") == Ok("evt-auth")
  kill_subject(store.subject)
  kill_subject(m.subject)
  remove_db(path)
}

/// payload None では従来どおり storage の Event 読み出しエラーが retry/dead
/// に写され、成功扱いにならない(legacy corrupt は retry、欠損は dead)。
pub fn payload_none_corrupt_retries_and_missing_goes_dead_test() {
  let path = "tmp/vectum-envelope-no-payload-errors-test.db"
  let _ = simplifile.create_directory("tmp")
  remove_db(path)
  let assert Ok(conn) = storage.connect(path)
  let assert Ok(_) = storage.migrate(conn)
  let assert Ok(_) =
    sqlight.query(
      "insert into events
       (id, source, event_type, timestamp, received_at, payload, metadata)
       values ('evt-bad', 'internal', 'ping', 't', 1000, '{broken', '{}')",
      on: conn,
      with: [],
      expecting: decode.success(Nil),
    )
  let insert_delivery = fn(id: String, event_id: String, attempts: Int) {
    let assert Ok(_) =
      sqlight.query(
        "insert into deliveries
         (id, event_id, destination, status, attempts, next_attempt_at,
          last_attempt_at, last_error, created_at, updated_at)
         values (?, ?, 'erp', 'pending', ?, 1000, null, null, 1000, 1000)",
        on: conn,
        with: [
          sqlight.text(id),
          sqlight.text(event_id),
          sqlight.int(attempts),
        ],
        expecting: decode.success(Nil),
      )
    Nil
  }
  insert_delivery("d-legacy-bad", "evt-bad", 0)
  let assert Ok(Nil) = sqlight.exec("pragma foreign_keys = off", conn)
  insert_delivery("d-legacy-missing", "evt-none", 1)
  let assert Ok(_) = sqlight.close(conn)

  let assert Ok(store) = storage.start(path)
  let assert Ok(m) = metrics.start()
  let assert Ok(claimed) = storage.call_claim_due(store, 1000, 10)
  let assert Ok(bad_item) =
    list.find(claimed, fn(item) { item.id == "d-legacy-bad" })
  let assert Ok(missing_item) =
    list.find(claimed, fn(item) { item.id == "d-legacy-missing" })
  let must_not_send = fn(_outgoing: delivery.Outgoing) -> delivery.SendResult {
    panic as "must not send when event body is unavailable"
  }
  dispatcher.process_one(cfg(), store, m, must_not_send, bad_item)
  dispatcher.process_one(cfg(), store, m, must_not_send, missing_item)

  let assert Ok(bad_delivery) = storage.call_get_delivery(store, "d-legacy-bad")
  assert bad_delivery.status == storage.RetryScheduled
  let assert Some(bad_error) = bad_delivery.last_error
  assert string.contains(bad_error, "corrupt event")
  let assert Ok(missing_delivery) =
    storage.call_get_delivery(store, "d-legacy-missing")
  assert missing_delivery.status == storage.DeadLetter
  let assert Some(missing_error) = missing_delivery.last_error
  assert missing_error == "event not found"
  let assert Ok(snap) = metrics.snapshot(m)
  assert snap.deliveries_success == 0
  kill_subject(store.subject)
  kill_subject(m.subject)
  remove_db(path)
}
