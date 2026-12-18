import gleam/dict
import gleam/dynamic/decode
import gleam/erlang/process
import gleam/list
import gleam/option.{None, Some}
import gleam/string
import simplifile
import sqlight
import vectum/app
import vectum/cli
import vectum/config
import vectum/delivery
import vectum/dispatcher
import vectum/env
import vectum/event
import vectum/filter
import vectum/metrics
import vectum/replay
import vectum/route
import vectum/storage

@external(erlang, "log_capture_ffi", "capture")
fn capture_output(body: fn() -> Nil) -> String

fn make_route(
  name: String,
  source: String,
  event_type: String,
  destinations: List(String),
  filters: List(filter.Filter),
) -> route.Route {
  route.Route(
    name:,
    source:,
    event: event_type,
    destinations:,
    filters:,
    condition: None,
    transform: None,
  )
}

fn original_event() -> event.Event {
  event.Event(
    id: "evt-orig",
    source: "internal",
    event_type: "ping",
    timestamp: "2026-01-01T00:00:00.000Z",
    data: event.Object(
      dict.from_list([
        #("type", event.String("ping")),
        #("n", event.Int(1)),
        #("nested", event.Object(dict.from_list([#("k", event.String("v"))]))),
      ]),
    ),
    metadata: dict.from_list([
      #("x-custom", "keep"),
      #("replayed_from", "spoofed"),
    ]),
  )
}

fn replay_config(
  sources: List(String),
  routes: List(route.Route),
) -> config.ReplayConfig {
  config.ReplayConfig(
    storage: config.StorageConfig(path: ":memory:"),
    sources:,
    destinations: ["ci", "audit"],
    routes:,
  )
}

fn remove_db(path: String) -> Nil {
  let _ = simplifile.delete(path)
  let _ = simplifile.delete(path <> "-wal")
  let _ = simplifile.delete(path <> "-shm")
  let _ = simplifile.delete(path <> "-journal")
  Nil
}

// --- pure prepare ---

pub fn prepare_clones_and_records_replayed_from_test() {
  let cfg =
    replay_config(["internal"], [
      make_route("all", "internal", "*", ["ci", "audit"], []),
    ])
  let original = original_event()
  let assert Ok(#(replayed, destinations)) =
    replay.prepare(cfg, original, "evt-new", "2026-02-02T00:00:00.000Z")
  assert replayed.id == "evt-new"
  assert replayed.timestamp == "2026-02-02T00:00:00.000Z"
  assert replayed.source == "internal"
  assert replayed.event_type == "ping"
  assert event.equal(replayed.data, original.data)
  assert dict.get(replayed.metadata, "x-custom") == Ok("keep")
  assert dict.get(replayed.metadata, "replayed_from") == Ok("evt-orig")
  assert list.map(destinations, fn(item) { item.destination })
    == ["ci", "audit"]
  // 元 Event は変更しない
  assert original.id == "evt-orig"
  assert original.timestamp == "2026-01-01T00:00:00.000Z"
  assert dict.get(original.metadata, "replayed_from") == Ok("spoofed")
}

pub fn prepare_re_evaluates_current_routes_and_filters_test() {
  let cfg =
    replay_config(["internal"], [
      make_route("new-route", "internal", "ping", ["audit"], []),
      make_route("trace-route", "internal", "ping", ["ci"], [
        filter.Filter(
          path: "metadata.replayed_from",
          op: filter.Eq,
          value: event.String("evt-orig"),
        ),
      ]),
      make_route("data-mismatch", "internal", "ping", ["audit"], [
        filter.Filter(path: "n", op: filter.Eq, value: event.Int(2)),
      ]),
      make_route("old-type", "internal", "other", ["ci"], []),
    ])
  let assert Ok(#(replayed, destinations)) =
    replay.prepare(cfg, original_event(), "evt-new", "t")
  assert list.map(destinations, fn(item) { item.destination })
    == ["audit", "ci"]
  // metadata.replayed_from は clone 時に付与されるため、現行ルールの
  // metadata フィルタも再評価される
  assert dict.get(replayed.metadata, "replayed_from") == Ok("evt-orig")
}

pub fn prepare_rejects_removed_source_test() {
  let cfg = replay_config(["other"], [])
  let assert Error(replay.SourceNotConfigured("internal")) =
    replay.prepare(cfg, original_event(), "evt-new", "t")
  assert string.contains(
    replay.error_message(replay.SourceNotConfigured("internal")),
    "source internal is not configured",
  )
}

pub fn prepare_rejects_zero_matching_destinations_test() {
  let cfg =
    replay_config(["internal"], [
      make_route("mismatch", "internal", "ping", ["ci"], [
        filter.Filter(path: "n", op: filter.Eq, value: event.Int(99)),
      ]),
    ])
  let assert Error(replay.NoMatchingDestinations("evt-orig")) =
    replay.prepare(cfg, original_event(), "evt-new", "t")
  assert string.contains(
    replay.error_message(replay.NoMatchingDestinations("evt-orig")),
    "no destinations match event evt-orig",
  )
}

// --- config loading ---

pub fn load_replay_skips_secret_env_and_validates_routes_test() {
  let config_path = "tmp/vectum-replay-config-test.toml"
  let _ = simplifile.create_directory("tmp")
  let _ = simplifile.delete(config_path)
  env.unset("VECTUM_REPLAY_TEST_UNSET_SECRET")
  env.unset("VECTUM_REPLAY_TEST_UNSET_TOKEN")

  let text =
    "
[storage]
path = \"tmp/vectum-replay-config-test.db\"

[[sources]]
name = \"internal\"
hmac_secret_env = \"VECTUM_REPLAY_TEST_UNSET_SECRET\"

[[destinations]]
name = \"ci\"
url = \"http://127.0.0.1:9/ci\"
auth_bearer_env = \"VECTUM_REPLAY_TEST_UNSET_TOKEN\"

[[routes]]
name = \"all\"
source = \"internal\"
event = \"*\"
destinations = [\"ci\"]
"
  let assert Ok(_) = simplifile.write(config_path, text)
  let assert Ok(loaded) = config.load_replay(config_path)
  assert loaded.storage.path == "tmp/vectum-replay-config-test.db"
  assert loaded.sources == ["internal"]
  assert loaded.destinations == ["ci"]
  assert list.length(loaded.routes) == 1
  // 通常の load は秘密情報の環境変数を要求する
  let assert Error(_) = config.load(config_path)
  let _ = simplifile.delete(config_path)
}

pub fn parse_replay_rejects_invalid_route_references_test() {
  let text =
    "
[[sources]]
name = \"internal\"

[[destinations]]
name = \"ci\"
url = \"http://127.0.0.1:9/ci\"

[[routes]]
name = \"bad\"
source = \"internal\"
event = \"*\"
destinations = [\"missing\"]
"
  let assert Error(config.ConfigError(messages)) = config.parse_replay(text)
  assert list.any(messages, fn(message) {
    string.contains(message, "unknown destination missing")
  })
}

// --- storage + routing integration ---

pub fn execute_persists_clone_re_routes_and_keeps_original_test() {
  let assert Ok(store) = storage.start(":memory:")
  let original = original_event()
  let assert Ok([orig_delivery]) =
    storage.call_accept(store, original, ["old"], 1000, ["d-orig"])
  let assert Ok([claimed_orig]) = storage.call_claim_due(store, 1000, 10)
  let assert Ok(1) =
    storage.call_mark_success(
      store,
      orig_delivery.id,
      1,
      1500,
      claimed_orig.updated_at,
    )

  let cfg =
    replay_config(["internal"], [
      make_route("new-routes", "internal", "ping", ["ci", "audit"], []),
    ])
  let assert Ok(replayed) =
    replay.execute(
      cfg,
      store,
      "evt-orig",
      5000,
      "2026-02-02T00:00:00.000Z",
      "evt-replay-1",
    )
  assert replayed.original_id == "evt-orig"
  assert replayed.event.id == "evt-replay-1"
  assert replayed.event.timestamp == "2026-02-02T00:00:00.000Z"
  assert list.map(replayed.deliveries, fn(d) { d.destination })
    == [
      "ci",
      "audit",
    ]
  assert list.all(replayed.deliveries, fn(d) {
    d.event_id == "evt-replay-1"
    && d.status == storage.Pending
    && d.attempts == 0
  })

  let assert Ok(stored_new) = storage.call_get_event(store, "evt-replay-1")
  assert dict.get(stored_new.metadata, "replayed_from") == Ok("evt-orig")
  assert dict.get(stored_new.metadata, "x-custom") == Ok("keep")
  assert event.equal(stored_new.data, original.data)
  let assert Ok(replay_body) =
    storage.call_get_event_body(store, "evt-replay-1")
  assert replay_body == event.envelope_string(replayed.event)

  // 元 Event / Delivery は変更されない
  let assert Ok(stored_orig) = storage.call_get_event(store, "evt-orig")
  assert stored_orig.timestamp == "2026-01-01T00:00:00.000Z"
  assert dict.get(stored_orig.metadata, "replayed_from") == Ok("spoofed")
  let assert Ok(orig_deliveries) =
    storage.call_list_event_deliveries(store, "evt-orig")
  assert list.map(orig_deliveries, fn(d) { #(d.id, d.status, d.destination) })
    == [#("d-orig", storage.Succeeded, "old")]

  // 新 Delivery は通常の pending として claim できる
  let assert Ok(pending) = storage.call_pending_count(store)
  assert pending == 2
  let assert Ok(claimed) = storage.call_claim_due(store, 5000, 10)
  assert list.length(claimed) == 2
  assert list.any(claimed, fn(d) { d.destination == "ci" })
  assert list.any(claimed, fn(d) { d.destination == "audit" })
}

pub fn execute_repeated_replay_creates_distinct_events_and_duplicates_test() {
  let assert Ok(store) = storage.start(":memory:")
  let original = original_event()
  let assert Ok([orig_delivery]) =
    storage.call_accept(store, original, ["ci"], 1000, ["d-orig"])
  let assert Ok([claimed_orig]) = storage.call_claim_due(store, 1000, 10)
  let assert Ok(1) =
    storage.call_mark_success(
      store,
      orig_delivery.id,
      1,
      1500,
      claimed_orig.updated_at,
    )

  let cfg =
    replay_config(["internal"], [
      make_route("all", "internal", "*", ["ci"], []),
    ])
  let assert Ok(first) =
    replay.execute(cfg, store, "evt-orig", 5000, "t1", "evt-r1")
  let assert Ok(second) =
    replay.execute(cfg, store, "evt-orig", 6000, "t2", "evt-r2")
  assert first.event.id != second.event.id
  assert first.event.id != "evt-orig"

  let assert Ok(events) = storage.call_list_events(store, None, None, 10)
  assert list.length(events) == 3
  let assert Ok(deliveries) =
    storage.call_list_deliveries(store, None, None, 10)
  // 元の succeeded 1 件 + 各 replay の pending 1 件
  assert list.length(deliveries) == 3
  let assert Ok(pending) = storage.call_pending_count(store)
  assert pending == 2
  let first_ids = list.map(first.deliveries, fn(d) { d.id })
  let second_ids = list.map(second.deliveries, fn(d) { d.id })
  assert list.all(first_ids, fn(id) { !list.contains(second_ids, id) })
}

pub fn execute_errors_leave_no_writes_test() {
  let assert Ok(store) = storage.start(":memory:")
  let original = original_event()
  let assert Ok([orig_delivery]) =
    storage.call_accept(store, original, ["ci"], 1000, ["d-orig"])
  let assert Ok(_) = storage.call_claim_due(store, 1000, 10)
  let assert Ok(1) =
    storage.call_mark_success(store, orig_delivery.id, 1, 1500, 1001)

  let cfg =
    replay_config(["internal"], [
      make_route("all", "internal", "*", ["ci"], []),
    ])
  let assert Error(replay.EventNotFound("evt-missing")) =
    replay.execute(cfg, store, "evt-missing", 5000, "t", "evt-n1")
  assert string.contains(
    replay.error_message(replay.EventNotFound("evt-missing")),
    "no event with id evt-missing",
  )

  let no_route_cfg = replay_config(["internal"], [])
  let assert Error(replay.NoMatchingDestinations("evt-orig")) =
    replay.execute(no_route_cfg, store, "evt-orig", 5000, "t", "evt-n2")

  let no_source_cfg = replay_config(["other"], [])
  let assert Error(replay.SourceNotConfigured("internal")) =
    replay.execute(no_source_cfg, store, "evt-orig", 5000, "t", "evt-n3")

  let assert Ok(events) = storage.call_list_events(store, None, None, 10)
  assert list.length(events) == 1
  let assert Ok(deliveries) =
    storage.call_list_deliveries(store, None, None, 10)
  assert list.length(deliveries) == 1
  let assert Ok(0) = storage.call_pending_count(store)
}

pub fn execute_corrupt_event_errors_without_writes_test() {
  let path = "tmp/vectum-replay-corrupt-test.db"
  let _ = simplifile.create_directory("tmp")
  remove_db(path)

  let assert Ok(conn) = storage.connect(path)
  let assert Ok(_) = storage.migrate(conn)
  let insert_raw = fn(id: String, payload: String, metadata: String) {
    let assert Ok(_) =
      sqlight.query(
        "insert into events
         (id, source, event_type, timestamp, received_at, payload, metadata)
         values (?, 'internal', 'ping', '2026-01-01T00:00:00.000Z', 1000, ?, ?)",
        on: conn,
        with: [
          sqlight.text(id),
          sqlight.text(payload),
          sqlight.text(metadata),
        ],
        expecting: decode.success(Nil),
      )
    Nil
  }
  insert_raw("evt-bad-payload", "{broken", "{}")
  insert_raw("evt-bad-meta", "{\"type\":\"ping\"}", "{broken")
  let assert Ok(_) = sqlight.close(conn)

  let assert Ok(store) = storage.start(path)
  let cfg =
    replay_config(["internal"], [
      make_route("all", "internal", "*", ["ci"], []),
    ])
  let assert Error(replay.CorruptEvent("evt-bad-payload", payload_detail)) =
    replay.execute(cfg, store, "evt-bad-payload", 5000, "t", "evt-new-1")
  assert string.contains(payload_detail, "payload")
  let assert Error(replay.CorruptEvent("evt-bad-meta", metadata_detail)) =
    replay.execute(cfg, store, "evt-bad-meta", 5000, "t", "evt-new-2")
  assert string.contains(metadata_detail, "metadata")
  assert !string.contains(payload_detail, "Decoder failed")
  assert string.contains(
    replay.error_message(replay.CorruptEvent("evt-bad-meta", "detail")),
    "cannot be decoded",
  )

  // 壊れた行は list_events でも decode エラーになるため、SQL で件数を確認する
  let assert Ok(check) = sqlight.open(path)
  let count = fn(sql: String) {
    let assert Ok(rows) =
      sqlight.query(sql, on: check, with: [], expecting: {
        use n <- decode.field(0, decode.int)
        decode.success(n)
      })
    case rows {
      [n] -> n
      _ -> 0
    }
  }
  assert count("select count(*) from events") == 2
  assert count("select count(*) from deliveries") == 0
  let assert Ok(_) = sqlight.close(check)
  remove_db(path)
}

pub fn execute_rejects_readonly_store_test() {
  let path = "tmp/vectum-replay-readonly-test.db"
  let _ = simplifile.create_directory("tmp")
  remove_db(path)

  let assert Ok(conn) = storage.connect(path)
  let assert Ok(_) = storage.migrate(conn)
  let assert Ok(_) =
    storage.accept(conn, original_event(), ["ci"], 1000, ["d-orig"])
  let assert Ok(_) = sqlight.close(conn)

  let assert Ok(store) = storage.start_readonly(path)
  let cfg =
    replay_config(["internal"], [
      make_route("all", "internal", "*", ["ci"], []),
    ])
  let assert Error(replay.StorageFailure(_)) =
    replay.execute(cfg, store, "evt-orig", 5000, "t", "evt-ro-replay")
  // read-only store は元の Event を読めるが、新しい行は書かれていません
  let assert Ok(events) = storage.call_list_events(store, None, None, 10)
  assert list.map(events, fn(e) { e.id }) == ["evt-orig"]
  let assert Ok(deliveries) =
    storage.call_list_deliveries(store, None, None, 10)
  assert list.length(deliveries) == 1
  remove_db(path)
}

// --- CLI parsing / formatting ---

pub fn parse_replay_command_test() {
  let assert cli.EventsReplay("router.toml", "evt-1") =
    cli.parse(["events", "replay", "evt-1"])
  let assert cli.EventsReplay("c.toml", "evt-2") =
    cli.parse(["events", "replay", "evt-2", "--config", "c.toml"])
  let assert cli.EventsReplay("c.toml", "evt-3") =
    cli.parse(["--config=c.toml", "events", "replay", "evt-3"])
  let assert cli.EventsReplay("c.toml", "evt-4") =
    cli.parse(["events", "replay", "--config", "c.toml", "evt-4"])
}

pub fn parse_replay_rejects_missing_id_and_flags_test() {
  let assert cli.Usage(_) = cli.parse(["events", "replay"])
  let assert cli.Usage(_) = cli.parse(["events", "replay", "e1", "e2"])
  let assert cli.Usage(_) =
    cli.parse(["events", "replay", "e1", "--source", "x"])
  let assert cli.Usage(_) =
    cli.parse(["events", "replay", "e1", "--limit", "5"])
  let assert cli.Usage(_) = cli.parse(["events", "replay", "e1", "--dry-run"])
  let assert cli.Usage(_) = cli.parse(["events", "replay", "--config"])
}

pub fn help_text_lists_replay_test() {
  let text = cli.help_text()
  assert string.contains(text, "vectum events replay <event-id>")
}

fn sample_replayed() -> replay.Replayed {
  let replay_event =
    event.Event(
      id: "evt-new",
      source: "internal",
      event_type: "ping",
      timestamp: "2026-02-02T00:00:00.000Z",
      data: event.Object(dict.new()),
      metadata: dict.from_list([#("replayed_from", "evt-orig")]),
    )
  let make_delivery = fn(id: String, destination: String) {
    storage.Delivery(
      id:,
      event_id: "evt-new",
      destination:,
      status: storage.Pending,
      attempts: 0,
      next_attempt_at: 1,
      last_attempt_at: None,
      last_error: None,
      created_at: 1,
      updated_at: 1,
      payload: None,
    )
  }
  replay.Replayed(original_id: "evt-orig", event: replay_event, deliveries: [
    make_delivery("d1", "ci"),
    make_delivery("d2", "audit"),
  ])
}

pub fn format_replay_output_test() {
  let text = cli.format_replay(sample_replayed())
  assert string.contains(text, "original_event_id\tevt-orig")
  assert string.contains(text, "event_id\tevt-new")
  assert string.contains(text, "deliveries\t2")
  assert string.contains(text, "destination\tdelivery_id")
  assert string.contains(text, "ci\td1")
  assert string.contains(text, "audit\td2")
}

// --- end-to-end: CLI + real SQLite, dispatcher ---

pub fn cli_replay_on_real_db_test() {
  let config_path = "tmp/vectum-cli-replay-test.toml"
  let db_path = "tmp/vectum-cli-replay-test.db"
  let _ = simplifile.create_directory("tmp")
  let _ = simplifile.delete(config_path)
  remove_db(db_path)
  env.unset("VECTUM_REPLAY_CLI_UNSET_SECRET")
  env.unset("VECTUM_REPLAY_CLI_UNSET_TOKEN")

  let config_text =
    "
[storage]
path = \"tmp/vectum-cli-replay-test.db\"

[[sources]]
name = \"internal\"
type_from_json = \"type\"
hmac_secret_env = \"VECTUM_REPLAY_CLI_UNSET_SECRET\"

[[destinations]]
name = \"ci\"
url = \"http://127.0.0.1:9/ci\"

[[destinations]]
name = \"audit\"
url = \"http://127.0.0.1:9/audit\"
auth_bearer_env = \"VECTUM_REPLAY_CLI_UNSET_TOKEN\"

[[routes]]
name = \"all\"
source = \"internal\"
event = \"*\"
destinations = [\"ci\", \"audit\"]
"
  let assert Ok(_) = simplifile.write(config_path, config_text)

  let assert Ok(conn) = storage.connect(db_path)
  let assert Ok(_) = storage.migrate(conn)
  let assert Ok(_) =
    storage.accept(conn, original_event(), ["old"], 1000, ["d-orig"])
  let assert Ok(_) = sqlight.close(conn)

  let output =
    capture_output(fn() {
      app.run_command(["events", "replay", "evt-orig", "--config", config_path])
      Nil
    })
  assert string.contains(output, "original_event_id\tevt-orig")
  assert string.contains(output, "deliveries\t2")
  assert string.contains(output, "destination\tdelivery_id")
  assert string.contains(output, "ci\t")
  assert string.contains(output, "audit\t")

  let assert Ok(check) = sqlight.open(db_path)
  let scalar = fn(sql: String) {
    let assert Ok(rows) =
      sqlight.query(sql, on: check, with: [], expecting: {
        use n <- decode.field(0, decode.int)
        decode.success(n)
      })
    case rows {
      [n] -> n
      _ -> 0
    }
  }
  assert scalar("select count(*) from events") == 2
  assert scalar("select count(*) from deliveries") == 3
  assert scalar(
      "select count(*) from events where id != 'evt-orig' and metadata like '%\"replayed_from\":\"evt-orig\"%'",
    )
    == 1
  // 元 Delivery は変更されない
  assert scalar(
      "select count(*) from deliveries where id = 'd-orig' and event_id = 'evt-orig' and status = 'pending'",
    )
    == 1
  let assert Ok(_) = sqlight.close(check)

  let _ = simplifile.delete(config_path)
  remove_db(db_path)
}

const dispatch_toml = "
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

pub fn replayed_event_is_delivered_by_dispatcher_test() {
  let assert Ok(full_config) =
    config.parse_with(dispatch_toml, fn(_) { Error(Nil) })
  let assert Ok(replay_cfg) = config.parse_replay(dispatch_toml)
  let assert Ok(store) = storage.start(":memory:")
  let assert Ok(metrics_actor) = metrics.start()

  // 元 Event と元 Delivery を succeeded にしておく
  let assert Ok([orig_delivery]) =
    storage.call_accept(store, original_event(), ["audit"], 1000, ["d-orig"])
  let assert Ok([claimed_orig]) = storage.call_claim_due(store, 1000, 10)
  let assert Ok(1) =
    storage.call_mark_success(
      store,
      orig_delivery.id,
      1,
      1500,
      claimed_orig.updated_at,
    )

  let assert Ok(replayed) =
    replay.execute(
      replay_cfg,
      store,
      "evt-orig",
      5000,
      "2026-02-02T00:00:00.000Z",
      "evt-replayed",
    )
  assert list.length(replayed.deliveries) == 1
  let assert Ok([claimed]) = storage.call_claim_due(store, 5000, 10)
  assert claimed.event_id == "evt-replayed"

  dispatcher.process_one(
    full_config,
    store,
    metrics_actor,
    fn(outgoing) {
      let assert delivery.HttpOutgoing(headers:, body:, ..) = outgoing
      let assert Ok(event_id) = list.key_find(headers, "x-event-id")
      assert event_id == "evt-replayed"
      let assert Ok(idem) = list.key_find(headers, "idempotency-key")
      assert idem == "evt-replayed"
      assert string.contains(body, "\"id\":\"evt-replayed\"")
      assert string.contains(body, "\"replayed_from\":\"evt-orig\"")
      delivery.Status(200, None)
    },
    claimed,
  )
  process.sleep(20)

  let assert Ok(0) = storage.call_pending_count(store)
  let assert Ok([new_delivery]) =
    storage.call_list_event_deliveries(store, "evt-replayed")
  assert new_delivery.status == storage.Succeeded
  let assert Ok(snapshot) = metrics.snapshot(metrics_actor)
  assert snapshot.deliveries_success == 1
}

// ---- #35: replay は現行 transform を適用して payload snapshot を作る ----

fn replay_transform_toml(transform_block: String) -> String {
  "
[storage]
path = \":memory:\"

[[sources]]
name = \"internal\"

[[destinations]]
name = \"ci\"
url = \"http://127.0.0.1:9/ci\"

[[routes]]
name = \"mapped\"
source = \"internal\"
event = \"ping\"
destinations = [\"ci\"]

[routes.transform]
" <> transform_block
}

pub fn replay_applies_current_transform_and_keeps_events_intact_test() {
  let assert Ok(store) = storage.start(":memory:")
  let original = original_event()
  let assert Ok([orig_delivery]) =
    storage.call_accept(store, original, ["ci"], 1000, ["d-orig"])
  let assert Ok([claimed_orig]) = storage.call_claim_due(store, 1000, 10)
  let assert Ok(1) =
    storage.call_mark_success(
      store,
      orig_delivery.id,
      1,
      1500,
      claimed_orig.updated_at,
    )

  let text =
    replay_transform_toml(
      "rename.\"n\" = \"n_mapped\"\nset.\"channel\" = \"replay\"\ntype = \"ping.replayed\"\n",
    )
  let assert Ok(replay_cfg) = config.parse_replay(text)
  let assert Ok(replayed) =
    replay.execute(
      replay_cfg,
      store,
      "evt-orig",
      5000,
      "2026-02-02T00:00:00.000Z",
      "evt-replay-transform",
    )
  assert list.map(replayed.deliveries, fn(d) { d.destination }) == ["ci"]
  let assert [delivery] = replayed.deliveries
  let assert Some(payload) = delivery.payload
  let assert Ok(envelope) = event.parse_json(payload)
  assert event.get_path(envelope, "type") == Ok(event.String("ping.replayed"))
  assert event.get_path(envelope, "data.n_mapped") == Ok(event.Int(1))
  assert event.get_path(envelope, "data.n") == Error(Nil)
  assert event.get_path(envelope, "data.channel") == Ok(event.String("replay"))
  assert event.get_path(envelope, "metadata.replayed_from")
    == Ok(event.String("evt-orig"))

  // 保存される replay Event 自体は変換前の data を保持する
  let assert Ok(stored_new) =
    storage.call_get_event(store, "evt-replay-transform")
  assert event.get_path(stored_new.data, "n") == Ok(event.Int(1))
  assert event.get_path(stored_new.data, "n_mapped") == Error(Nil)
  assert stored_new.event_type == "ping"
  // 元 Event は変更されない
  let assert Ok(stored_orig) = storage.call_get_event(store, "evt-orig")
  assert event.equal(stored_orig.data, original.data)

  // 新 Delivery を claim すると transform 済み payload が付いている
  let assert Ok([pending_new]) = storage.call_claim_due(store, 5000, 10)
  assert pending_new.event_id == "evt-replay-transform"
  assert pending_new.payload == Some(payload)
}

/// replay で保存した新 Event にも envelope snapshot が入り、payload/metadata
/// 列が壊れても配送本文は保存済み envelope を返す。
pub fn execute_stores_envelope_snapshot_for_replay_event_test() {
  let path = "tmp/vectum-replay-envelope-test.db"
  let _ = simplifile.create_directory("tmp")
  remove_db(path)

  let assert Ok(setup) = storage.connect(path)
  let assert Ok(_) = storage.migrate(setup)
  let assert Ok(_) =
    storage.accept(setup, original_event(), ["ci"], 1000, ["d-orig-env"])
  let assert Ok(_) = sqlight.close(setup)

  let assert Ok(store) = storage.start(path)
  let cfg =
    replay_config(["internal"], [
      make_route("all", "internal", "*", ["ci"], []),
    ])
  let assert Ok(replayed) =
    replay.execute(
      cfg,
      store,
      "evt-orig",
      5000,
      "2026-02-02T00:00:00.000Z",
      "evt-replay-env",
    )

  // 保存後に payload/metadata 列を壊しても、envelope snapshot で配送できる。
  let assert Ok(conn) = storage.connect(path)
  let assert Ok(Nil) =
    sqlight.exec(
      "update events
       set payload = '{broken', metadata = '{broken'
       where id = 'evt-replay-env'",
      conn,
    )
  let assert Ok(_) = sqlight.close(conn)

  let assert Ok(body) = storage.call_get_event_body(store, "evt-replay-env")
  assert body == event.envelope_string(replayed.event)
  let assert Ok(store_pid) = process.subject_owner(store.subject)
  process.unlink(store_pid)
  process.kill(store_pid)
  remove_db(path)
}

pub fn replay_transform_failure_leaves_no_writes_test() {
  let assert Ok(store) = storage.start(":memory:")
  let original = original_event()
  let assert Ok([orig_delivery]) =
    storage.call_accept(store, original, ["ci"], 1000, ["d-orig"])
  let assert Ok([claimed_orig]) = storage.call_claim_due(store, 1000, 10)
  let assert Ok(1) =
    storage.call_mark_success(
      store,
      orig_delivery.id,
      1,
      1500,
      claimed_orig.updated_at,
    )

  // nested は既に存在するため rename の target collision になる
  let text = replay_transform_toml("rename.\"n\" = \"nested\"\n")
  let assert Ok(replay_cfg) = config.parse_replay(text)
  let assert Error(replay.TransformFailed("evt-orig", detail)) =
    replay.execute(replay_cfg, store, "evt-orig", 5000, "t", "evt-replay-fail")
  assert string.contains(detail, "transform target path already exists: nested")
  assert string.contains(
    replay.error_message(replay.TransformFailed("evt-orig", detail)),
    "replay aborted without changes",
  )

  let assert Ok(events) = storage.call_list_events(store, None, None, 10)
  assert list.length(events) == 1
  let assert Ok(0) = storage.call_pending_count(store)
}

const adapter_replay_toml = "
[storage]
path = \":memory:\"

[[sources]]
name = \"mqtt-bus\"
type = \"mqtt\"
broker = \"mqtts://broker.internal:8883\"
topic = \"sensors/#\"
qos = 1
username = \"alice\"
password_env = \"MISSING_REPLAY_MQTT_PASSWORD\"
type_from_json = \"type\"

[[sources]]
name = \"nats-bus\"
type = \"nats\"
broker = \"tls://broker.internal:4222\"
subject = \"events.>\"
token_env = \"MISSING_REPLAY_NATS_TOKEN\"
type_from_json = \"type\"

[[destinations]]
name = \"mqtt-out\"
type = \"mqtt\"
broker = \"mqtts://broker.internal:8883\"
topic = \"out/events\"
qos = 1
username = \"alice\"
password_env = \"MISSING_REPLAY_DST_MQTT_PASSWORD\"

[[destinations]]
name = \"nats-out\"
type = \"nats\"
broker = \"tls://broker.internal:4222\"
subject = \"out.events\"
token_env = \"MISSING_REPLAY_DST_NATS_TOKEN\"

[[routes]]
name = \"mqtt-reading\"
source = \"mqtt-bus\"
event = \"reading\"
destinations = [\"nats-out\"]

[[routes.filters]]
path = \"metadata.mqtt.topic\"
op = \"eq\"
value = \"sensors/temp\"

[routes.transform]
set.\"channel\" = \"replayed\"
"

pub fn replay_adapter_sourced_event_uses_secret_free_loader_test() {
  // parse_replay must load NATS/MQTT adapter configs without resolving the
  // source/destination env secrets, and replay must preserve adapter metadata.
  let assert Ok(replay_cfg) = config.parse_replay(adapter_replay_toml)
  assert replay_cfg.sources == ["mqtt-bus", "nats-bus"]
  assert replay_cfg.destinations == ["mqtt-out", "nats-out"]

  let original =
    event.Event(
      id: "evt-mqtt-orig",
      source: "mqtt-bus",
      event_type: "reading",
      timestamp: "2026-01-01T00:00:00.000Z",
      data: event.Object(dict.from_list([#("value", event.Int(42))])),
      metadata: dict.from_list([
        #("mqtt.topic", "sensors/temp"),
        #("mqtt.qos", "1"),
        #("mqtt.retain", "false"),
      ]),
    )
  let assert Ok(store) = storage.start(":memory:")
  let assert Ok([_orig_delivery]) =
    storage.call_accept(store, original, ["mqtt-out"], 1000, ["d-mqtt-orig"])

  let assert Ok(replayed) =
    replay.execute(
      replay_cfg,
      store,
      "evt-mqtt-orig",
      5000,
      "2026-02-02T00:00:00.000Z",
      "evt-mqtt-replayed",
    )
  assert replayed.event.source == "mqtt-bus"
  assert replayed.event.event_type == "reading"
  assert dict.get(replayed.event.metadata, "mqtt.topic") == Ok("sensors/temp")
  assert dict.get(replayed.event.metadata, "mqtt.qos") == Ok("1")
  assert dict.get(replayed.event.metadata, "replayed_from")
    == Ok("evt-mqtt-orig")
  assert list.map(replayed.deliveries, fn(d) { d.destination }) == ["nats-out"]
  let assert [delivery] = replayed.deliveries
  let assert Some(payload) = delivery.payload
  let assert Ok(envelope) = event.parse_json(payload)
  assert event.get_path(envelope, "source") == Ok(event.String("mqtt-bus"))
  assert event.get_path(envelope, "data.channel")
    == Ok(event.String("replayed"))
  assert event.get_path(envelope, "data.value") == Ok(event.Int(42))
  let assert Ok(event.Object(metadata_fields)) =
    event.get_path(envelope, "metadata")
  assert dict.get(metadata_fields, "mqtt.topic")
    == Ok(event.String("sensors/temp"))
  assert dict.get(metadata_fields, "replayed_from")
    == Ok(event.String("evt-mqtt-orig"))
}
