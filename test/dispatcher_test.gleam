import gleam/dict
import gleam/dynamic/decode
import gleam/erlang/process
import gleam/list
import gleam/option.{type Option, None, Some}
import gleam/otp/actor
import gleam/string
import simplifile
import sqlight
import vectum/clock
import vectum/config.{
  type Config, Config, HttpDestination, ServerConfig, StorageConfig,
}
import vectum/delivery
import vectum/registry

import vectum/dispatcher
import vectum/event.{type Event, Event}
import vectum/metrics
import vectum/retry.{Policy}
import vectum/shutdown
import vectum/storage

@external(erlang, "log_capture_ffi", "capture")
fn capture_output(body: fn() -> Nil) -> String

@external(erlang, "log_capture_ffi", "await_log")
fn await_log(pattern: String, timeout_ms: Int) -> Bool

@external(erlang, "vectum_ffi", "spawn_pending_started")
fn pending_spawn_started() -> Nil

@external(erlang, "vectum_ffi", "spawn_pending_finished")
fn pending_spawn_finished() -> Nil

@external(erlang, "vectum_ffi", "register_prune_worker")
fn register_prune_worker() -> Bool

@external(erlang, "vectum_ffi", "unregister_prune_worker")
fn unregister_prune_worker() -> Nil

@external(erlang, "runtime_ffi", "send_raw")
fn send_raw_reply(subject: process.Subject(a), message: b) -> Nil

fn base(timeout_ms: Int, destinations: List(config.Destination)) -> Config {
  Config(
    server: ServerConfig("127.0.0.1", 8080, 1024),
    storage: StorageConfig(":memory:"),
    sources: [],
    destinations:,
    routes: [],
    delivery: Policy(8, 1000, 60_000, timeout_ms, False),
    concurrency: 8,
    retention: storage.Retention(0, 0, 0),
    log: config.LogConfig(config.Info, False, 1024),
    warnings: [],
  )
}

fn dest(name: String, timeout_ms: option.Option(Int)) -> config.Destination {
  HttpDestination(
    name:,
    url: "http://127.0.0.1:9/events",
    timeout_ms:,
    hmac_secret: None,
    hmac_header: "X-Vectum-Signature",
    bearer_token: None,
  )
}

pub fn stale_after_uses_global_timeout_when_dest_omits_it_test() {
  // 既定 10s → ×2 = 20s
  assert dispatcher.stale_after_ms(base(10_000, [])) == 20_000
  assert dispatcher.stale_after_ms(base(10_000, [dest("a", None)])) == 20_000
}

pub fn stale_after_floors_at_ten_seconds_test() {
  // 3s ×2 = 6s だが最低 10s
  assert dispatcher.stale_after_ms(base(3000, [])) == 10_000
}

pub fn stale_after_uses_longest_destination_timeout_test() {
  // dest 60s が最長 → ×2 = 120s。短い dest や省略は無視
  let config =
    base(10_000, [dest("fast", Some(5000)), dest("slow", Some(60_000))])
  assert dispatcher.stale_after_ms(config) == 120_000
}

pub fn stale_thresholds_are_per_destination_and_floor_at_ten_seconds_test() {
  let config =
    base(10_000, [
      dest("fast", Some(5000)),
      dest("slow", Some(60_000)),
      dest("default", None),
    ])
  assert dispatcher.stale_thresholds(config)
    == [#("fast", 10_000), #("slow", 120_000), #("default", 20_000)]

  // 3s/4s ×2 = 6s/8s だが最低 10s
  let low = base(3000, [dest("tiny", None), dest("slower", Some(4000))])
  assert dispatcher.stale_thresholds(low)
    == [#("tiny", 10_000), #("slower", 10_000)]

  // Destination が無ければ閾値表も空(フォールバックのみ)
  assert dispatcher.stale_thresholds(base(3000, [])) == []
}

/// 同じ DB に fast/slow/削除済み destination の delivering が同居しても、
/// fast は遅い destination を待たずに自身の閾値で reaper される。
/// 削除済み destination は global stale_after_ms (slow の 120s) を使う。
pub fn reap_stale_uses_per_destination_thresholds_test() {
  let assert Ok(store) = storage.start(":memory:")
  let config =
    base(10_000, [dest("fast", Some(5000)), dest("slow", Some(60_000))])
  let assert Ok(_) =
    storage.call_accept(
      store,
      evt("evt-reap-dest"),
      ["fast", "slow", "removed"],
      1000,
      ["d-fast", "d-slow", "d-removed"],
    )
  // claim で updated_at = 1001。全行 delivering。
  let assert Ok(claimed) = storage.call_claim_due(store, 1000, 10)
  assert list.length(claimed) == 3

  // fast の閾値 10_000 ちょうど: fast だけ再キュー、slow と removed は残る
  let assert Ok(1) = dispatcher.reap_stale(store, config, 1001 + 10_000)
  let assert Ok(d_fast) = storage.call_get_delivery(store, "d-fast")
  let assert Ok(d_slow) = storage.call_get_delivery(store, "d-slow")
  let assert Ok(d_removed) = storage.call_get_delivery(store, "d-removed")
  assert d_fast.status == storage.Pending
  assert d_slow.status == storage.Delivering
  assert d_removed.status == storage.Delivering

  // slow の 120s (= fallback でもある) に達したら両方再キュー
  let assert Ok(2) = dispatcher.reap_stale(store, config, 1001 + 120_000)
  let assert Ok(d_slow2) = storage.call_get_delivery(store, "d-slow")
  let assert Ok(d_removed2) = storage.call_get_delivery(store, "d-removed")
  assert d_slow2.status == storage.Pending
  assert d_removed2.status == storage.Pending
}

/// config の timeout が変われば次の reaper 実行から新しい閾値が使われる。
pub fn reap_stale_reflects_updated_config_thresholds_test() {
  let assert Ok(store) = storage.start(":memory:")
  let config_short =
    base(10_000, [dest("reload", Some(5000)), dest("slow", Some(60_000))])
  let config_long =
    base(10_000, [
      dest("reload", Some(60_000)),
      dest("slow", Some(60_000)),
    ])
  let assert Ok(_) =
    storage.call_accept(store, evt("evt-reap-hot"), ["reload", "slow"], 1000, [
      "d-reload",
      "d-slow",
    ])
  let assert Ok(_) = storage.call_claim_due(store, 1000, 10)

  // 旧 config なら reload (閾値 10s) が stale、slow は残る
  let assert Ok(1) = dispatcher.reap_stale(store, config_short, 1001 + 10_000)
  let assert Ok(d_reload) = storage.call_get_delivery(store, "d-reload")
  assert d_reload.status == storage.Pending
  let assert Ok(d_slow) = storage.call_get_delivery(store, "d-slow")
  assert d_slow.status == storage.Delivering

  // 再度 claim して reload を delivering に戻す(updated_at = 11_002)
  let assert Ok(_) = storage.call_claim_due(store, 11_001, 10)
  // hot reload 後は reload の閾値も 120s に上がるため 10s では reaper されない
  let assert Ok(0) = dispatcher.reap_stale(store, config_long, 11_002 + 10_000)
  let assert Ok(d_reload2) = storage.call_get_delivery(store, "d-reload")
  assert d_reload2.status == storage.Delivering
  // 120s で両方再キュー(低速行も同じ 120s 閾値)
  let assert Ok(2) = dispatcher.reap_stale(store, config_long, 11_002 + 120_000)
  let assert Ok(d_reload3) = storage.call_get_delivery(store, "d-reload")
  let assert Ok(d_slow2) = storage.call_get_delivery(store, "d-slow")
  assert d_reload3.status == storage.Pending
  assert d_slow2.status == storage.Pending
}

// ---- concurrency 上限の検証 ----

const cap_toml = "
[storage]
path = \":memory:\"

[[sources]]
name = \"internal\"
type_from_json = \"type\"

[[destinations]]
name = \"a\"
url = \"http://127.0.0.1:9/a\"

[[destinations]]
name = \"b\"
url = \"http://127.0.0.1:9/b\"

[[destinations]]
name = \"c\"
url = \"http://127.0.0.1:9/c\"

[[destinations]]
name = \"d\"
url = \"http://127.0.0.1:9/d\"

[[routes]]
name = \"all\"
source = \"internal\"
event = \"*\"
destinations = [\"a\", \"b\", \"c\", \"d\"]

[delivery]
concurrency = 2
jitter = false
initial_backoff_ms = 1000
max_backoff_ms = 1000
"

fn slow_send(_outgoing: delivery.Outgoing) -> delivery.SendResult {
  process.sleep(150)
  delivery.Status(200, None)
}

pub fn tick_claims_only_free_capacity_test() {
  let baseline = shutdown.active_workers()
  let assert Ok(parsed) = config.parse_with(cap_toml, fn(_) { Error(Nil) })
  let assert Ok(store) = storage.start(":memory:")
  let assert Ok(m) = metrics.start()
  let ev =
    Event(
      id: "evt-cap",
      source: "internal",
      event_type: "ping",
      timestamp: clock.now_rfc3339(),
      data: event.Null,
      metadata: dict.new(),
    )
  let assert Ok([_, _, _, _]) =
    storage.call_accept(store, ev, ["a", "b", "c", "d"], clock.now_ms(), [
      "cap-1",
      "cap-2",
      "cap-3",
      "cap-4",
    ])

  // 1 回目: 空き枠 2 だけ claim する。spawn 予約は pending_spawns を経て
  // ワーカー先頭の worker_started に引き継がれる(F5)ため、確定を待つ
  let assert Ok(2) = dispatcher.tick(parsed, store, m, slow_send)
  wait_until(fn() { shutdown.active_workers() == baseline + 2 }, 2000)
  assert shutdown.active_workers() == baseline + 2

  // 2 回目: 空き枠ゼロなので claim しない(ワーカーは増殖しない)
  let assert Ok(0) = dispatcher.tick(parsed, store, m, slow_send)
  assert shutdown.active_workers() == baseline + 2

  // 完了を待つと枠が解放され、残りが処理できる。
  // 予約はワーカー自身が行うため、解放待ちの前に枠の確保(+2)を待つ
  wait_until(fn() { shutdown.active_workers() == baseline }, 3000)
  let assert Ok(2) = dispatcher.tick(parsed, store, m, slow_send)
  wait_until(fn() { shutdown.active_workers() == baseline + 2 }, 3000)
  wait_until(fn() { shutdown.active_workers() == baseline }, 3000)
  let assert Ok(0) = storage.call_pending_count(store)
}

fn wait_until(cond: fn() -> Bool, timeout_ms: Int) -> Nil {
  case cond() || timeout_ms <= 0 {
    True -> Nil
    False -> {
      process.sleep(25)
      wait_until(cond, timeout_ms - 25)
    }
  }
}

/// ワーカーが panic しても枠は解放され、以降も claim を続けられること(#26)。
pub fn panicked_worker_releases_slot_test() {
  let baseline = shutdown.active_workers()
  let assert Ok(parsed) = config.parse_with(cap_toml, fn(_) { Error(Nil) })
  let assert Ok(store) = storage.start(":memory:")
  let assert Ok(m) = metrics.start()
  let ev =
    Event(
      id: "evt-panic",
      source: "internal",
      event_type: "ping",
      timestamp: clock.now_rfc3339(),
      data: event.Null,
      metadata: dict.new(),
    )
  let assert Ok([_, _, _]) =
    storage.call_accept(store, ev, ["a", "b", "c"], clock.now_ms(), [
      "panic-1", "panic-2", "panic-3",
    ])

  // send が panic するワーカーでも枠を解放する(guarded 実行)。
  // panic は即時なので +2 の瞬間は観測できない。枠が漏れた場合は
  // 直後の claim が 0 件になるか、最後まで baseline に戻らず assert が失敗する
  let pending_base = shutdown.pending_spawns()
  let assert Ok(2) =
    dispatcher.tick(parsed, store, m, fn(_outgoing) { panic as "boom" })

  // spawn 予約の払い出しと panic による枠解放を待つ。
  wait_until(
    fn() {
      shutdown.active_workers() == baseline
      && shutdown.pending_spawns() == pending_base
    },
    3000,
  )

  // 枠が戻っているため、残り 1 件を通常どおり処理できる
  let assert Ok(1) =
    dispatcher.tick(parsed, store, m, fn(_outgoing) {
      delivery.Status(200, None)
    })
  wait_until(
    fn() {
      case metrics.snapshot(m) {
        Ok(snap) -> snap.deliveries_success == 1
        Error(_) -> False
      }
    },
    3000,
  )
  wait_until(fn() { shutdown.active_workers() == baseline }, 3000)
  assert shutdown.active_workers() == baseline
}

fn evt(id: String) -> Event {
  Event(
    id:,
    source: "internal",
    event_type: "ping",
    timestamp: clock.now_rfc3339(),
    data: event.Null,
    metadata: dict.new(),
  )
}

/// #43: Dispatcher が死んでも in-flight ワーカーは道連れにせず、枠を返すこと。
/// 再起動後の Dispatcher 相当が空き枠で claim できること。
pub fn dispatcher_death_does_not_leak_slots_test() {
  let baseline = shutdown.active_workers()
  let assert Ok(parsed) = config.parse_with(cap_toml, fn(_) { Error(Nil) })
  let assert Ok(store) = storage.start(":memory:")
  let assert Ok(m) = metrics.start()
  let assert Ok([_, _]) =
    storage.call_accept(store, evt("evt-restart"), ["a", "b"], clock.now_ms(), [
      "rs-1", "rs-2",
    ])

  // Dispatcher 役の別プロセスが tick 直後に死ぬ想定。
  // 自プロセスと link しないよう unlinked で立てる。
  let dispatcher_pid =
    process.spawn_unlinked(fn() {
      let assert Ok(2) = dispatcher.tick(parsed, store, m, slow_send)
      process.sleep_forever()
    })
  wait_until(fn() { shutdown.active_workers() == baseline + 2 }, 2000)
  assert shutdown.active_workers() == baseline + 2
  process.kill(dispatcher_pid)

  // ワーカーは生き残り、完了時に枠を返す。漏れがあれば戻らない
  wait_until(fn() { shutdown.active_workers() == baseline }, 3000)
  assert shutdown.active_workers() == baseline
  let assert Ok(0) = storage.call_pending_count(store)

  // 再起動後の claim が空き枠で動くこと
  let assert Ok([_]) =
    storage.call_accept(store, evt("evt-restart-2"), ["c"], clock.now_ms(), [
      "rs-3",
    ])
  let assert Ok(1) =
    dispatcher.tick(parsed, store, m, fn(_outgoing) {
      delivery.Status(200, None)
    })
  // 予約はワーカー自身が行うため、解放待ちの前に枠の確保(+1)を待つ
  wait_until(fn() { shutdown.active_workers() == baseline + 1 }, 3000)
  wait_until(fn() { shutdown.active_workers() == baseline }, 3000)
  let assert Ok(0) = storage.call_pending_count(store)
}

/// #43: send 失敗(retry 応答)でも枠は解放され、集計は通常どおり付くこと。
pub fn failed_send_releases_slot_test() {
  let baseline = shutdown.active_workers()
  let assert Ok(parsed) = config.parse_with(cap_toml, fn(_) { Error(Nil) })
  let assert Ok(store) = storage.start(":memory:")
  let assert Ok(m) = metrics.start()
  let assert Ok([_]) =
    storage.call_accept(store, evt("evt-fail"), ["a"], clock.now_ms(), [
      "fail-1",
    ])

  let assert Ok(1) =
    dispatcher.tick(parsed, store, m, fn(_outgoing) {
      delivery.Status(500, None)
    })

  // retry 計上(mark_retry 完了)を確認し、その後に枠解放を待つ。
  // 解放されなければ baseline に戻らず最終 assert が失敗する
  wait_until(
    fn() {
      case metrics.snapshot(m) {
        Ok(snap) -> snap.deliveries_retry == 1
        Error(_) -> False
      }
    },
    3000,
  )
  wait_until(fn() { shutdown.active_workers() == baseline }, 3000)
  assert shutdown.active_workers() == baseline

  // retry 予定として残り、未到来のためすぐには再 claim されない
  let assert Ok(1) = storage.call_pending_count(store)
  let assert Ok([]) = storage.call_claim_due(store, clock.now_ms(), 10)
  let assert Ok(snap) = metrics.snapshot(m)
  assert snap.deliveries_retry == 1
}

/// #44: Storage 無応答でも tick は Error を返すだけで呼出側は死なず、
/// 復旧後の Store で claim を再開できること。
pub fn storage_outage_tick_fails_safe_and_resumes_test() {
  let baseline = shutdown.active_workers()
  let assert Ok(parsed) = config.parse_with(cap_toml, fn(_) { Error(Nil) })
  let assert Ok(store) = storage.start(":memory:")
  let assert Ok(m) = metrics.start()
  let assert Ok([_]) =
    storage.call_accept(store, evt("evt-outage"), ["a"], clock.now_ms(), [
      "out-1",
    ])

  // Storage actor を殺す。自プロセスとの link を先に外す。
  let assert Ok(pid) = process.subject_owner(store.subject)
  process.unlink(pid)
  process.kill(pid)
  wait_until(fn() { process.is_alive(pid) == False }, 2000)
  assert process.is_alive(pid) == False

  // 死んだ Store への tick / 呼び出しは Error を返すだけで panic しない
  let assert Error(_) = dispatcher.tick(parsed, store, m, slow_send)
  assert shutdown.active_workers() == baseline
  let assert Error(_) = storage.call_ping(store)

  // 復旧後の Store では claim が再開できること
  let assert Ok(recovered) = storage.start(":memory:")
  let assert Ok([_]) =
    storage.call_accept(recovered, evt("evt-outage-2"), ["b"], clock.now_ms(), [
      "out-2",
    ])
  let assert Ok(1) =
    dispatcher.tick(parsed, recovered, m, fn(_outgoing) {
      delivery.Status(200, None)
    })
  // 予約はワーカー自身が行うため、解放待ちの前に枠の確保(+1)を待つ
  wait_until(fn() { shutdown.active_workers() == baseline + 1 }, 3000)
  wait_until(fn() { shutdown.active_workers() == baseline }, 3000)
  let assert Ok(0) = storage.call_pending_count(recovered)
}

/// #44: registry は死んだ参照を返さず、再起動後の参照に追従すること。
pub fn registry_does_not_reuse_dead_subjects_test() {
  let assert Ok(store) = storage.start(":memory:")
  let assert Ok(m) = metrics.start()
  registry.put_store(store)
  registry.put_metrics(m)
  let assert Ok(_) = registry.get_store_alive()
  let assert Ok(_) = registry.get_metrics_alive()

  let assert Ok(pid) = process.subject_owner(store.subject)
  process.unlink(pid)
  process.kill(pid)
  wait_until(
    fn() {
      case registry.get_store_alive() {
        Ok(_) -> False
        Error(_) -> True
      }
    },
    2000,
  )
  let assert Error(Nil) = registry.get_store_alive()
  // Metrics は生きているためそのまま使える
  let assert Ok(_) = registry.get_metrics_alive()

  // 復旧後の参照を登録すれば追従する
  let assert Ok(recovered) = storage.start(":memory:")
  registry.put_store(recovered)
  let assert Ok(live) = registry.get_store_alive()
  let assert Ok(_) = storage.call_ping(live)
}

/// #44: Metrics 死でも snapshot は Error を返し、呼出側は落ちないこと。
/// (/metrics ハンドラはこの Error を 503 に変換する)
pub fn dead_metrics_snapshot_returns_error_test() {
  let assert Ok(m) = metrics.start()
  let assert Ok(_) = metrics.snapshot(m)
  let assert Ok(pid) = process.subject_owner(m.subject)
  process.unlink(pid)
  process.kill(pid)
  wait_until(fn() { process.is_alive(pid) == False }, 2000)
  let assert Error(Nil) = metrics.snapshot(m)
}

// --- #30: 自動 retention の実行 gate(純関数) ---

/// dispatcher の retention_interval_ms と同じ値。
const retention_interval_ms = 3_600_000

pub fn prune_due_requires_configured_retention_test() {
  // 未設定(全 0)なら時間が経っても実行しない
  assert dispatcher.prune_due(storage.Retention(0, 0, 0), 1000, 0) == False
  assert dispatcher.prune_due(
      storage.Retention(0, 0, 0),
      retention_interval_ms * 100,
      0,
    )
    == False
  // いずれか 1 つでも > 0 なら有効
  assert dispatcher.prune_due(
      storage.Retention(1, 0, 0),
      retention_interval_ms,
      0,
    )
    == True
  assert dispatcher.prune_due(
      storage.Retention(0, 0, 30),
      retention_interval_ms,
      0,
    )
    == True
}

pub fn prune_due_respects_interval_test() {
  let retention = storage.Retention(7, 0, 0)
  // 前回実行から 1 時間未満なら実行しない
  assert dispatcher.prune_due(retention, retention_interval_ms - 1, 0) == False
  assert dispatcher.prune_due(retention, 1000, 1000) == False
  // ちょうど 1 時間で実行
  assert dispatcher.prune_due(retention, retention_interval_ms, 0) == True
  assert dispatcher.prune_due(retention, retention_interval_ms + 60_000, 0)
    == True
}

// --- #80: dispatcher 起動直後の自動 prune 統合テスト ---

fn remove_db(path: String) -> Nil {
  let _ = simplifile.delete(path)
  let _ = simplifile.delete(path <> "-wal")
  let _ = simplifile.delete(path <> "-shm")
  let _ = simplifile.delete(path <> "-journal")
  Nil
}

fn retention_dispatch_cfg(path: String) -> Config {
  let toml = "
[storage]
path = \"" <> path <> "\"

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

[retention]
succeeded_days = 1
dead_letter_days = 1
events_days = 1
"
  let assert Ok(parsed) = config.parse_with(toml, fn(_) { Error(Nil) })
  parsed
}

fn seed_retention_row(
  conn: sqlight.Connection,
  event_id: String,
  delivery_id: String,
  status: String,
  at_ms: Int,
) -> Nil {
  let assert Ok(_) =
    sqlight.query(
      "insert into events
       (id, source, event_type, timestamp, received_at, payload, metadata)
       values (?, 'internal', 'ping', '2026-01-01T00:00:00.000Z', ?, '{}', '{}')",
      on: conn,
      with: [sqlight.text(event_id), sqlight.int(at_ms)],
      expecting: decode.success(Nil),
    )
  let assert Ok(_) =
    sqlight.query(
      "insert into deliveries
       (id, event_id, destination, status, attempts, next_attempt_at,
        last_attempt_at, last_error, created_at, updated_at)
       values (?, ?, 'audit', ?, 0, 0, null, null, ?, ?)",
      on: conn,
      with: [
        sqlight.text(delivery_id),
        sqlight.text(event_id),
        sqlight.text(status),
        sqlight.int(at_ms),
        sqlight.int(at_ms),
      ],
      expecting: decode.success(Nil),
    )
  Nil
}

/// #80: dispatcher は起動から 1 時間待たず最初の tick で prune を実行し、
/// 期限切れ terminal 行だけ削除して delivering を保護する。ログ
/// `retention_pruned` とメトリクスも更新される。実削除は非同期・
/// 分割バッチだが、テストでは小さな seed を完走させて観測する。
pub fn dispatcher_prunes_on_startup_and_records_logs_and_metrics_test() {
  let path = "tmp/vectum-retention-dispatch-test.db"
  let _ = simplifile.create_directory("tmp")
  remove_db(path)
  let now = clock.now_ms()
  let old = now - 2 * 86_400_000

  let assert Ok(conn) = storage.connect(path)
  let assert Ok(_) = storage.migrate(conn)
  seed_retention_row(conn, "e-succ-old", "d-succ-old", "succeeded", old)
  seed_retention_row(conn, "e-dead-old", "d-dead-old", "dead_letter", old)
  seed_retention_row(conn, "e-deliv-old", "d-deliv-old", "delivering", old)
  let assert Ok(_) =
    sqlight.query(
      "insert into events
       (id, source, event_type, timestamp, received_at, payload, metadata)
       values ('e-orphan-old', 'internal', 'ping', '2026-01-01T00:00:00.000Z', ?, '{}', '{}')",
      on: conn,
      with: [sqlight.int(old)],
      expecting: decode.success(Nil),
    )
  let assert Ok(_) = sqlight.close(conn)

  let parsed = retention_dispatch_cfg(path)
  let assert Ok(store) = storage.start(path)
  let assert Ok(m) = metrics.start()
  registry.put_store(store)
  registry.put_metrics(m)

  let logs =
    capture_output(fn() {
      let assert Ok(actor.Started(pid:, ..)) =
        dispatcher.start_supervised(parsed, fn(_outgoing) {
          delivery.Status(200, None)
        })
      wait_until(
        fn() {
          case metrics.snapshot(m) {
            Ok(snap) ->
              snap.retention_deleted_deliveries >= 2
              && snap.retention_deleted_events >= 3
            Error(_) -> False
          }
        },
        4000,
      )
      process.unlink(pid)
      process.kill(pid)
      Nil
    })

  assert string.contains(logs, "retention_pruned")
  assert !string.contains(logs, "retention_prune_failed")
  let assert Ok(snap) = metrics.snapshot(m)
  assert snap.retention_deleted_deliveries == 2
  assert snap.retention_deleted_events == 3

  // 期限切れ terminal 行と孤児 Event は消え、delivering とその Event は残る
  let assert Ok(dead) = storage.call_list_dead(store)
  assert dead == []
  let assert Ok(delivering) =
    storage.call_list_deliveries(store, Some(storage.Delivering), None, 10)
  assert list.map(delivering, fn(d) { d.id }) == ["d-deliv-old"]
  let assert Ok(events) = storage.call_list_events(store, None, None, 10)
  let event_ids = list.map(events, fn(e) { e.id })
  assert event_ids == ["e-deliv-old"]

  // テストが起動した actor と一時 DB を後始末する。
  let assert Ok(store_pid) = process.subject_owner(store.subject)
  process.unlink(store_pid)
  process.kill(store_pid)
  let assert Ok(m_pid) = process.subject_owner(m.subject)
  process.unlink(m_pid)
  process.kill(m_pid)
  remove_db(path)
}

// ---------------------------------------------------------------------------
// Prune lifecycle / task tracking / shutdown / capacity regressions
// ---------------------------------------------------------------------------

type SavedRegistry {
  SavedRegistry(
    store: Result(storage.Store, Nil),
    metrics: Result(metrics.Metrics, Nil),
  )
}

fn save_registry() -> SavedRegistry {
  SavedRegistry(store: registry.get_store(), metrics: registry.get_metrics())
}

fn restore_registry(saved: SavedRegistry) -> Nil {
  case saved.store {
    Ok(store) -> registry.put_store(store)
    Error(_) -> Nil
  }
  case saved.metrics {
    Ok(m) -> registry.put_metrics(m)
    Error(_) -> Nil
  }
  Nil
}

fn save_shutdown() -> Bool {
  let saved = shutdown.is_shutting_down()
  shutdown.set_shutting_down(False)
  saved
}

fn restore_shutdown(saved: Bool) -> Nil {
  shutdown.set_shutting_down(saved)
}

fn fast_send(_outgoing: delivery.Outgoing) -> delivery.SendResult {
  delivery.Status(200, None)
}

fn kill_actor_pid(pid: process.Pid) -> Nil {
  process.unlink(pid)
  process.kill(pid)
  Nil
}

fn kill_actor_subject(subject: process.Subject(a)) -> Nil {
  case process.subject_owner(subject) {
    Ok(pid) -> kill_actor_pid(pid)
    Error(_) -> Nil
  }
  Nil
}

type ClaimBehavior {
  ClaimSucceeds
  ClaimFailsFirst(reason: String)
}

type FakeStoreHandle {
  FakeStoreHandle(
    store: storage.Store,
    pid: process.Pid,
    batches: process.Subject(
      process.Subject(Result(storage.PruneBatchOutcome, sqlight.Error)),
    ),
  )
}

/// fake Store の subject は専用プロセスが所有する。ClaimDue/ReapStale は
/// 自動応答し、PruneBatch の reply subject だけを batches channel へ転送する。
/// これによりテストプロセスのメールボックスへ storage メッセージが直接
/// 届かず、in-flight RPC が後から送っても共有 EUnit プロセスを汚さない。
fn start_fake_store(claim_behavior: ClaimBehavior) -> FakeStoreHandle {
  let ready: process.Subject(process.Subject(storage.Message)) =
    process.new_subject()
  let batches: process.Subject(
    process.Subject(Result(storage.PruneBatchOutcome, sqlight.Error)),
  ) = process.new_subject()
  let pid =
    process.spawn_unlinked(fn() {
      let subject: process.Subject(storage.Message) = process.new_subject()
      process.send(ready, subject)
      fake_store_loop(subject, batches, claim_behavior, False)
    })
  let assert Ok(subject) = process.receive(ready, 1000)
  FakeStoreHandle(store: storage.Store(subject), pid:, batches:)
}

fn fake_store_loop(
  subject: process.Subject(storage.Message),
  batches: process.Subject(
    process.Subject(Result(storage.PruneBatchOutcome, sqlight.Error)),
  ),
  claim_behavior: ClaimBehavior,
  claim_failed: Bool,
) -> Nil {
  case process.receive_forever(subject) {
    storage.ClaimDue(reply:, ..) -> {
      let #(claim_failed, result): #(
        Bool,
        Result(List(storage.Delivery), sqlight.Error),
      ) = case claim_behavior, claim_failed {
        ClaimFailsFirst(reason), False -> #(
          True,
          Error(sqlight.SqlightError(sqlight.GenericError, reason, -1)),
        )
        _, _ -> #(claim_failed, Ok([]))
      }
      process.send(reply, result)
      fake_store_loop(subject, batches, claim_behavior, claim_failed)
    }
    storage.ReapStale(reply:, ..) -> {
      process.send(reply, Ok(0))
      fake_store_loop(subject, batches, claim_behavior, claim_failed)
    }
    storage.ReapStaleWithThresholds(reply:, ..) -> {
      process.send(reply, Ok(0))
      fake_store_loop(subject, batches, claim_behavior, claim_failed)
    }
    storage.PruneBatch(reply:, ..) -> {
      process.send(batches, reply)
      fake_store_loop(subject, batches, claim_behavior, claim_failed)
    }
    _ -> panic as "unexpected storage message in fake store"
  }
}

fn stop_fake_store(handle: FakeStoreHandle) -> Nil {
  kill_actor_pid(handle.pid)
  wait_until(fn() { !process.is_alive(handle.pid) }, 2000)
  drain_batch_messages(handle.batches)
  Nil
}

fn drain_batch_messages(
  batches: process.Subject(
    process.Subject(Result(storage.PruneBatchOutcome, sqlight.Error)),
  ),
) -> Nil {
  case process.receive(batches, 0) {
    Ok(_) -> drain_batch_messages(batches)
    Error(_) -> Nil
  }
}

/// batches channel に転送された PruneBatch reply subject を待つ。
fn await_prune_batch_reply(
  batches: process.Subject(
    process.Subject(Result(storage.PruneBatchOutcome, sqlight.Error)),
  ),
  timeout_ms: Int,
) -> process.Subject(Result(storage.PruneBatchOutcome, sqlight.Error)) {
  case process.receive(batches, timeout_ms) {
    Ok(reply) -> reply
    Error(_) -> panic as "timed out waiting for prune batch"
  }
}

/// deadline まで batches channel に PruneBatch が来ないことを確認する。
fn drain_without_prune(
  batches: process.Subject(
    process.Subject(Result(storage.PruneBatchOutcome, sqlight.Error)),
  ),
  deadline_ms: Int,
) -> Bool {
  let remaining = deadline_ms - clock.now_ms()
  case remaining <= 0 {
    True -> True
    False ->
      case process.receive(batches, remaining) {
        Ok(_) -> False
        Error(_) -> True
      }
  }
}

fn register_prune_in_child() -> Bool {
  let reply = process.new_subject()
  let _ =
    process.spawn_unlinked(fn() {
      let registered = register_prune_worker()
      case registered {
        True -> unregister_prune_worker()
        False -> Nil
      }
      process.send(reply, registered)
      Nil
    })
  process.receive(reply, 2000) == Ok(True)
}

/// prune worker の登録名は単一実行を保証し、プロセス終了で自動解放される。
pub fn prune_worker_registration_rejects_second_and_releases_on_exit_test() {
  let ready = process.new_subject()
  let release = process.new_subject()
  let holder =
    process.spawn_unlinked(fn() {
      let registered = register_prune_worker()
      process.send(ready, registered)
      let _ = process.receive(release, 5000)
      Nil
    })
  let assert Ok(True) = process.receive(ready, 2000)
  assert register_prune_in_child() == False
  assert process.is_alive(holder)
  process.kill(holder)
  wait_until(fn() { !process.is_alive(holder) }, 2000)
  wait_until(fn() { register_prune_in_child() }, 2000)
  assert register_prune_in_child() == True
}

/// dispatcher 再起動で旧 prune worker が継続中でも二重起動せず、旧 worker は
/// そのまま完了して active_tasks を解放する。
pub fn prune_worker_singleton_survives_dispatcher_restart_test() {
  let saved_registry = save_registry()
  let saved_shutdown = save_shutdown()
  let baseline = shutdown.active_tasks()
  let fake = start_fake_store(ClaimSucceeds)
  let assert Ok(m) = metrics.start()
  registry.put_store(fake.store)
  registry.put_metrics(m)
  let cfg = retention_dispatch_cfg(":memory:")

  let logs =
    capture_output(fn() {
      let assert Ok(actor.Started(pid1, ..)) =
        dispatcher.start_supervised(cfg, fast_send)
      let reply1 = await_prune_batch_reply(fake.batches, 4000)
      assert shutdown.active_tasks() == baseline + 1
      wait_until(
        fn() {
          case metrics.snapshot(m) {
            Ok(snap) -> snap.retention_prune_in_flight == 1
            Error(_) -> False
          }
        },
        2000,
      )
      kill_actor_pid(pid1)
      wait_until(fn() { !process.is_alive(pid1) }, 2000)

      // 再起動後: 旧 worker が登録名を保持しているため新 worker は重複起動しない
      let assert Ok(actor.Started(pid2, ..)) =
        dispatcher.start_supervised(cfg, fast_send)
      assert drain_without_prune(fake.batches, clock.now_ms() + 700)
      assert shutdown.active_tasks() == baseline + 1
      assert register_prune_in_child() == False

      // 旧 worker にバッチ完了を返すと旧 worker が完了し枠を解放する
      process.send(
        reply1,
        Ok(storage.PruneBatchOutcome(
          counts: storage.PruneCounts(succeeded: 1, dead_letter: 0, events: 0),
          more: False,
        )),
      )
      wait_until(fn() { shutdown.active_tasks() == baseline }, 3000)
      assert shutdown.active_tasks() == baseline
      wait_until(fn() { register_prune_in_child() }, 3000)
      assert register_prune_in_child() == True
      wait_until(
        fn() {
          case metrics.snapshot(m) {
            Ok(snap) -> snap.retention_prune_in_flight == 0
            Error(_) -> False
          }
        },
        2000,
      )
      kill_actor_pid(pid2)
      wait_until(fn() { !process.is_alive(pid2) }, 2000)
      stop_fake_store(fake)
      Nil
    })

  assert string.contains(logs, "retention_pruned")
  assert !string.contains(logs, "retention_prune_failed")
  let assert Ok(done_snap) = metrics.snapshot(m)
  assert done_snap.retention_prune_failures == 0
  assert done_snap.retention_prune_in_flight == 0
  kill_actor_subject(m.subject)
  restore_registry(saved_registry)
  restore_shutdown(saved_shutdown)
}

/// shutdown フラグが立つと prune はバッチ境界で中断し、部分件数ログと
/// コミット済み分のメトリクスを記録してタスク枠を解放する。
pub fn prune_stops_between_batches_when_shutting_down_test() {
  let saved_registry = save_registry()
  let saved_shutdown = save_shutdown()
  let baseline = shutdown.active_tasks()
  let fake = start_fake_store(ClaimSucceeds)
  let assert Ok(m) = metrics.start()
  registry.put_store(fake.store)
  registry.put_metrics(m)
  let cfg = retention_dispatch_cfg(":memory:")

  let logs =
    capture_output(fn() {
      let assert Ok(actor.Started(pid, ..)) =
        dispatcher.start_supervised(cfg, fast_send)
      let reply = await_prune_batch_reply(fake.batches, 4000)
      assert shutdown.active_tasks() == baseline + 1
      // 1 バッチ目が実行中に shutdown が開始された状況を作る。
      shutdown.set_shutting_down(True)
      process.send(
        reply,
        Ok(storage.PruneBatchOutcome(
          counts: storage.PruneCounts(succeeded: 2, dead_letter: 1, events: 1),
          more: True,
        )),
      )
      wait_until(fn() { shutdown.active_tasks() == baseline }, 3000)
      assert shutdown.active_tasks() == baseline
      wait_until(
        fn() {
          case metrics.snapshot(m) {
            Ok(snap) ->
              snap.retention_deleted_deliveries == 3
              && snap.retention_deleted_events == 1
              && snap.retention_prune_in_flight == 0
            Error(_) -> False
          }
        },
        3000,
      )
      // 中断後は次バッチを要求しない(shutdown 中なので tick も claim しない)
      assert drain_without_prune(fake.batches, clock.now_ms() + 300)
      kill_actor_pid(pid)
      wait_until(fn() { !process.is_alive(pid) }, 2000)
      stop_fake_store(fake)
      Nil
    })

  assert string.contains(logs, "retention_prune_interrupted")
  assert string.contains(logs, "\"succeeded\":\"2\"")
  assert string.contains(logs, "\"dead_letter\":\"1\"")
  assert string.contains(logs, "\"events\":\"1\"")
  assert !string.contains(logs, "retention_pruned")
  // shutdown による中断は失敗ではないため失敗カウンタは増えない。
  let assert Ok(interrupted_snap) = metrics.snapshot(m)
  assert interrupted_snap.retention_prune_failures == 0
  assert interrupted_snap.retention_prune_in_flight == 0
  kill_actor_subject(m.subject)
  restore_registry(saved_registry)
  restore_shutdown(saved_shutdown)
}

/// prune worker が panic しても task 枠と登録名を解放し、失敗ログを出して
/// dispatcher に PruneFailed を返す。
pub fn prune_worker_panic_releases_task_and_logs_failure_test() {
  let saved_registry = save_registry()
  let saved_shutdown = save_shutdown()
  let baseline = shutdown.active_tasks()
  let fake = start_fake_store(ClaimSucceeds)
  let assert Ok(m) = metrics.start()
  registry.put_store(fake.store)
  registry.put_metrics(m)
  let cfg = retention_dispatch_cfg(":memory:")

  let logs =
    capture_output(fn() {
      let assert Ok(actor.Started(pid, ..)) =
        dispatcher.start_supervised(cfg, fast_send)
      let reply = await_prune_batch_reply(fake.batches, 4000)
      assert shutdown.active_tasks() == baseline + 1
      wait_until(
        fn() {
          case metrics.snapshot(m) {
            Ok(snap) -> snap.retention_prune_in_flight == 1
            Error(_) -> False
          }
        },
        2000,
      )
      send_raw_reply(reply, "unexpected reply")
      wait_until(fn() { shutdown.active_tasks() == baseline }, 3000)
      assert shutdown.active_tasks() == baseline
      assert await_log("prune worker panicked", 2000)
      wait_until(
        fn() {
          case metrics.snapshot(m) {
            Ok(snap) ->
              snap.retention_prune_failures == 1
              && snap.retention_prune_in_flight == 0
            Error(_) -> False
          }
        },
        2000,
      )
      kill_actor_pid(pid)
      wait_until(fn() { !process.is_alive(pid) }, 2000)
      stop_fake_store(fake)
      Nil
    })

  assert string.contains(logs, "retention_prune_failed")
  assert string.contains(logs, "retention_prune_failed")
  assert string.contains(logs, "prune worker panicked")
  assert !string.contains(logs, "retention_pruned")
  let assert Ok(panic_snap) = metrics.snapshot(m)
  assert panic_snap.retention_prune_failures == 1
  assert panic_snap.retention_prune_in_flight == 0
  kill_actor_subject(m.subject)
  restore_registry(saved_registry)
  restore_shutdown(saved_shutdown)
}

/// 一時失敗後の再試行マーカーは 1 時間後ではなく 60 秒後に due になる。
pub fn prune_failure_schedules_retry_sooner_test() {
  let retention = storage.Retention(7, 0, 0)
  let now = 10_000_000
  let failed = dispatcher.retention_marker_after(dispatcher.PruneFailed, now)
  assert dispatcher.prune_due(
      retention,
      now + dispatcher.prune_retry_interval_ms - 1,
      failed,
    )
    == False
  assert dispatcher.prune_due(
      retention,
      now + dispatcher.prune_retry_interval_ms,
      failed,
    )
    == True
  let completed =
    dispatcher.retention_marker_after(dispatcher.PruneCompleted, now)
  assert dispatcher.prune_due(
      retention,
      now + retention_interval_ms - 1,
      completed,
    )
    == False
  assert dispatcher.prune_due(retention, now + retention_interval_ms, completed)
    == True
  let interrupted =
    dispatcher.retention_marker_after(dispatcher.PruneInterrupted, now)
  assert dispatcher.prune_due(
      retention,
      now + retention_interval_ms - 1,
      interrupted,
    )
    == False
  let skipped = dispatcher.retention_marker_after(dispatcher.PruneSkipped, now)
  assert dispatcher.prune_due(
      retention,
      now + retention_interval_ms - 1,
      skipped,
    )
    == False
}

/// shutdown 中は reaper を実行しない。
pub fn reap_due_is_disabled_during_shutdown_test() {
  assert dispatcher.reap_due(False, 10_000, 0) == True
  assert dispatcher.reap_due(False, 9999, 0) == False
  assert dispatcher.reap_due(True, 10_000, 0) == False
  assert dispatcher.reap_due(True, 100_000_000, 0) == False
}

/// 同時実行の空き枠計算は実行中 worker に加えて spawn 予約も差し引く。
pub fn tick_capacity_subtracts_pending_spawns_test() {
  let active_base = shutdown.active_workers()
  let pending_base = shutdown.pending_spawns()
  let assert Ok(parsed0) = config.parse_with(cap_toml, fn(_) { Error(Nil) })
  let parsed = Config(..parsed0, concurrency: active_base + pending_base + 2)
  let assert Ok(store) = storage.start(":memory:")
  let assert Ok(m) = metrics.start()
  let assert Ok([_, _]) =
    storage.call_accept(
      store,
      evt("evt-cap-pending"),
      ["a", "b"],
      clock.now_ms(),
      ["cap-p1", "cap-p2"],
    )

  pending_spawn_started()
  let first = dispatcher.tick(parsed, store, m, slow_send)
  pending_spawn_finished()
  assert first == Ok(1)
  wait_until(
    fn() {
      shutdown.active_workers() == active_base
      && shutdown.pending_spawns() == pending_base
    },
    3000,
  )
  let second = dispatcher.tick(parsed, store, m, fast_send)
  assert second == Ok(1)
  wait_until(
    fn() {
      shutdown.active_workers() == active_base
      && shutdown.pending_spawns() == pending_base
    },
    3000,
  )
  let assert Ok(0) = storage.call_pending_count(store)
}

/// claim tick の失敗が delivery_claim_failures_total に 1 回ずつ計上され、
/// 既存のログも維持されることを fake store で検証する。
pub fn dispatcher_claim_failure_increments_metric_test() {
  let saved_registry = save_registry()
  let saved_shutdown = save_shutdown()
  let fake = start_fake_store(ClaimFailsFirst("injected claim failure"))
  let assert Ok(m) = metrics.start()
  registry.put_store(fake.store)
  registry.put_metrics(m)
  let cfg = base(1000, [])

  let logs =
    capture_output(fn() {
      let assert Ok(actor.Started(pid, ..)) =
        dispatcher.start_supervised(cfg, fast_send)
      wait_until(
        fn() {
          case metrics.snapshot(m) {
            Ok(snap) ->
              snap.delivery_claim_failures >= 1
              && snap.delivery_reap_failures == 0
              && snap.retention_prune_failures == 0
            Error(_) -> False
          }
        },
        3000,
      )
      kill_actor_pid(pid)
      wait_until(fn() { !process.is_alive(pid) }, 2000)
      stop_fake_store(fake)
      Nil
    })

  assert string.contains(logs, "delivery_claim_failed")
  let assert Ok(snap) = metrics.snapshot(m)
  assert snap.delivery_claim_failures == 1
  assert snap.delivery_reap_failures == 0
  assert snap.retention_prune_failures == 0
  kill_actor_subject(m.subject)
  restore_registry(saved_registry)
  restore_shutdown(saved_shutdown)
}

/// reaper の storage 失敗が delivery_reap_failures_total に計上され、
/// 既存の reap_failed ログも維持されることを検証する。
pub fn reap_failure_increments_metric_and_preserves_log_test() {
  let assert Ok(store) = storage.start(":memory:")
  let assert Ok(store_pid) = process.subject_owner(store.subject)
  process.unlink(store_pid)
  process.kill(store_pid)
  wait_until(fn() { !process.is_alive(store_pid) }, 2000)
  let assert Ok(m) = metrics.start()
  let cfg = base(10_000, [])

  let logs =
    capture_output(fn() {
      dispatcher.reap_and_record(store, cfg, m, 100_000)
      Nil
    })

  assert string.contains(logs, "reap_failed")
  let assert Ok(snap) = metrics.snapshot(m)
  assert snap.delivery_reap_failures == 1
  assert snap.delivery_claim_failures == 0
  assert snap.retention_prune_failures == 0
  kill_actor_subject(m.subject)
}

/// prune の storage エラーは失敗カウンタを 1 回だけ増やし、in-flight gauge を
/// 0 に戻す。60 秒後の再試行まで数 tick 経過しても二重計上しない。
pub fn prune_storage_failure_increments_failure_metric_once_test() {
  let saved_registry = save_registry()
  let saved_shutdown = save_shutdown()
  let fake = start_fake_store(ClaimSucceeds)
  let assert Ok(m) = metrics.start()
  registry.put_store(fake.store)
  registry.put_metrics(m)
  let cfg = retention_dispatch_cfg(":memory:")

  let logs =
    capture_output(fn() {
      let assert Ok(actor.Started(pid, ..)) =
        dispatcher.start_supervised(cfg, fast_send)
      let reply = await_prune_batch_reply(fake.batches, 4000)
      wait_until(
        fn() {
          case metrics.snapshot(m) {
            Ok(snap) -> snap.retention_prune_in_flight == 1
            Error(_) -> False
          }
        },
        2000,
      )
      process.send(
        reply,
        Error(sqlight.SqlightError(
          sqlight.GenericError,
          "injected prune failure",
          -1,
        )),
      )
      wait_until(
        fn() {
          case metrics.snapshot(m) {
            Ok(snap) ->
              snap.retention_prune_failures == 1
              && snap.retention_prune_in_flight == 0
            Error(_) -> False
          }
        },
        3000,
      )
      process.sleep(350)
      let assert Ok(snap) = metrics.snapshot(m)
      assert snap.retention_prune_failures == 1
      assert snap.retention_prune_in_flight == 0
      kill_actor_pid(pid)
      wait_until(fn() { !process.is_alive(pid) }, 2000)
      stop_fake_store(fake)
      Nil
    })

  assert string.contains(logs, "retention_prune_failed")
  assert !string.contains(logs, "retention_pruned")
  let assert Ok(snap) = metrics.snapshot(m)
  assert snap.retention_prune_failures == 1
  assert snap.retention_prune_in_flight == 0
  kill_actor_subject(m.subject)
  restore_registry(saved_registry)
  restore_shutdown(saved_shutdown)
}

// ---- claim deadline tracking / hot reload / prune panic parity ----

pub fn claim_deadlines_follow_effective_timeouts_and_budget_test() {
  let cfg =
    base(10_000, [
      dest("fast", Some(5000)),
      dest("slow", Some(60_000)),
      dest("default", None),
    ])
  let now = 5000
  let expected_fast = storage.claim_deadline_at(now, 5000)
  let expected_slow = storage.claim_deadline_at(now, 60_000)
  let expected_default = storage.claim_deadline_at(now, 10_000)
  assert dispatcher.claim_deadlines(cfg, now)
    == [
      #("fast", expected_fast),
      #("slow", expected_slow),
      #("default", expected_default),
    ]
  assert dispatcher.claim_fallback_deadline(cfg, now)
    == storage.claim_deadline_at(now, 60_000)
}

/// 実 store を使い、dispatcher.tick が claim 時に config から計算した
/// 宛先別 deadline とフォールバックを storage へ渡すこと。
pub fn tick_passes_claim_deadlines_from_config_test() {
  let cfg = base(10_000, [dest("fast", Some(5000)), dest("slow", Some(60_000))])
  let assert Ok(m) = metrics.start()
  let ready: process.Subject(process.Subject(storage.Message)) =
    process.new_subject()
  let captured: process.Subject(#(Int, List(#(String, Int)), Option(Int))) =
    process.new_subject()
  let _ =
    process.spawn_unlinked(fn() {
      let subject: process.Subject(storage.Message) = process.new_subject()
      process.send(ready, subject)
      case process.receive(subject, 2000) {
        Ok(storage.ClaimDue(
          reply:,
          now_ms:,
          deadlines:,
          fallback_deadline_ms:,
          ..,
        )) -> {
          process.send(captured, #(now_ms, deadlines, fallback_deadline_ms))
          process.send(reply, Ok([]))
        }
        _ -> panic as "expected ClaimDue"
      }
      Nil
    })
  let assert Ok(subject) = process.receive(ready, 1000)
  let store = storage.Store(subject)
  let assert Ok(0) = dispatcher.tick(cfg, store, m, fast_send)
  let assert Ok(#(now_ms, deadlines, fallback_deadline_ms)) =
    process.receive(captured, 2000)
  assert deadlines == dispatcher.claim_deadlines(cfg, now_ms)
  assert fallback_deadline_ms
    == Some(dispatcher.claim_fallback_deadline(cfg, now_ms))
  kill_actor_subject(m.subject)
}

/// body 取得(最大 10s)+送信(timeout)+mark(最大 10s)の予算を claim 期限が
/// 覆うため、旧来の 10s 閾値を過ぎても live claim を reap しないこと。
pub fn claim_deadline_covers_slow_body_and_send_budget_test() {
  let assert Ok(store) = storage.start(":memory:")
  let cfg = base(10_000, [dest("slow", Some(5000))])
  let assert Ok(_) =
    storage.call_accept(store, evt("evt-slow-budget"), ["slow"], 1000, [
      "d-slow-budget",
    ])
  let t0 = 1000
  let assert Ok(_) =
    storage.call_claim_due_with_deadlines(
      store,
      t0,
      10,
      dispatcher.claim_deadlines(cfg, t0),
      dispatcher.claim_fallback_deadline(cfg, t0),
    )
  let deadline = storage.claim_deadline_at(t0, 5000)
  // 旧閾値 10s は過ぎ、body read 10s + send 5s も過ぎた時点でも期限前
  assert dispatcher.reap_stale(store, cfg, t0 + 10_000 + 5000) == Ok(0)
  assert dispatcher.reap_stale(store, cfg, deadline - 1) == Ok(0)
  assert dispatcher.reap_stale(store, cfg, deadline) == Ok(1)
  let assert Ok(row) = storage.call_get_delivery(store, "d-slow-budget")
  assert row.status == storage.Pending
  kill_actor_subject(store.subject)
}

/// hot reload で destination timeout が 60s → 1s に縮んでも、旧設定で
/// claim した live row は旧 claim 期限まで reap されないこと。
pub fn claim_deadline_survives_hot_reload_timeout_shrink_test() {
  let assert Ok(store) = storage.start(":memory:")
  let cfg_old = base(10_000, [dest("reload", Some(60_000))])
  let cfg_new = base(10_000, [dest("reload", Some(1000))])
  let assert Ok(_) =
    storage.call_accept(store, evt("evt-hot-deadline"), ["reload"], 1000, [
      "d-hot-deadline",
    ])
  let t0 = 1000
  let assert Ok(_) =
    storage.call_claim_due_with_deadlines(
      store,
      t0,
      10,
      dispatcher.claim_deadlines(cfg_old, t0),
      dispatcher.claim_fallback_deadline(cfg_old, t0),
    )
  let old_deadline = storage.claim_deadline_at(t0, 60_000)
  // 新 config の閾値(最低 10s)は過ぎているが旧 claim 期限前
  assert dispatcher.reap_stale(store, cfg_new, t0 + 10_000 + 10) == Ok(0)
  assert dispatcher.reap_stale(store, cfg_new, old_deadline - 1) == Ok(0)
  let assert Ok(d_row) = storage.call_get_delivery(store, "d-hot-deadline")
  assert d_row.status == storage.Delivering
  // 旧 claim 期限到達でようやく reap される
  assert dispatcher.reap_stale(store, cfg_new, old_deadline) == Ok(1)
  let assert Ok(d_reaped) = storage.call_get_delivery(store, "d-hot-deadline")
  assert d_reaped.status == storage.Pending
  kill_actor_subject(store.subject)
}

/// prune worker が 1 バッチ目を commit した後に 2 バッチ目で panic しても、
/// 1 バッチ目の削除メトリクスが保持され、失敗カウンタは 1 回だけ増えること。
pub fn prune_worker_panic_preserves_committed_batch_metrics_test() {
  let saved_registry = save_registry()
  let saved_shutdown = save_shutdown()
  let baseline = shutdown.active_tasks()
  let fake = start_fake_store(ClaimSucceeds)
  let assert Ok(m) = metrics.start()
  registry.put_store(fake.store)
  registry.put_metrics(m)
  let cfg = retention_dispatch_cfg(":memory:")

  let logs =
    capture_output(fn() {
      let assert Ok(actor.Started(pid, ..)) =
        dispatcher.start_supervised(cfg, fast_send)
      let first_reply = await_prune_batch_reply(fake.batches, 4000)
      process.send(
        first_reply,
        Ok(storage.PruneBatchOutcome(
          counts: storage.PruneCounts(succeeded: 2, dead_letter: 1, events: 1),
          more: True,
        )),
      )
      // 1 バッチ目分が即時計上され、次バッチの要求が来ることを待つ。
      let second_reply = await_prune_batch_reply(fake.batches, 4000)
      wait_until(
        fn() {
          case metrics.snapshot(m) {
            Ok(snap) ->
              snap.retention_deleted_deliveries == 3
              && snap.retention_deleted_events == 1
            Error(_) -> False
          }
        },
        2000,
      )
      send_raw_reply(second_reply, "unexpected reply")
      wait_until(fn() { shutdown.active_tasks() == baseline }, 3000)
      wait_until(
        fn() {
          case metrics.snapshot(m) {
            Ok(snap) ->
              snap.retention_prune_failures == 1
              && snap.retention_prune_in_flight == 0
            Error(_) -> False
          }
        },
        2000,
      )
      process.sleep(30)
      let assert Ok(snap) = metrics.snapshot(m)
      assert snap.retention_deleted_deliveries == 3
      assert snap.retention_deleted_events == 1
      assert snap.retention_prune_failures == 1
      assert snap.retention_prune_in_flight == 0
      kill_actor_pid(pid)
      wait_until(fn() { !process.is_alive(pid) }, 2000)
      stop_fake_store(fake)
      Nil
    })

  assert string.contains(logs, "retention_prune_failed")
  assert string.contains(logs, "prune worker panicked")
  assert !string.contains(logs, "retention_pruned")
  let assert Ok(snap) = metrics.snapshot(m)
  assert snap.retention_deleted_deliveries == 3
  assert snap.retention_deleted_events == 1
  assert snap.retention_prune_failures == 1
  kill_actor_subject(m.subject)
  restore_registry(saved_registry)
  restore_shutdown(saved_shutdown)
}

/// 1 バッチ目 commit 後の 2 バッチ目 SQL エラーでも、commit 済みメトリクスを
/// 二重計上せず、失敗カウンタだけを 1 回増やすこと。
pub fn prune_worker_error_after_committed_batch_counts_once_test() {
  let saved_registry = save_registry()
  let saved_shutdown = save_shutdown()
  let baseline = shutdown.active_tasks()
  let fake = start_fake_store(ClaimSucceeds)
  let assert Ok(m) = metrics.start()
  registry.put_store(fake.store)
  registry.put_metrics(m)
  let cfg = retention_dispatch_cfg(":memory:")

  let logs =
    capture_output(fn() {
      let assert Ok(actor.Started(pid, ..)) =
        dispatcher.start_supervised(cfg, fast_send)
      let first_reply = await_prune_batch_reply(fake.batches, 4000)
      process.send(
        first_reply,
        Ok(storage.PruneBatchOutcome(
          counts: storage.PruneCounts(succeeded: 2, dead_letter: 1, events: 1),
          more: True,
        )),
      )
      let second_reply = await_prune_batch_reply(fake.batches, 4000)
      process.send(
        second_reply,
        Error(sqlight.SqlightError(
          sqlight.GenericError,
          "injected second batch failure",
          -1,
        )),
      )
      wait_until(fn() { shutdown.active_tasks() == baseline }, 3000)
      wait_until(
        fn() {
          case metrics.snapshot(m) {
            Ok(snap) ->
              snap.retention_prune_failures == 1
              && snap.retention_prune_in_flight == 0
            Error(_) -> False
          }
        },
        2000,
      )
      process.sleep(50)
      let assert Ok(snap) = metrics.snapshot(m)
      assert snap.retention_deleted_deliveries == 3
      assert snap.retention_deleted_events == 1
      assert snap.retention_prune_failures == 1
      assert snap.retention_prune_in_flight == 0
      kill_actor_pid(pid)
      wait_until(fn() { !process.is_alive(pid) }, 2000)
      stop_fake_store(fake)
      Nil
    })

  assert string.contains(logs, "retention_prune_failed")
  assert !string.contains(logs, "retention_pruned")
  let assert Ok(snap) = metrics.snapshot(m)
  assert snap.retention_deleted_deliveries == 3
  assert snap.retention_deleted_events == 1
  assert snap.retention_prune_failures == 1
  kill_actor_subject(m.subject)
  restore_registry(saved_registry)
  restore_shutdown(saved_shutdown)
}
