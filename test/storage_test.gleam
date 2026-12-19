import gleam/dict
import gleam/dynamic/decode
import gleam/erlang/process
import gleam/int
import gleam/list
import gleam/option.{type Option, None, Some}
import gleam/string
import simplifile
import sqlight
import vectum/clock
import vectum/event
import vectum/storage

fn sample_event(id: String) -> event.Event {
  event.Event(
    id:,
    source: "github",
    event_type: "push",
    timestamp: "2026-01-01T00:00:00.000Z",
    data: event.Object(dict.from_list([#("ref", event.String("main"))])),
    metadata: dict.from_list([#("x-github-event", "push")]),
  )
}

fn with_db(run: fn(sqlight.Connection) -> a) -> a {
  let assert Ok(conn) = storage.connect(":memory:")
  let assert Ok(Nil) = storage.migrate(conn)
  run(conn)
}

pub fn accept_persists_event_and_deduped_deliveries_test() {
  use conn <- with_db
  let ev = sample_event("evt-1")
  let assert Ok(deliveries) =
    storage.accept(conn, ev, ["ci", "audit", "ci"], 1000, ["d1", "d2", "d3"])
  assert list.map(deliveries, fn(d) { d.destination }) == ["ci", "audit"]
  let assert Ok(loaded) = storage.get_event(conn, "evt-1")
  assert loaded.id == "evt-1"
  assert loaded.event_type == "push"
  let assert Ok(event.String("main")) = event.get_path(loaded.data, "ref")
  let assert Ok(2) = storage.count_pending(conn)
}

pub fn claim_due_marks_delivering_and_skips_future_test() {
  use conn <- with_db
  let ev = sample_event("evt-2")
  let assert Ok(_) =
    storage.accept(conn, ev, ["ci", "audit"], 1000, ["d1", "d2"])
  let assert Ok([first]) = storage.claim_due(conn, 1000, 1)
  assert first.status == storage.Delivering
  let assert Ok([second]) = storage.claim_due(conn, 1000, 10)
  assert first.id != second.id
  let assert Ok([]) = storage.claim_due(conn, 1000, 10)
}

pub fn retry_then_dead_letter_and_cli_ops_test() {
  use conn <- with_db
  let ev = sample_event("evt-3")
  let assert Ok([delivery]) = storage.accept(conn, ev, ["ci"], 1000, ["dead-1"])
  let assert Ok([claimed]) = storage.claim_due(conn, 1000, 1)
  assert claimed.id == delivery.id
  let assert Ok(1) =
    storage.mark_retry(
      conn,
      claimed.id,
      1,
      5000,
      "timeout",
      1100,
      claimed.updated_at,
    )
  let assert Ok([]) = storage.claim_due(conn, 2000, 10)
  let assert Ok([again]) = storage.claim_due(conn, 5000, 10)
  let assert Ok(1) =
    storage.mark_dead(conn, again.id, 8, "boom", 6000, again.updated_at)
  let assert Ok([dead]) = storage.list_dead(conn)
  assert dead.status == storage.DeadLetter
  assert dead.last_error == Some("boom")
  let assert Ok(0) = storage.count_pending(conn)

  let assert Ok(1) = storage.retry_dead(conn, dead.id, 7000)
  let assert Ok([]) = storage.list_dead(conn)
  let assert Ok([pending]) = storage.claim_due(conn, 7000, 1)
  assert pending.status == storage.Delivering
  assert pending.attempts == 0

  let assert Ok(1) =
    storage.mark_dead(conn, pending.id, 8, "boom", 8000, pending.updated_at)
  let assert Ok(1) = storage.delete_dead(conn, pending.id)
  let assert Ok([]) = storage.list_dead(conn)
}

pub fn recover_resets_delivering_test() {
  use conn <- with_db
  let ev = sample_event("evt-4")
  let assert Ok(_) = storage.accept(conn, ev, ["ci"], 1000, ["r1"])
  let assert Ok([claimed]) = storage.claim_due(conn, 1000, 1)
  assert claimed.status == storage.Delivering
  let assert Ok(_) = storage.recover(conn, 2000)
  let assert Ok([again]) = storage.claim_due(conn, 2000, 1)
  assert again.id == claimed.id
}

pub fn success_clears_pending_test() {
  use conn <- with_db
  let ev = sample_event("evt-5")
  let assert Ok(_) = storage.accept(conn, ev, ["ci"], 1000, ["s1"])
  let assert Ok([claimed]) = storage.claim_due(conn, 1000, 1)
  let assert Ok(1) =
    storage.mark_success(conn, claimed.id, 1, 1500, claimed.updated_at)
  let assert Ok(0) = storage.count_pending(conn)
  let assert Ok([]) = storage.list_dead(conn)
}

pub fn reap_stale_delivering_moves_only_old_rows_test() {
  use conn <- with_db
  let ev = sample_event("evt-reap")
  let assert Ok([d1, _d2]) =
    storage.accept(conn, ev, ["ci", "audit"], 1000, ["rp-1", "rp-2"])
  // d1 を claim(accept と同 ms のため token=1001 で delivering に)
  let assert Ok([c1]) = storage.claim_due(conn, 1000, 1)
  assert c1.id == d1.id
  // d2 を token=2000 で delivering に
  let assert Ok([_c2]) = storage.claim_due(conn, 2000, 10)

  // cutoff=1500: 古い方(d1, token=1001)だけを pending に戻す
  let assert Ok(1) = storage.reap_stale_delivering(conn, 1500, 3000)
  let assert Ok([requeued]) = storage.claim_due(conn, 3000, 10)
  assert requeued.id == d1.id

  // 新しい時刻の delivering は残る
  let assert Ok(0) = storage.reap_stale_delivering(conn, 2000, 4000)
}

/// 宛先別閾値: 同じ DB 内でも速い宛先の stale 行は遅い宛先を待たずに
/// 再キューされ、同じ宛先の複数行は同じ閾値で扱われる。
pub fn reap_stale_with_thresholds_reaps_fast_destination_first_test() {
  use conn <- with_db
  insert_event_at(conn, "e-fast-1", 1000)
  insert_event_at(conn, "e-fast-2", 1000)
  insert_event_at(conn, "e-slow", 1000)
  insert_event_at(conn, "e-pending", 1000)
  insert_delivery_at(conn, "d-fast-1", "e-fast-1", "fast", "delivering", 1000)
  insert_delivery_at(conn, "d-fast-2", "e-fast-2", "fast", "delivering", 1000)
  insert_delivery_at(conn, "d-slow", "e-slow", "slow", "delivering", 1000)
  // 対象外 status は古くても触らない
  insert_delivery_at(conn, "d-pending", "e-pending", "fast", "pending", 1000)

  let thresholds = [#("fast", 10_000), #("slow", 120_000)]
  // fast はちょうど 10s 経過で stale、slow はまだ delivering のまま
  let assert Ok(2) =
    storage.reap_stale_delivering_with_thresholds(
      conn,
      thresholds,
      120_000,
      11_000,
    )
  let assert Ok(d_fast_1) = storage.get_delivery(conn, "d-fast-1")
  let assert Ok(d_fast_2) = storage.get_delivery(conn, "d-fast-2")
  let assert Ok(d_slow) = storage.get_delivery(conn, "d-slow")
  assert d_fast_1.status == storage.Pending
  assert d_fast_2.status == storage.Pending
  assert d_slow.status == storage.Delivering

  // slow も自身の閾値 120s に達したら次の reaper で再キューされる
  let assert Ok(1) =
    storage.reap_stale_delivering_with_thresholds(
      conn,
      thresholds,
      120_000,
      121_000,
    )
  let assert Ok(d_slow_after) = storage.get_delivery(conn, "d-slow")
  assert d_slow_after.status == storage.Pending
  let assert Ok(d_pending) = storage.get_delivery(conn, "d-pending")
  assert d_pending.status == storage.Pending
  assert d_pending.updated_at == 1000
}

/// 閾値ちょうどの境界: now - updated_at >= threshold で stale と判定する。
pub fn reap_stale_with_thresholds_boundary_is_inclusive_test() {
  use conn <- with_db
  insert_event_at(conn, "e-edge", 5000)
  insert_delivery_at(conn, "d-edge", "e-edge", "fast", "delivering", 5000)
  let thresholds = [#("fast", 10_000)]
  let assert Ok(0) =
    storage.reap_stale_delivering_with_thresholds(
      conn,
      thresholds,
      120_000,
      14_999,
    )
  let assert Ok(1) =
    storage.reap_stale_delivering_with_thresholds(
      conn,
      thresholds,
      120_000,
      15_000,
    )
  let assert Ok(d) = storage.get_delivery(conn, "d-edge")
  assert d.status == storage.Pending
  assert d.updated_at == 15_000
}

/// 現在の config に無い destination(削除済み等)は fallback 閾値を使う。
/// 閾値表が空の場合も同じく fallback のみで判定する。
pub fn reap_stale_with_thresholds_uses_fallback_for_unknown_destination_test() {
  use conn <- with_db
  insert_event_at(conn, "e-removed", 1000)
  insert_delivery_at(
    conn,
    "d-removed",
    "e-removed",
    "removed",
    "delivering",
    1000,
  )
  let thresholds = [#("fast", 10_000)]
  // fast の閾値 10s を過ぎても fallback 120s 未満なので残る
  let assert Ok(0) =
    storage.reap_stale_delivering_with_thresholds(
      conn,
      thresholds,
      120_000,
      11_001,
    )
  let assert Ok(still) = storage.get_delivery(conn, "d-removed")
  assert still.status == storage.Delivering
  // fallback 120s ちょうどで再キュー
  let assert Ok(1) =
    storage.reap_stale_delivering_with_thresholds(
      conn,
      thresholds,
      120_000,
      121_000,
    )
  let assert Ok(reaped) = storage.get_delivery(conn, "d-removed")
  assert reaped.status == storage.Pending

  // 閾値表が空なら全 destination が fallback 判定
  insert_event_at(conn, "e-removed-2", 2000)
  insert_delivery_at(
    conn,
    "d-removed-2",
    "e-removed-2",
    "other",
    "delivering",
    2000,
  )
  let assert Ok(0) =
    storage.reap_stale_delivering_with_thresholds(conn, [], 10_000, 11_999)
  let assert Ok(1) =
    storage.reap_stale_delivering_with_thresholds(conn, [], 10_000, 12_000)
  let assert Ok(reaped_2) = storage.get_delivery(conn, "d-removed-2")
  assert reaped_2.status == storage.Pending
}

/// 宛先名はすべて placeholder で渡され、SQL 断片として解釈されない。
pub fn reap_stale_with_thresholds_parameterizes_destination_names_test() {
  use conn <- with_db
  let evil = "x' or '1'='1"
  let drop = "x'; drop table deliveries; --"
  insert_event_at(conn, "e-evil", 1000)
  insert_delivery_at(conn, "d-evil", "e-evil", evil, "delivering", 1000)
  insert_event_at(conn, "e-drop", 1000)
  insert_delivery_at(conn, "d-drop", "e-drop", drop, "delivering", 1000)
  insert_event_at(conn, "e-other", 1000)
  insert_delivery_at(conn, "d-other", "e-other", "x", "delivering", 1000)
  // evil と drop だけ閾値 10s。x は fallback 120s で対象外。
  let thresholds = [#(evil, 10_000), #(drop, 10_000)]
  let assert Ok(2) =
    storage.reap_stale_delivering_with_thresholds(
      conn,
      thresholds,
      120_000,
      11_000,
    )
  let assert Ok(d_evil) = storage.get_delivery(conn, "d-evil")
  let assert Ok(d_drop) = storage.get_delivery(conn, "d-drop")
  let assert Ok(d_other) = storage.get_delivery(conn, "d-other")
  assert d_evil.status == storage.Pending
  assert d_drop.status == storage.Pending
  assert d_other.status == storage.Delivering
  // テーブルと行は破壊されていない
  let assert Ok(all) = storage.list_deliveries(conn, None, None, 100)
  assert list.length(all) == 3
}

/// actor 再起動相当では recover が走らず、delivering が保持されること。
pub fn actor_start_does_not_recover_test() {
  let path = "tmp/vectum-recover-test.db"
  let _ = simplifile.create_directory("tmp")
  remove_db(path)

  let assert Ok(conn) = storage.connect(path)
  let assert Ok(_) = storage.migrate(conn)
  let ev = sample_event("evt-norecover")
  let assert Ok([_d]) = storage.accept(conn, ev, ["ci"], 1000, ["nr-1"])
  let assert Ok([claimed]) = storage.claim_due(conn, 1000, 1)

  // actor を起動しても recover は走らない → claim できる pending は無い
  let assert Ok(started) = storage.start_supervised(path)
  let store = started.data
  let assert Ok([]) = storage.call_claim_due(store, 5000, 10)

  // 明示的な起動時復旧なら同じ Delivery が pending に戻り、再開できる
  let assert Ok(1) = storage.open_and_recover(path, 6000)
  let assert Ok([recovered]) = storage.call_claim_due(store, 6000, 10)
  assert recovered.id == claimed.id

  let assert Ok(_) = sqlight.close(conn)
  // actor はテスト VM 終了まで残る。ファイルは gitignore 済みの tmp/ に置く。
  remove_db(path)
}

fn remove_db(path: String) -> Nil {
  let _ = simplifile.delete(path)
  let _ = simplifile.delete(path <> "-wal")
  let _ = simplifile.delete(path <> "-shm")
  let _ = simplifile.delete(path <> "-journal")
  Nil
}

/// mark_* は delivering の行にしか効かない。succeeded 行を
/// mark_retry で上書きできないこと(reaper 競合の防御)。
pub fn mark_retry_does_not_touch_succeeded_row_test() {
  use conn <- with_db
  let ev = sample_event("evt-guard")
  let assert Ok([d]) = storage.accept(conn, ev, ["ci"], 1000, ["g-1"])
  let assert Ok([claimed]) = storage.claim_due(conn, 1000, 1)
  let _ = d
  let assert Ok(1) =
    storage.mark_success(conn, claimed.id, 1, 1100, claimed.updated_at)

  // succeeded 行への mark_retry / mark_dead は 0 件で無視される
  let assert Ok(0) =
    storage.mark_retry(
      conn,
      claimed.id,
      2,
      5000,
      "late",
      1200,
      claimed.updated_at,
    )
  let assert Ok(0) =
    storage.mark_dead(conn, claimed.id, 2, "late", 1300, claimed.updated_at)

  // retry_scheduled / dead_letter になっていない(claim も dead 一覧も空)
  let assert Ok([]) = storage.claim_due(conn, 999_999, 10)
  let assert Ok([]) = storage.list_dead(conn)
}

/// 存在しない / dead_letter 以外の ID への dead 操作は 0 行変更を返す。
pub fn dead_ops_on_missing_id_return_zero_test() {
  use conn <- with_db
  let ev = sample_event("evt-dead-missing")
  let assert Ok([d]) = storage.accept(conn, ev, ["ci"], 1000, ["dm-1"])
  let _ = d

  // 未存在 ID
  let assert Ok(0) = storage.retry_dead(conn, "nope", 2000)
  let assert Ok(0) = storage.delete_dead(conn, "nope")

  // dead_letter 以外の行(pending)も対象外
  let assert Ok(0) = storage.retry_dead(conn, "dm-1", 2000)
  let assert Ok(0) = storage.delete_dead(conn, "dm-1")
}

/// #47: delivery_ids 不足は "missing-id" を挿入せず Error にする。
/// event 行も rollback される。
pub fn short_delivery_ids_is_error_without_missing_id_test() {
  use conn <- with_db
  let ev = sample_event("evt-short-ids")
  let assert Error(_) =
    storage.accept(conn, ev, ["ci", "audit"], 1000, ["only-one"])
  let assert Error(_) = storage.get_event(conn, "evt-short-ids")
  let assert Ok(0) = storage.count_pending(conn)
}

/// #47: 失敗した accept のあとも同じ接続で受理できる(rollback で再利用可能)。
pub fn failed_accept_leaves_connection_reusable_test() {
  use conn <- with_db
  let ev = sample_event("evt-dup")
  let assert Ok(_) = storage.accept(conn, ev, ["ci"], 1000, ["dup-1"])
  let assert Error(_) = storage.accept(conn, ev, ["ci"], 1001, ["dup-2"])
  let ev2 = sample_event("evt-after-dup")
  let assert Ok([d]) = storage.accept(conn, ev2, ["ci"], 1002, ["after-1"])
  assert d.id == "after-1"
}

fn insert_raw_event(
  conn: sqlight.Connection,
  id: String,
  payload: String,
  metadata: String,
) -> Nil {
  let assert Ok(_) =
    sqlight.query(
      "insert into events
       (id, source, event_type, timestamp, received_at, payload, metadata)
       values (?, 'github', 'push', '2026-01-01T00:00:00.000Z', 1000, ?, ?)",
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

/// #50: 壊れた payload は Null に化けず EventCorrupt になる。
pub fn corrupt_payload_is_error_test() {
  use conn <- with_db
  insert_raw_event(conn, "evt-bad-payload", "{not json", "{}")
  let assert Error(storage.EventCorrupt(detail)) =
    storage.get_event(conn, "evt-bad-payload")
  assert string.contains(detail, "payload")
}

/// #50: 壊れた metadata は空 dict に化けず EventCorrupt になる。
pub fn corrupt_metadata_is_error_test() {
  use conn <- with_db
  insert_raw_event(conn, "evt-bad-meta", "{\"a\": 1}", "{not json")
  let assert Error(storage.EventCorrupt(detail)) =
    storage.get_event(conn, "evt-bad-meta")
  assert string.contains(detail, "metadata")
}

pub fn get_event_missing_returns_not_found_test() {
  use conn <- with_db
  let assert Error(storage.EventNotFound) =
    storage.get_event(conn, "evt-missing")
}

fn wait_until(cond: fn() -> Bool, timeout_ms: Int) -> Bool {
  case cond() || timeout_ms <= 0 {
    True -> cond()
    False -> {
      process.sleep(25)
      wait_until(cond, timeout_ms - 25)
    }
  }
}

/// GetEvent 経路でも欠損・破損・actor 障害が型付きエラーに写される。
pub fn call_get_event_returns_typed_errors_test() {
  let path = "tmp/vectum-event-read-error-test.db"
  let _ = simplifile.create_directory("tmp")
  remove_db(path)

  let assert Ok(conn) = storage.connect(path)
  let assert Ok(_) = storage.migrate(conn)
  insert_raw_event(conn, "evt-bad", "{broken", "{}")
  let assert Ok(_) =
    storage.accept(conn, sample_event("evt-ok"), ["ci"], 1000, ["d-ok"])
  let assert Ok(_) = sqlight.close(conn)

  let assert Ok(store) = storage.start(path)
  let assert Ok(loaded) = storage.call_get_event(store, "evt-ok")
  assert loaded.id == "evt-ok"
  assert loaded.source == "github"
  let assert Error(storage.EventNotFound) =
    storage.call_get_event(store, "evt-missing")
  let assert Error(storage.EventCorrupt(detail)) =
    storage.call_get_event(store, "evt-bad")
  assert string.contains(detail, "payload")

  // actor が死んだ後の呼び出しは transport 失敗も EventUnavailable になる
  let assert Ok(store_pid) = process.subject_owner(store.subject)
  process.unlink(store_pid)
  process.kill(store_pid)
  assert wait_until(fn() { !process.is_alive(store_pid) }, 1000)
  let assert Error(storage.EventUnavailable(_)) =
    storage.call_get_event(store, "evt-ok")

  remove_db(path)
}

/// 未知の status 値は Pending に化けず、破損行として Error になる。
pub fn corrupt_delivery_status_is_error_test() {
  use conn <- with_db
  insert_event_at(conn, "evt-bad-status", 1000)
  insert_delivery_at(
    conn,
    "del-bad-status",
    "evt-bad-status",
    "ci",
    "bogus",
    1000,
  )
  let assert Error(_) = storage.get_delivery(conn, "del-bad-status")
  let assert Error(_) = storage.list_deliveries(conn, None, None, 10)
  let assert Error(_) = storage.list_event_deliveries(conn, "evt-bad-status")
  let assert Error(_) = storage.counts_by_status(conn)
}

/// #49: ファイル DB は migrate 後に WAL モードである。
pub fn file_db_uses_wal_mode_test() {
  let path = "tmp/vectum-wal-test.db"
  let _ = simplifile.create_directory("tmp")
  remove_db(path)
  let assert Ok(conn) = storage.connect(path)
  let assert Ok(_) = storage.migrate(conn)
  let assert Ok(rows) =
    sqlight.query("pragma journal_mode", on: conn, with: [], expecting: {
      use mode <- decode.field(0, decode.string)
      decode.success(mode)
    })
  assert rows == ["wal"]
  let assert Ok(_) = sqlight.close(conn)
  remove_db(path)
}

/// F3: migrate は接続に synchronous = full (2) を設定する。
pub fn sqlite_synchronous_full_is_set_test() {
  use conn <- with_db
  let assert Ok(rows) =
    sqlight.query("pragma synchronous", on: conn, with: [], expecting: {
      use mode <- decode.field(0, decode.int)
      decode.success(mode)
    })
  assert rows == [2]
}

@external(erlang, "fs_ffi", "chmod")
fn chmod(path: String, mode: Int) -> Result(Nil, String)

/// #82: 読み取り専用接続は SELECT でき、書き込みは SQLite が拒否する。
pub fn readonly_connection_rejects_writes_test() {
  let path = "tmp/vectum-readonly-mode-test.db"
  let _ = simplifile.create_directory("tmp")
  remove_db(path)
  let assert Ok(conn) = storage.connect(path)
  let assert Ok(_) = storage.migrate(conn)
  let ev = sample_event("evt-ro")
  let assert Ok([_]) = storage.accept(conn, ev, ["ci"], 1000, ["ro-1"])
  let assert Ok(_) = sqlight.close(conn)

  let assert Ok(ro) = storage.connect_readonly(path)
  let assert Ok(events) = storage.list_events(ro, None, None, 10)
  assert list.map(events, fn(e) { e.id }) == ["evt-ro"]
  let assert Error(_) =
    storage.accept(ro, sample_event("evt-ro-write"), ["ci"], 2000, ["ro-2"])
  let assert Ok(_) = sqlight.close(ro)
  remove_db(path)
}

/// #82: DB (444) とディレクトリ (555) が読み取り専用でも ops クエリが動く。
/// migrate を実行しない read-only store は書込み権限を要求しない。
pub fn readonly_store_works_with_readonly_directory_test() {
  let dir = "tmp/vectum-readonly-dir-test"
  let path = dir <> "/router.db"
  let _ = simplifile.create_directory("tmp")
  let _ = chmod(dir, 493)
  let _ =
    simplifile.delete_all([
      path,
      path <> "-wal",
      path <> "-shm",
      path <> "-journal",
    ])
  let _ = simplifile.delete(dir)
  let assert Ok(_) = simplifile.create_directory_all(dir)
  remove_db(path)

  let assert Ok(conn) = storage.connect(path)
  let assert Ok(_) = storage.migrate(conn)
  let ev = sample_event("evt-ro-dir")
  let assert Ok([_]) = storage.accept(conn, ev, ["ci"], 1000, ["rod-1"])
  let assert Ok(_) = sqlight.exec("pragma wal_checkpoint(truncate)", conn)
  let assert Ok(_) = sqlight.close(conn)
  // checkpoint 済みで sidecar 無しの WAL DB 本体だけでも immutable フォールバックで読めること。
  let _ = simplifile.delete(path <> "-wal")
  let _ = simplifile.delete(path <> "-shm")
  let _ = simplifile.delete(path <> "-journal")

  let assert Ok(_) = chmod(path, 292)
  let assert Ok(_) = chmod(dir, 365)
  let assert Ok(store) = storage.start_readonly(path)
  let assert Ok(events) = storage.call_list_events(store, None, None, 10)
  assert list.map(events, fn(e) { e.id }) == ["evt-ro-dir"]
  let assert Ok(deliveries) =
    storage.call_list_deliveries(store, None, None, 10)
  assert list.length(deliveries) == 1
  let assert Ok(_) = storage.call_status_snapshot(store)
  let assert Error(_) =
    storage.call_accept(store, sample_event("evt-ro-dir-write"), ["ci"], 2000, [
      "rod-2",
    ])

  let assert Ok(_) = chmod(dir, 493)
  let assert Ok(_) = chmod(path, 420)
  remove_db(path)
  let _ = simplifile.delete(dir)
}

/// #68a: crash-recovery の耐久性。close した tmp ファイルを
/// open_and_recover で開き直し、get/claim が通ること。
/// (既存 tmp test は開きっぱなしの接続の再利用のみで close→再 open しない)
pub fn crash_recovery_reopens_closed_tmp_file_test() {
  let path = "tmp/vectum-durability-test.db"
  let _ = simplifile.create_directory("tmp")
  remove_db(path)

  let assert Ok(conn) = storage.connect(path)
  let assert Ok(_) = storage.migrate(conn)
  let ev = sample_event("evt-durable")
  let assert Ok([_, _]) =
    storage.accept(conn, ev, ["ci", "audit"], 1000, ["dur-1", "dur-2"])
  // 1 件を delivering のまま crash 相当で閉じる
  let assert Ok([claimed]) = storage.claim_due(conn, 1000, 1)
  let assert Ok(_) = sqlight.close(conn)

  // 開き直して復旧: delivering は pending に戻り、2 件とも再開できる
  let assert Ok(2) = storage.open_and_recover(path, 2000)

  let assert Ok(reopened) = storage.connect(path)
  let assert Ok(event) = storage.get_event(reopened, "evt-durable")
  assert event.id == "evt-durable"
  let assert Ok(due) = storage.claim_due(reopened, 2000, 10)
  assert list.length(due) == 2
  assert list.contains(list.map(due, fn(d) { d.id }), claimed.id)

  let assert Ok(_) = sqlight.close(reopened)
  remove_db(path)
}

/// F2: mark_* の claim 世代フェンス。
/// A claim(token t0) → reap → B claim(token t1 > t0) の後、
/// A の遅延 mark は 0 件で拒否され、行は B の mark だけが確定する。
/// (フェンスなしでは A の mark が B の結果を上書きしてしまう)
pub fn stale_claim_mark_cannot_overwrite_new_claim_test() {
  use conn <- with_db
  let ev = sample_event("evt-f2-fence")
  let assert Ok(_) = storage.accept(conn, ev, ["ci"], 1000, ["f2-1"])

  // 世代 1: A が claim し、claim token(updated_at)を得る
  let assert Ok([claim_a]) = storage.claim_due(conn, 1100, 1)
  let token_a = claim_a.updated_at

  // A が滞留 → reaper が pending に戻す(updated_at は reap 時刻へ進む)
  let assert Ok(1) = storage.reap_stale_delivering(conn, 1150, 1200)

  // 世代 2: B が同じ行を claim。token は世代 1 より確実に大きい
  let assert Ok([claim_b]) = storage.claim_due(conn, 1300, 1)
  assert claim_b.id == claim_a.id
  let token_b = claim_b.updated_at
  assert token_b > token_a

  // A の遅延 mark_retry は古い token のため 0 件(B の行は無傷)
  let assert Ok(0) =
    storage.mark_retry(
      conn,
      claim_a.id,
      1,
      999_999,
      "stale worker",
      1400,
      token_a,
    )

  // B の mark_success は新しい token で 1 件確定する
  let assert Ok(1) = storage.mark_success(conn, claim_b.id, 1, 1500, token_b)

  // 最終状態: succeeded。再 claim も dead 一覧も空
  let assert Ok(0) = storage.count_pending(conn)
  let assert Ok([]) = storage.claim_due(conn, 999_999, 10)
  let assert Ok([]) = storage.list_dead(conn)
}

/// F2: claim の token(updated_at)は直前の値より必ず大きくなる。
/// reap と claim が同じミリ秒に重なっても世代 token が衝突しない
/// (`max(?, updated_at + 1)` による繰り上げ)。
pub fn claim_token_strictly_increases_on_same_ms_requeue_test() {
  use conn <- with_db
  let ev = sample_event("evt-f2-bump")
  let assert Ok(_) = storage.accept(conn, ev, ["ci"], 900, ["f2-2"])

  // 世代 1: A が claim(token = 1000)
  let assert Ok([claim_a]) = storage.claim_due(conn, 1000, 1)
  assert claim_a.updated_at == 1000

  // A 滞留 → reaper が 11000ms に requeue(updated_at = 11000)
  let assert Ok(1) = storage.reap_stale_delivering(conn, 10_500, 11_000)

  // 世代 2: 同じ 11000ms に B が claim しても token は 11001 へ繰り上がる
  let assert Ok([claim_b]) = storage.claim_due(conn, 11_000, 1)
  assert claim_b.updated_at == 11_001
  assert claim_b.updated_at > claim_a.updated_at
}

/// --- #31: read-only ops CLI 用クエリ ---
fn accept_at(
  conn: sqlight.Connection,
  id: String,
  source: String,
  event_type: String,
  destination: String,
  now_ms: Int,
) -> Nil {
  let ev =
    event.Event(
      id:,
      source:,
      event_type:,
      timestamp: "2026-01-01T00:00:00.000Z",
      data: event.Object(dict.from_list([#("ref", event.String("main"))])),
      metadata: dict.new(),
    )
  let assert Ok([_]) =
    storage.accept(conn, ev, [destination], now_ms, [id <> "-d"])
  Nil
}

pub fn list_events_orders_and_filters_test() {
  use conn <- with_db
  accept_at(conn, "e-early", "github", "push", "ci", 1000)
  accept_at(conn, "e-mid", "github", "pull_request", "audit", 2000)
  accept_at(conn, "e-late", "gitlab", "push", "ci", 3000)

  // 受信の新しい順
  let assert Ok(all) = storage.list_events(conn, None, None, 10)
  assert list.map(all, fn(e) { e.id }) == ["e-late", "e-mid", "e-early"]

  // source / type フィルタ
  let assert Ok(github) = storage.list_events(conn, Some("github"), None, 10)
  assert list.map(github, fn(e) { e.id }) == ["e-mid", "e-early"]
  let assert Ok(pushes) = storage.list_events(conn, None, Some("push"), 10)
  assert list.map(pushes, fn(e) { e.id }) == ["e-late", "e-early"]
  let assert Ok(both) =
    storage.list_events(conn, Some("github"), Some("push"), 10)
  assert list.map(both, fn(e) { e.id }) == ["e-early"]

  // limit で先頭 N 件だけ返る
  let assert Ok(limited) = storage.list_events(conn, None, None, 2)
  assert list.map(limited, fn(e) { e.id }) == ["e-late", "e-mid"]
}

pub fn list_deliveries_filters_status_destination_and_limit_test() {
  use conn <- with_db
  accept_at(conn, "d-e1", "github", "push", "ci", 1000)
  accept_at(conn, "d-e2", "github", "push", "audit", 2000)
  accept_at(conn, "d-e3", "github", "push", "ci", 3000)

  // e1 の Delivery を成功させ、updated_at を 1500 にする
  let assert Ok([claimed]) = storage.claim_due(conn, 1000, 10)
  let assert Ok(1) =
    storage.mark_success(conn, claimed.id, 1, 1500, claimed.updated_at)
  assert claimed.id == "d-e1-d"

  let assert Ok(all) = storage.list_deliveries(conn, None, None, 10)
  assert list.map(all, fn(d) { d.id }) == ["d-e3-d", "d-e2-d", "d-e1-d"]

  let assert Ok(pending) =
    storage.list_deliveries(conn, Some(storage.Pending), None, 10)
  assert list.map(pending, fn(d) { d.id }) == ["d-e3-d", "d-e2-d"]

  let assert Ok(succeeded) =
    storage.list_deliveries(conn, Some(storage.Succeeded), None, 10)
  assert list.map(succeeded, fn(d) { d.id }) == ["d-e1-d"]

  let assert Ok(ci) = storage.list_deliveries(conn, None, Some("ci"), 10)
  assert list.map(ci, fn(d) { d.id }) == ["d-e3-d", "d-e1-d"]

  let assert Ok(both) =
    storage.list_deliveries(conn, Some(storage.Pending), Some("ci"), 10)
  assert list.map(both, fn(d) { d.id }) == ["d-e3-d"]

  let assert Ok(limited) = storage.list_deliveries(conn, None, None, 1)
  assert list.map(limited, fn(d) { d.id }) == ["d-e3-d"]
}

pub fn get_delivery_found_and_missing_test() {
  use conn <- with_db
  accept_at(conn, "g-e1", "github", "push", "ci", 1000)
  let assert Ok(delivery) = storage.get_delivery(conn, "g-e1-d")
  assert delivery.event_id == "g-e1"
  assert delivery.destination == "ci"
  assert delivery.status == storage.Pending
  assert delivery.attempts == 0
  assert delivery.next_attempt_at == 1000
  let assert Error(_) = storage.get_delivery(conn, "no-such-id")
}

pub fn list_event_deliveries_scoped_to_event_test() {
  use conn <- with_db
  let ev = sample_event("fan-e1")
  let assert Ok([d1, d2]) =
    storage.accept(conn, ev, ["ci", "audit"], 1000, ["fan-d1", "fan-d2"])
  let _ = d2
  accept_at(conn, "fan-e2", "github", "push", "other", 2000)

  // 1 件を成功させ updated_at を新しくする(どちらが claim されるかは問わない)
  let assert Ok([claimed]) = storage.claim_due(conn, 1000, 1)
  let assert Ok(1) =
    storage.mark_success(conn, claimed.id, 1, 1500, claimed.updated_at)
  assert list.contains([d1.id, d2.id], claimed.id)

  let assert Ok(for_e1) = storage.list_event_deliveries(conn, "fan-e1")
  let assert [first, second] = for_e1
  assert first.id == claimed.id
  assert first.status == storage.Succeeded
  assert list.contains([d1.id, d2.id], second.id)
  assert second.status == storage.Pending

  // 他 Event の Delivery は混ざらない
  let assert Ok(for_other) = storage.list_event_deliveries(conn, "fan-e2")
  assert list.map(for_other, fn(d) { d.destination }) == ["other"]
}

pub fn counts_by_status_and_oldest_open_test() {
  use conn <- with_db
  accept_at(conn, "s-e1", "github", "push", "ci", 1000)
  accept_at(conn, "s-e2", "github", "push", "ci", 2000)
  accept_at(conn, "s-e3", "github", "push", "ci", 3000)
  accept_at(conn, "s-e4", "github", "push", "ci", 4000)

  // e1 → succeeded / e2 → retry_scheduled / e3 → delivering / e4 → pending
  let assert Ok([c1]) = storage.claim_due(conn, 1000, 1)
  let assert Ok(1) = storage.mark_success(conn, c1.id, 1, 1500, c1.updated_at)
  let assert Ok([c2]) = storage.claim_due(conn, 2000, 1)
  let assert Ok(1) =
    storage.mark_retry(conn, c2.id, 1, 5000, "timeout", 2100, c2.updated_at)
  let assert Ok([_c3]) = storage.claim_due(conn, 3000, 1)

  let assert Ok(counts) = storage.counts_by_status(conn)
  assert list.length(counts) == 4
  assert list.contains(counts, #(storage.Succeeded, 1))
  assert list.contains(counts, #(storage.RetryScheduled, 1))
  assert list.contains(counts, #(storage.Delivering, 1))
  assert list.contains(counts, #(storage.Pending, 1))

  // pending / retry_scheduled 中最古は e2(updated_at=2100)
  let assert Ok(Some(2100)) = storage.oldest_open(conn)
  let assert Ok(snapshot) = storage.status_snapshot(conn)
  assert snapshot.oldest_open_since_ms == Some(2100)
  assert list.length(snapshot.counts) == 4

  // 空 DB では counts は空、oldest は None
  use empty <- with_db
  let assert Ok([]) = storage.counts_by_status(empty)
  let assert Ok(None) = storage.oldest_open(empty)
}

/// read-only クエリがどの行も変更しないこと(参照の実行が副作用を持たない)。
pub fn read_queries_do_not_mutate_state_test() {
  use conn <- with_db
  accept_at(conn, "r-e1", "github", "push", "ci", 1000)
  accept_at(conn, "r-e2", "github", "push", "audit", 2000)
  let assert Ok([claimed]) = storage.claim_due(conn, 1000, 1)
  let assert Ok(1) =
    storage.mark_retry(
      conn,
      claimed.id,
      2,
      5000,
      "boom",
      2500,
      claimed.updated_at,
    )

  // 一通り読む
  let assert Ok(_) = storage.status_snapshot(conn)
  let assert Ok(_) = storage.list_events(conn, None, None, 10)
  let assert Ok(_) = storage.list_event_deliveries(conn, "r-e1")
  let assert Ok(_) = storage.list_deliveries(conn, None, None, 10)
  let assert Ok(_) = storage.get_delivery(conn, "r-e1-d")
  let assert Ok(_) = storage.get_delivery(conn, claimed.id)
  let assert Ok(_) = storage.oldest_open(conn)

  // どの行も状態・試行回数・時刻が元のまま
  let assert Ok(retry) = storage.get_delivery(conn, "r-e1-d")
  assert retry.id == claimed.id
  assert retry.status == storage.RetryScheduled
  assert retry.attempts == 2
  assert retry.updated_at == 2500
  assert retry.next_attempt_at == 5000
  let assert Ok(pending) = storage.get_delivery(conn, "r-e2-d")
  assert pending.status == storage.Pending
  assert pending.attempts == 0
  assert pending.updated_at == 2000
  assert pending.next_attempt_at == 2000
  let assert Ok(2) = storage.count_pending(conn)

  // 期日通りの claim も変わらず機能する(読取りが claim を消費していない)
  let assert Ok(due) = storage.claim_due(conn, 5000, 2)
  assert list.contains(list.map(due, fn(d) { d.id }), claimed.id)
}

// --- #30: retention prune ---

const day_ms = 86_400_000

/// 任意の受信時刻で Event を直接挿入する(テストの時刻制御用)。
fn insert_event_at(
  conn: sqlight.Connection,
  id: String,
  received_at: Int,
) -> Nil {
  let assert Ok(_) =
    sqlight.query(
      "insert into events
       (id, source, event_type, timestamp, received_at, payload, metadata)
       values (?, 'github', 'push', '2026-01-01T00:00:00.000Z', ?, '{}', '{}')",
      on: conn,
      with: [sqlight.text(id), sqlight.int(received_at)],
      expecting: decode.success(Nil),
    )
  Nil
}

/// 任意の status / updated_at で Delivery を直接挿入する。
fn insert_delivery_at(
  conn: sqlight.Connection,
  id: String,
  event_id: String,
  destination: String,
  status: String,
  updated_at: Int,
) -> Nil {
  let assert Ok(_) =
    sqlight.query(
      "insert into deliveries
       (id, event_id, destination, status, attempts, next_attempt_at,
        last_attempt_at, last_error, created_at, updated_at)
       values (?, ?, ?, ?, 0, 0, null, null, ?, ?)",
      on: conn,
      with: [
        sqlight.text(id),
        sqlight.text(event_id),
        sqlight.text(destination),
        sqlight.text(status),
        sqlight.int(updated_at),
        sqlight.int(updated_at),
      ],
      expecting: decode.success(Nil),
    )
  Nil
}

/// 日数基準の共通 seed。now = 100 日前の epoch とし、prune は
/// succeeded 10 日 / dead_letter 30 日 / events 20 日より古い行を対象にする
/// (cutoff: 90 / 70 / 80 日前 epoch)。削除されない行:
/// 新しい terminal、cutoff ちょうど、未完了、参照付き Event、新しい孤児。
/// 期待される削除件数 #(succeeded, dead_letter, events) を返す。
fn seed_prune_db(conn: sqlight.Connection) -> #(Int, Int, Int) {
  let now = 100 * day_ms
  let ago = fn(days_old: Int) { now - days_old * day_ms }
  // 古い succeeded(削除対象)
  insert_event_at(conn, "e-succ-old", ago(15))
  insert_delivery_at(
    conn,
    "d-succ-old",
    "e-succ-old",
    "ci",
    "succeeded",
    ago(40),
  )
  // 新しい succeeded(残る)
  insert_event_at(conn, "e-succ-new", ago(5))
  insert_delivery_at(
    conn,
    "d-succ-new",
    "e-succ-new",
    "ci",
    "succeeded",
    ago(5),
  )
  // cutoff ちょうどは `<` のため残る
  insert_event_at(conn, "e-succ-edge", ago(10))
  insert_delivery_at(
    conn,
    "d-succ-edge",
    "e-succ-edge",
    "ci",
    "succeeded",
    ago(10),
  )
  // 古い dead_letter(削除対象)
  insert_event_at(conn, "e-dead-old", ago(50))
  insert_delivery_at(
    conn,
    "d-dead-old",
    "e-dead-old",
    "ci",
    "dead_letter",
    ago(40),
  )
  // 新しい dead_letter(残る)
  insert_event_at(conn, "e-dead-new", ago(25))
  insert_delivery_at(
    conn,
    "d-dead-new",
    "e-dead-new",
    "ci",
    "dead_letter",
    ago(25),
  )
  // 未完了は古くても絶対に残る (pending / delivering / retry_scheduled)
  insert_event_at(conn, "e-rsv-old", ago(70))
  insert_delivery_at(
    conn,
    "d-rsv-old",
    "e-rsv-old",
    "ci",
    "retry_scheduled",
    ago(70),
  )
  insert_event_at(conn, "e-open-old", ago(70))
  insert_delivery_at(conn, "d-open-old", "e-open-old", "ci", "pending", ago(70))
  insert_event_at(conn, "e-deliv-old", ago(70))
  insert_delivery_at(
    conn,
    "d-deliv-old",
    "e-deliv-old",
    "ci",
    "delivering",
    ago(70),
  )
  // 孤児 Event: 古いのは削除、新しいのは残る
  insert_event_at(conn, "e-orphan-old", ago(70))
  insert_event_at(conn, "e-orphan-fresh", ago(5))
  // succeeded 削除で孤児化する古い Event(同一 tx 内で削除される)
  insert_event_at(conn, "e-free-old", ago(60))
  insert_delivery_at(
    conn,
    "d-free-old",
    "e-free-old",
    "ci",
    "succeeded",
    ago(60),
  )
  #(2, 1, 3)
}

pub fn retention_disabled_keeps_everything_test() {
  use conn <- with_db
  seed_prune_db(conn)
  let assert Ok(counts) =
    storage.prune(conn, 100 * day_ms, storage.Retention(0, 0, 0))
  assert counts == storage.PruneCounts(succeeded: 0, dead_letter: 0, events: 0)
  assert storage.retention_enabled(storage.Retention(0, 0, 0)) == False
  assert storage.retention_enabled(storage.Retention(1, 0, 0)) == True
  assert storage.retention_enabled(storage.Retention(0, 0, 30)) == True
  // 何も消えていない
  let assert Ok(succ) =
    storage.list_deliveries(conn, Some(storage.Succeeded), None, 100)
  assert list.length(succ) == 4
}

pub fn prune_deletes_only_expired_terminal_rows_test() {
  use conn <- with_db
  let #(expected_succ, expected_dead, expected_events) = seed_prune_db(conn)
  let assert Ok(counts) =
    storage.prune(
      conn,
      100 * day_ms,
      storage.Retention(
        succeeded_days: 10,
        dead_letter_days: 30,
        events_days: 20,
      ),
    )
  assert counts
    == storage.PruneCounts(
      succeeded: expected_succ,
      dead_letter: expected_dead,
      events: expected_events,
    )

  // 残る Delivery: 新しい terminal と未完了だけ
  let assert Ok(succ) =
    storage.list_deliveries(conn, Some(storage.Succeeded), None, 100)
  let succ_ids = list.map(succ, fn(d) { d.id })
  assert list.length(succ_ids) == 2
  assert list.contains(succ_ids, "d-succ-new")
  assert list.contains(succ_ids, "d-succ-edge")
  let assert Ok(dead) =
    storage.list_deliveries(conn, Some(storage.DeadLetter), None, 100)
  assert list.map(dead, fn(d) { d.id }) == ["d-dead-new"]
  let assert Ok(pending) =
    storage.list_deliveries(conn, Some(storage.Pending), None, 100)
  assert list.map(pending, fn(d) { d.id }) == ["d-open-old"]
  let assert Ok(rsv) =
    storage.list_deliveries(conn, Some(storage.RetryScheduled), None, 100)
  assert list.map(rsv, fn(d) { d.id }) == ["d-rsv-old"]
  let assert Ok(delivering) =
    storage.list_deliveries(conn, Some(storage.Delivering), None, 100)
  assert list.map(delivering, fn(d) { d.id }) == ["d-deliv-old"]

  // 残る Event: 未完了 Delivery が残る古いもの、新しいもの、孤児でないもの
  let assert Ok(events) = storage.list_events(conn, None, None, 100)
  let event_ids = list.map(events, fn(e) { e.id })
  assert list.length(event_ids) == 8
  list.each(
    [
      "e-dead-new", "e-deliv-old", "e-open-old", "e-orphan-fresh", "e-rsv-old",
      "e-succ-edge", "e-succ-new", "e-succ-old",
    ],
    fn(id) {
      assert list.contains(event_ids, id)
    },
  )
}

/// Event を参照する Delivery が 1 件でも残っていれば、Event は古くても
/// 削除されない(succeeded の行だけ消える)。
pub fn prune_keeps_events_with_remaining_deliveries_test() {
  use conn <- with_db
  let now = 100 * day_ms
  let ago = fn(days: Int) { now - days * day_ms }
  insert_event_at(conn, "e-mixed", ago(100))
  insert_delivery_at(
    conn,
    "d-mixed-succ",
    "e-mixed",
    "ci",
    "succeeded",
    ago(100),
  )
  insert_delivery_at(
    conn,
    "d-mixed-open",
    "e-mixed",
    "audit",
    "pending",
    ago(100),
  )
  let assert Ok(counts) =
    storage.prune(
      conn,
      now,
      storage.Retention(
        succeeded_days: 10,
        dead_letter_days: 30,
        events_days: 1,
      ),
    )
  // succeeded の行は消えるが、pending が残るため Event は残る
  assert counts == storage.PruneCounts(succeeded: 1, dead_letter: 0, events: 0)
  let assert Ok(event) = storage.get_event(conn, "e-mixed")
  assert event.id == "e-mixed"
  let assert Ok(open) =
    storage.list_deliveries(conn, Some(storage.Pending), None, 100)
  assert list.map(open, fn(d) { d.id }) == ["d-mixed-open"]
}

pub fn prune_dry_run_reports_counts_without_mutating_test() {
  use conn <- with_db
  seed_prune_db(conn)
  let retention =
    storage.Retention(succeeded_days: 10, dead_letter_days: 30, events_days: 20)
  let assert Ok(rows) =
    sqlight.query(
      "select count(*) from deliveries",
      on: conn,
      with: [],
      expecting: {
        use n <- decode.field(0, decode.int)
        decode.success(n)
      },
    )
  let assert Ok(events_rows) =
    sqlight.query(
      "select count(*) from events",
      on: conn,
      with: [],
      expecting: {
        use n <- decode.field(0, decode.int)
        decode.success(n)
      },
    )
  let before_deliveries = case rows {
    [n] -> n
    _ -> 0
  }
  let before_events = case events_rows {
    [n] -> n
    _ -> 0
  }

  // dry-run は実 prune と同じ件数を報告する
  let assert Ok(first) = storage.prune_dry_run(conn, 100 * day_ms, retention)
  assert first == storage.PruneCounts(succeeded: 2, dead_letter: 1, events: 3)
  // 何も消えていないため 2 回目も同じ件数
  let assert Ok(second) = storage.prune_dry_run(conn, 100 * day_ms, retention)
  assert second == first

  // 行数が完全に不変
  let assert Ok(rows_after) =
    sqlight.query(
      "select count(*) from deliveries",
      on: conn,
      with: [],
      expecting: {
        use n <- decode.field(0, decode.int)
        decode.success(n)
      },
    )
  let assert Ok(events_after) =
    sqlight.query(
      "select count(*) from events",
      on: conn,
      with: [],
      expecting: {
        use n <- decode.field(0, decode.int)
        decode.success(n)
      },
    )
  assert rows_after == [before_deliveries]
  assert events_after == [before_events]

  // dry-run の後に実 prune すると同じ件数だけ消える
  let assert Ok(pruned) = storage.prune(conn, 100 * day_ms, retention)
  assert pruned == first
}

/// #80: 自動 prune 用の有界バッチは limit 件ずつ削除し、more で継続を
/// 示す。全バッチを回し切ると一括 prune と同じ件数が消え、未完了
/// (`delivering` / `pending` / `retry_scheduled`) は残る。
fn drain_prune_batches(
  conn: sqlight.Connection,
  now_ms: Int,
  retention: storage.Retention,
  limit: Int,
  totals: storage.PruneCounts,
) -> storage.PruneCounts {
  let assert Ok(batch) = storage.prune_batch(conn, now_ms, retention, limit)
  assert batch.counts.succeeded <= limit
  assert batch.counts.dead_letter <= limit
  assert batch.counts.events <= limit
  let totals =
    storage.PruneCounts(
      succeeded: totals.succeeded + batch.counts.succeeded,
      dead_letter: totals.dead_letter + batch.counts.dead_letter,
      events: totals.events + batch.counts.events,
    )
  case batch.more {
    True -> drain_prune_batches(conn, now_ms, retention, limit, totals)
    False -> totals
  }
}

pub fn prune_batch_paginates_and_preserves_protected_rows_test() {
  use conn <- with_db
  let #(expected_succ, expected_dead, expected_events) = seed_prune_db(conn)
  let retention =
    storage.Retention(succeeded_days: 10, dead_letter_days: 30, events_days: 20)
  let now = 100 * day_ms
  let assert Ok(first) = storage.prune_batch(conn, now, retention, 1)
  // 各区分 1 件ずつ削除し、まだ残りがあるので more=true
  assert first.counts.succeeded == 1
  assert first.counts.dead_letter == 1
  assert first.counts.events <= 1
  assert first.more == True

  let totals = drain_prune_batches(conn, now, retention, 1, first.counts)
  assert totals
    == storage.PruneCounts(
      succeeded: expected_succ,
      dead_letter: expected_dead,
      events: expected_events,
    )

  // 保護対象(未完了 3 状態)とその Event は残る
  let assert Ok(delivering) =
    storage.list_deliveries(conn, Some(storage.Delivering), None, 100)
  assert list.map(delivering, fn(d) { d.id }) == ["d-deliv-old"]
  let assert Ok(pending) =
    storage.list_deliveries(conn, Some(storage.Pending), None, 100)
  assert list.map(pending, fn(d) { d.id }) == ["d-open-old"]
  let assert Ok(rsv) =
    storage.list_deliveries(conn, Some(storage.RetryScheduled), None, 100)
  assert list.map(rsv, fn(d) { d.id }) == ["d-rsv-old"]
  let assert Ok(_) = storage.get_event(conn, "e-deliv-old")
  let assert Ok(_) = storage.get_event(conn, "e-open-old")
  let assert Ok(_) = storage.get_event(conn, "e-rsv-old")
}

/// #80: retention prune の範囲検索に使う索引が schema に存在する。
pub fn retention_prune_indexes_exist_test() {
  use conn <- with_db
  let assert Ok(rows) =
    sqlight.query(
      "select name from sqlite_master where type = 'index'",
      on: conn,
      with: [],
      expecting: {
        use name <- decode.field(0, decode.string)
        decode.success(name)
      },
    )
  assert list.contains(rows, "idx_events_received_at")
  assert list.contains(rows, "idx_deliveries_status_updated_at")
}

/// prune 中に 1 文でも失敗したら全体がロールバックされ、状態が変わらない。
pub fn failed_prune_rolls_back_entire_transaction_test() {
  use conn <- with_db
  // 特定 Delivery の削除を abort で失敗させる trigger
  let assert Ok(Nil) =
    sqlight.exec(
      "create trigger fail_poison before delete on deliveries
       when old.id = 'd-poison'
       begin
         select raise(abort, 'poison');
       end",
      conn,
    )
  let now = 100 * day_ms
  let ago = fn(days: Int) { now - days * day_ms }
  insert_event_at(conn, "e-clean", ago(50))
  insert_delivery_at(conn, "d-clean", "e-clean", "ci", "succeeded", ago(60))
  insert_event_at(conn, "e-poison", ago(40))
  insert_delivery_at(conn, "d-poison", "e-poison", "ci", "dead_letter", ago(50))

  let assert Error(_) =
    storage.prune(
      conn,
      now,
      storage.Retention(
        succeeded_days: 10,
        dead_letter_days: 30,
        events_days: 20,
      ),
    )
  // succeeded の先頭削除は成功していたはずだが、tx 全体が巻き戻る
  let assert Ok(d_clean) = storage.get_delivery(conn, "d-clean")
  assert d_clean.status == storage.Succeeded
  let assert Ok(d_poison) = storage.get_delivery(conn, "d-poison")
  assert d_poison.status == storage.DeadLetter
  let assert Ok(_) = storage.get_event(conn, "e-clean")
  let assert Ok(_) = storage.get_event(conn, "e-poison")
}

// ---- #35: Delivery payload と schema migration ----

const old_deliveries_schema = "
create table events (
  id text primary key,
  source text not null,
  event_type text not null,
  timestamp text not null,
  received_at integer not null,
  payload text not null,
  metadata text not null
);
create table deliveries (
  id text primary key,
  event_id text not null references events(id),
  destination text not null,
  status text not null,
  attempts integer not null,
  next_attempt_at integer not null,
  last_attempt_at integer,
  last_error text,
  created_at integer not null,
  updated_at integer not null,
  unique(event_id, destination)
);
"

fn insert_old_delivery_row(
  conn: sqlight.Connection,
  id: String,
  event_id: String,
) -> Nil {
  let assert Ok(_) =
    sqlight.query(
      "insert into deliveries
       (id, event_id, destination, status, attempts, next_attempt_at,
        last_attempt_at, last_error, created_at, updated_at)
       values (?, ?, 'ci', 'pending', 0, 1000, null, null, 1000, 1000)",
      on: conn,
      with: [sqlight.text(id), sqlight.text(event_id)],
      expecting: decode.success(Nil),
    )
  Nil
}

pub fn accept_with_payloads_dedups_and_rejects_short_list_test() {
  use conn <- with_db
  let ev = sample_event("evt-payload")
  let assert Ok(deliveries) =
    storage.accept_with_payloads(
      conn,
      ev,
      ["ci", "audit", "ci"],
      [Some("body-ci"), None, Some("body-dup")],
      1000,
      ["d1", "d2", "d3"],
    )
  assert list.map(deliveries, fn(d) { #(d.destination, d.payload) })
    == [#("ci", Some("body-ci")), #("audit", None)]
  let assert Ok(claimed) = storage.claim_due(conn, 1000, 10)
  let ci = list.find(claimed, fn(d) { d.destination == "ci" })
  let assert Ok(ci_delivery) = ci
  assert ci_delivery.payload == Some("body-ci")

  let assert Error(_) =
    storage.accept_with_payloads(
      conn,
      sample_event("evt-short-payload"),
      ["ci", "audit"],
      [Some("only-one")],
      2000,
      ["d4", "d5"],
    )
  let assert Error(_) = storage.get_event(conn, "evt-short-payload")
}

pub fn payload_survives_retry_and_dead_retry_test() {
  use conn <- with_db
  let ev = sample_event("evt-retry-payload")
  let assert Ok([_d]) =
    storage.accept_with_payloads(
      conn,
      ev,
      ["ci"],
      [Some("{\"transformed\":true}")],
      1000,
      ["d-retry"],
    )
  let assert Ok([claimed]) = storage.claim_due(conn, 1000, 1)
  assert claimed.payload == Some("{\"transformed\":true}")
  let assert Ok(1) =
    storage.mark_retry(
      conn,
      claimed.id,
      1,
      5000,
      "timeout",
      1500,
      claimed.updated_at,
    )
  let assert Ok([again]) = storage.claim_due(conn, 5000, 10)
  assert again.payload == Some("{\"transformed\":true}")
  let assert Ok(1) =
    storage.mark_dead(conn, again.id, 8, "boom", 6000, again.updated_at)
  let assert Ok(1) = storage.retry_dead(conn, again.id, 7000)
  let assert Ok([requeued]) = storage.claim_due(conn, 7000, 10)
  assert requeued.payload == Some("{\"transformed\":true}")
}

pub fn migration_adds_payload_column_and_preserves_old_rows_test() {
  let assert Ok(conn) = storage.connect(":memory:")
  let assert Ok(Nil) = sqlight.exec(old_deliveries_schema, conn)
  let ev = sample_event("evt-old")
  let assert Ok(_) =
    sqlight.query(
      "insert into events
       (id, source, event_type, timestamp, received_at, payload, metadata)
       values (?, 'github', 'push', '2026-01-01T00:00:00.000Z', 1000,
               '{\"ref\":\"main\"}', '{}')",
      on: conn,
      with: [sqlight.text(ev.id)],
      expecting: decode.success(Nil),
    )
  insert_old_delivery_row(conn, "old-d", "evt-old")

  // migrate は既存 DB に payload 列を後方互換で追加する
  let assert Ok(Nil) = storage.migrate(conn)
  let assert Ok([old_claimed]) = storage.claim_due(conn, 1000, 10)
  assert old_claimed.id == "old-d"
  assert old_claimed.payload == None

  let assert Ok([new_delivery]) =
    storage.accept_with_payloads(
      conn,
      sample_event("evt-after-migrate"),
      ["ci"],
      [Some("{\"new\":1}")],
      2000,
      ["new-d"],
    )
  assert new_delivery.payload == Some("{\"new\":1}")
  let assert Ok([new_claimed]) = storage.claim_due(conn, 2000, 10)
  assert new_claimed.payload == Some("{\"new\":1}")
}

pub fn readonly_queries_work_on_pre_payload_schema_test() {
  let path = "tmp/vectum-pre-payload-readonly-test.db"
  let _ = simplifile.create_directory("tmp")
  remove_db(path)
  let assert Ok(conn) = storage.connect(path)
  let assert Ok(Nil) = sqlight.exec(old_deliveries_schema, conn)
  let ev = sample_event("evt-old-ro")
  let assert Ok(_) =
    sqlight.query(
      "insert into events
       (id, source, event_type, timestamp, received_at, payload, metadata)
       values (?, 'github', 'push', '2026-01-01T00:00:00.000Z', 1000,
               '{\"ref\":\"main\"}', '{}')",
      on: conn,
      with: [sqlight.text(ev.id)],
      expecting: decode.success(Nil),
    )
  insert_old_delivery_row(conn, "old-ro-d", "evt-old-ro")
  let assert Ok(Nil) = sqlight.exec("pragma wal_checkpoint(truncate)", conn)
  let assert Ok(Nil) = sqlight.close(conn)
  let _ = simplifile.delete(path <> "-wal")
  let _ = simplifile.delete(path <> "-shm")

  let assert Ok(ro) = storage.connect_readonly(path)
  let assert Ok(deliveries) = storage.list_deliveries(ro, None, None, 10)
  assert list.length(deliveries) == 1
  let assert Ok(delivery) = storage.get_delivery(ro, "old-ro-d")
  assert delivery.payload == None
  let assert Ok(Nil) = sqlight.close(ro)
  remove_db(path)
}

pub fn prune_batch_exact_limit_and_repeat_are_idempotent_test() {
  use conn <- with_db
  let #(_succ, _dead, _events) = seed_prune_db(conn)
  let retention =
    storage.Retention(succeeded_days: 10, dead_letter_days: 30, events_days: 20)
  let now = 100 * day_ms

  // First batch fills the limit in multiple categories, so more=true.
  let assert Ok(first) = storage.prune_batch(conn, now, retention, 2)
  assert first.counts
    == storage.PruneCounts(succeeded: 2, dead_letter: 1, events: 2)
  assert first.more == True

  // Second batch removes the remaining orphan event (< limit), more=false.
  let assert Ok(second) = storage.prune_batch(conn, now, retention, 2)
  assert second.counts
    == storage.PruneCounts(succeeded: 0, dead_letter: 0, events: 1)
  assert second.more == False

  // Repeating on an already-pruned DB is a no-op.
  let assert Ok(third) = storage.prune_batch(conn, now, retention, 2)
  assert third.counts
    == storage.PruneCounts(succeeded: 0, dead_letter: 0, events: 0)
  assert third.more == False

  // A zero limit is clamped to 1 so pruning still makes bounded progress.
  let assert Ok(other) = storage.connect(":memory:")
  let assert Ok(Nil) = storage.migrate(other)
  insert_event_at(other, "e-zero-limit", 1000)
  insert_delivery_at(
    other,
    "d-zero-limit",
    "e-zero-limit",
    "ci",
    "succeeded",
    1000,
  )
  let assert Ok(clamped) =
    storage.prune_batch(
      other,
      now,
      storage.Retention(succeeded_days: 10, dead_letter_days: 0, events_days: 0),
      0,
    )
  assert clamped.counts
    == storage.PruneCounts(succeeded: 1, dead_letter: 0, events: 0)
  assert clamped.more == True
}

pub fn migrate_is_idempotent_and_preserves_payloads_test() {
  let assert Ok(conn) = storage.connect(":memory:")
  let assert Ok(Nil) = sqlight.exec(old_deliveries_schema, conn)
  let ev = sample_event("evt-old-idem")
  let assert Ok(_) =
    sqlight.query(
      "insert into events
       (id, source, event_type, timestamp, received_at, payload, metadata)
       values (?, 'github', 'push', '2026-01-01T00:00:00.000Z', 1000,
               '{\"ref\":\"main\"}', '{}')",
      on: conn,
      with: [sqlight.text(ev.id)],
      expecting: decode.success(Nil),
    )
  insert_old_delivery_row(conn, "old-d-idem", "evt-old-idem")
  let assert Ok(Nil) = storage.migrate(conn)

  let assert Ok([new_delivery]) =
    storage.accept_with_payloads(
      conn,
      sample_event("evt-new-idem"),
      ["ci"],
      [Some("{\"keep\":true}")],
      2000,
      ["new-d-idem"],
    )
  assert new_delivery.payload == Some("{\"keep\":true}")

  // Re-running migrate on the migrated schema is a no-op and keeps payloads.
  let assert Ok(Nil) = storage.migrate(conn)
  let assert Ok(Nil) = storage.migrate(conn)
  let assert Ok(claimed) = storage.claim_due(conn, 2000, 10)
  assert list.length(claimed) == 2
  let assert Ok(old) = list.find(claimed, fn(d) { d.id == "old-d-idem" })
  let assert Ok(fresh) = list.find(claimed, fn(d) { d.id == "new-d-idem" })
  assert old.payload == None
  assert fresh.payload == Some("{\"keep\":true}")
}

fn table_column_names(conn: sqlight.Connection, table: String) -> List(String) {
  let assert Ok(columns) =
    sqlight.query(
      "pragma table_info(" <> table <> ")",
      on: conn,
      with: [],
      expecting: {
        use name <- decode.field(1, decode.string)
        decode.success(name)
      },
    )
  columns
}

pub fn ensure_text_column_handles_recheck_after_alter_error_test() {
  let assert Ok(conn) = storage.connect(":memory:")
  let assert Ok(Nil) = sqlight.exec("create table t (a text)", conn)

  // 不足列は ALTER で追加され、再実行は pragma 確認で冪等成功する。
  let assert Ok(Nil) =
    storage.ensure_text_column(
      conn,
      "t",
      "b",
      "alter table t add column b text",
    )
  assert table_column_names(conn, "t") == ["a", "b"]
  let assert Ok(Nil) =
    storage.ensure_text_column(
      conn,
      "t",
      "b",
      "alter table t add column b text",
    )

  // sqlight.exec は複文を実行し、1 文目で列追加後に 2 文目のエラーを返す。
  let assert Error(sqlight.SqlightError(message: probe_message, ..)) =
    sqlight.exec(
      "alter table t add column probe text; select * from missing_after_probe",
      conn,
    )
  assert string.contains(string.lowercase(probe_message), "no such table")
  assert table_column_names(conn, "t") == ["a", "b", "probe"]

  // エラー文字列が duplicate column name でなくても、ALTER 後に pragma を
  // 再確認して対象列が存在すれば冪等成功とする。
  let assert Ok(Nil) =
    storage.ensure_text_column(
      conn,
      "t",
      "c",
      "alter table t add column c text; select * from missing_after_alter",
    )
  assert table_column_names(conn, "t") == ["a", "b", "probe", "c"]

  // 実際の duplicate column name エラーでも、対象列が再確認できれば成功。
  let assert Ok(Nil) =
    storage.ensure_text_column(
      conn,
      "t",
      "d",
      "alter table t add column d text; alter table t add column d text",
    )
  assert table_column_names(conn, "t") == ["a", "b", "probe", "c", "d"]

  // duplicate column name を含むメッセージでも、対象列が存在しなければ
  // メッセージだけで成功扱いにはせず元のエラーを返す。
  let assert Error(sqlight.SqlightError(message: duplicate_message, ..)) =
    storage.ensure_text_column(
      conn,
      "t",
      "race_check_column",
      "alter table t add column b text",
    )
  assert string.contains(
    string.lowercase(duplicate_message),
    "duplicate column name",
  )

  // 対象列が追加されない通常の ALTER 失敗は元のエラーを返す。
  let assert Error(sqlight.SqlightError(message: message, ..)) =
    storage.ensure_text_column(
      conn,
      "missing_table",
      "x",
      "alter table missing_table add column x text",
    )
  assert string.contains(string.lowercase(message), "no such table")
}

/// ALTER エラー後の再確認判定はエラーメッセージに依存せず、再確認クエリ
/// 自体が失敗した場合も元の ALTER エラーを優先する。
pub fn ensure_column_after_alter_error_preserves_original_error_test() {
  let original =
    sqlight.SqlightError(sqlight.GenericError, "localized error message", -1)
  assert storage.ensure_column_after_alter_error(
      "claim_deadline_ms",
      original,
      fn() { Ok(["id", "claim_deadline_ms"]) },
    )
    == Ok(Nil)

  assert storage.ensure_column_after_alter_error(
      "claim_deadline_ms",
      original,
      fn() { Ok(["id", "payload"]) },
    )
    == Error(original)

  let recheck_error = sqlight.SqlightError(sqlight.Busy, "recheck failed", -1)
  assert storage.ensure_column_after_alter_error(
      "claim_deadline_ms",
      original,
      fn() { Error(recheck_error) },
    )
    == Error(original)

  let duplicate_error =
    sqlight.SqlightError(
      sqlight.GenericError,
      "duplicate column name: other",
      -1,
    )
  assert storage.ensure_column_after_alter_error(
      "claim_deadline_ms",
      duplicate_error,
      fn() { Ok(["other"]) },
    )
    == Error(duplicate_error)
}

// ---- I/O performance workstream: schema indexes, dynamic ops queries ----

fn index_names(conn: sqlight.Connection) -> List(String) {
  let assert Ok(rows) =
    sqlight.query(
      "select name from sqlite_master where type = 'index'",
      on: conn,
      with: [],
      expecting: {
        use name <- decode.field(0, decode.string)
        decode.success(name)
      },
    )
  list.sort(rows, by: string.compare)
}

pub fn ops_query_indexes_exist_and_legacy_migrate_is_idempotent_test() {
  use conn <- with_db
  let fresh = index_names(conn)
  list.each(
    [
      "idx_events_source_received_at",
      "idx_events_type_received_at",
      "idx_deliveries_destination_updated_at",
      "idx_deliveries_updated_at",
    ],
    fn(name) {
      assert list.contains(fresh, name)
    },
  )

  // payload 列も追加索引も無い旧 DB: migrate で索引が作られ、再実行しても
  // 同じ索引集合のまま冪等に成功し、既存行も読める。
  let assert Ok(legacy) = storage.connect(":memory:")
  let assert Ok(Nil) = sqlight.exec(old_deliveries_schema, legacy)
  let ev = sample_event("evt-legacy-index")
  let assert Ok(_) =
    sqlight.query(
      "insert into events
       (id, source, event_type, timestamp, received_at, payload, metadata)
       values (?, 'github', 'push', '2026-01-01T00:00:00.000Z', 1000,
               '{\"ref\":\"main\"}', '{}')",
      on: legacy,
      with: [sqlight.text(ev.id)],
      expecting: decode.success(Nil),
    )
  insert_old_delivery_row(legacy, "legacy-d", "evt-legacy-index")
  let before = index_names(legacy)
  assert !list.contains(before, "idx_events_source_received_at")
  assert !list.contains(before, "idx_events_type_received_at")
  assert !list.contains(before, "idx_deliveries_destination_updated_at")
  assert !list.contains(before, "idx_deliveries_updated_at")

  let assert Ok(Nil) = storage.migrate(legacy)
  let migrated = index_names(legacy)
  list.each(
    [
      "idx_events_source_received_at",
      "idx_events_type_received_at",
      "idx_deliveries_destination_updated_at",
      "idx_deliveries_updated_at",
    ],
    fn(name) {
      assert list.contains(migrated, name)
    },
  )
  let assert Ok(Nil) = storage.migrate(legacy)
  assert index_names(legacy) == migrated

  let assert Ok([event]) =
    storage.list_events(legacy, Some("github"), Some("push"), 10)
  assert event.id == "evt-legacy-index"
  let assert Ok([old]) = storage.list_deliveries(legacy, None, Some("ci"), 10)
  assert old.id == "legacy-d"
}

fn query_plan(
  conn: sqlight.Connection,
  sql: String,
  args: List(sqlight.Value),
) -> List(String) {
  let assert Ok(rows) =
    sqlight.query(
      "explain query plan " <> sql,
      on: conn,
      with: args,
      expecting: {
        use detail <- decode.field(3, decode.string)
        decode.success(detail)
      },
    )
  rows
}

fn plan_uses_index(details: List(String), name: String) -> Bool {
  list.any(details, fn(detail) { string.contains(detail, name) })
}

fn plan_has_temp_sort(details: List(String)) -> Bool {
  list.any(details, fn(detail) { string.contains(detail, "TEMP B-TREE") })
}

pub fn ops_list_filter_combinations_order_limit_and_indexes_test() {
  use conn <- with_db
  accept_at(conn, "e-1", "github", "push", "ci", 1000)
  accept_at(conn, "e-2", "github", "pull_request", "audit", 2000)
  accept_at(conn, "e-3", "gitlab", "push", "ci", 3000)
  accept_at(conn, "e-4", "gitlab", "push", "ci", 4000)

  // events: 4 通りのフィルタ + limit を新しい順で確認
  let assert Ok(rows) = storage.list_events(conn, None, None, 3)
  assert list.map(rows, fn(e) { e.id }) == ["e-4", "e-3", "e-2"]
  let assert Ok(rows) = storage.list_events(conn, Some("gitlab"), None, 1)
  assert list.map(rows, fn(e) { e.id }) == ["e-4"]
  let assert Ok(rows) = storage.list_events(conn, None, Some("push"), 2)
  assert list.map(rows, fn(e) { e.id }) == ["e-4", "e-3"]
  let assert Ok(rows) =
    storage.list_events(conn, Some("github"), Some("push"), 10)
  assert list.map(rows, fn(e) { e.id }) == ["e-1"]
  let assert Ok([]) = storage.list_events(conn, Some("github"), Some("push"), 0)
  // フィルタ値は SQL に埋め込まずバインドする
  let assert Ok([]) =
    storage.list_events(conn, Some("github' or '1'='1"), None, 10)
  let assert Ok([]) = storage.list_events(conn, None, Some("push' --"), 10)

  // deliveries: e-1 succeeded / e-2 retry_scheduled / e-3 dead_letter /
  // e-4 pending にし、status/destination の全組み合わせと limit を確認
  let assert Ok([c1]) = storage.claim_due(conn, 1000, 1)
  assert c1.id == "e-1-d"
  let assert Ok(1) = storage.mark_success(conn, c1.id, 1, 1500, c1.updated_at)
  let assert Ok([c2]) = storage.claim_due(conn, 2000, 1)
  assert c2.id == "e-2-d"
  let assert Ok(1) =
    storage.mark_retry(conn, c2.id, 1, 9000, "timeout", 2500, c2.updated_at)
  let assert Ok([c3]) = storage.claim_due(conn, 3000, 1)
  assert c3.id == "e-3-d"
  let assert Ok(1) =
    storage.mark_dead(conn, c3.id, 8, "boom", 3500, c3.updated_at)

  let assert Ok(all) = storage.list_deliveries(conn, None, None, 10)
  assert list.map(all, fn(d) { d.id }) == ["e-4-d", "e-3-d", "e-2-d", "e-1-d"]
  let assert Ok(pending) =
    storage.list_deliveries(conn, Some(storage.Pending), None, 10)
  assert list.map(pending, fn(d) { d.id }) == ["e-4-d"]
  let assert Ok(pending_ci) =
    storage.list_deliveries(conn, Some(storage.Pending), Some("ci"), 10)
  assert list.map(pending_ci, fn(d) { d.id }) == ["e-4-d"]
  let assert Ok(succeeded_ci) =
    storage.list_deliveries(conn, Some(storage.Succeeded), Some("ci"), 10)
  assert list.map(succeeded_ci, fn(d) { d.id }) == ["e-1-d"]
  let assert Ok([]) =
    storage.list_deliveries(conn, Some(storage.Succeeded), Some("audit"), 10)
  let assert Ok(retry_audit) =
    storage.list_deliveries(
      conn,
      Some(storage.RetryScheduled),
      Some("audit"),
      10,
    )
  assert list.map(retry_audit, fn(d) { d.id }) == ["e-2-d"]
  let assert Ok([]) =
    storage.list_deliveries(conn, Some(storage.RetryScheduled), Some("ci"), 10)
  let assert Ok(dead) =
    storage.list_deliveries(conn, Some(storage.DeadLetter), None, 1)
  assert list.map(dead, fn(d) { d.id }) == ["e-3-d"]
  let assert Ok([]) =
    storage.list_deliveries(conn, Some(storage.Delivering), None, 10)
  let assert Ok(ci_limited) = storage.list_deliveries(conn, None, Some("ci"), 2)
  assert list.map(ci_limited, fn(d) { d.id }) == ["e-4-d", "e-3-d"]
  let assert Ok([]) =
    storage.list_deliveries(conn, None, Some("ci' or '1'='1"), 10)
  let assert Ok([]) =
    storage.list_deliveries(conn, Some(storage.Pending), Some("ci"), 0)

  // 索引を使い、ORDER BY のための一時ソートをしない
  let events_all_plan =
    query_plan(conn, "select id from events order by received_at desc limit ?", [
      sqlight.int(10),
    ])
  assert plan_uses_index(events_all_plan, "idx_events_received_at")
  assert !plan_has_temp_sort(events_all_plan)
  let events_source_plan =
    query_plan(
      conn,
      "select id from events where source = ?
       order by received_at desc limit ?",
      [sqlight.text("github"), sqlight.int(10)],
    )
  assert plan_uses_index(events_source_plan, "idx_events_source_received_at")
  assert !plan_has_temp_sort(events_source_plan)
  let events_type_plan =
    query_plan(
      conn,
      "select id from events where event_type = ?
       order by received_at desc limit ?",
      [sqlight.text("push"), sqlight.int(10)],
    )
  assert plan_uses_index(events_type_plan, "idx_events_type_received_at")
  assert !plan_has_temp_sort(events_type_plan)
  let events_both_plan =
    query_plan(
      conn,
      "select id from events where source = ? and event_type = ?
       order by received_at desc limit ?",
      [sqlight.text("github"), sqlight.text("push"), sqlight.int(10)],
    )
  assert plan_uses_index(events_both_plan, "idx_events_source_received_at")
    || plan_uses_index(events_both_plan, "idx_events_type_received_at")
  assert !plan_has_temp_sort(events_both_plan)

  let deliveries_all_plan =
    query_plan(
      conn,
      "select id from deliveries order by updated_at desc limit ?",
      [sqlight.int(10)],
    )
  assert plan_uses_index(deliveries_all_plan, "idx_deliveries_updated_at")
  assert !plan_has_temp_sort(deliveries_all_plan)
  let deliveries_status_plan =
    query_plan(
      conn,
      "select id from deliveries where status = ?
       order by updated_at desc limit ?",
      [sqlight.text("pending"), sqlight.int(10)],
    )
  assert plan_uses_index(
    deliveries_status_plan,
    "idx_deliveries_status_updated_at",
  )
  assert !plan_has_temp_sort(deliveries_status_plan)
  let deliveries_destination_plan =
    query_plan(
      conn,
      "select id from deliveries where destination = ?
       order by updated_at desc limit ?",
      [sqlight.text("ci"), sqlight.int(10)],
    )
  assert plan_uses_index(
    deliveries_destination_plan,
    "idx_deliveries_destination_updated_at",
  )
  assert !plan_has_temp_sort(deliveries_destination_plan)
  let deliveries_both_plan =
    query_plan(
      conn,
      "select id from deliveries where status = ? and destination = ?
       order by updated_at desc limit ?",
      [sqlight.text("pending"), sqlight.text("ci"), sqlight.int(10)],
    )
  assert plan_uses_index(
      deliveries_both_plan,
      "idx_deliveries_status_updated_at",
    )
    || plan_uses_index(
      deliveries_both_plan,
      "idx_deliveries_destination_updated_at",
    )
  assert !plan_has_temp_sort(deliveries_both_plan)
}

pub fn filtered_list_queries_propagate_decode_errors_test() {
  use conn <- with_db
  insert_raw_event(conn, "evt-bad-filtered", "{bad", "{}")
  let assert Error(_) =
    storage.list_events(conn, Some("github"), Some("push"), 10)

  insert_event_at(conn, "evt-ok-filtered", 1000)
  insert_delivery_at(
    conn,
    "del-bad-filtered",
    "evt-ok-filtered",
    "ci",
    "bogus",
    1500,
  )
  let assert Error(_) = storage.list_deliveries(conn, None, Some("ci"), 10)
}

// ---- I/O performance workstream: prune dry-run parity and locking ----

fn with_seeded_db(
  seed: fn(sqlight.Connection) -> a,
  run: fn(sqlight.Connection) -> Nil,
) -> Nil {
  let assert Ok(conn) = storage.connect(":memory:")
  let assert Ok(Nil) = storage.migrate(conn)
  let _ = seed(conn)
  run(conn)
  let assert Ok(Nil) = sqlight.close(conn)
  Nil
}

fn assert_prune_dry_run_parity(
  conn: sqlight.Connection,
  now_ms: Int,
  retention: storage.Retention,
  expected: storage.PruneCounts,
) -> Nil {
  let assert Ok(dry) = storage.prune_dry_run(conn, now_ms, retention)
  assert dry == expected
  let assert Ok(dry_again) = storage.prune_dry_run(conn, now_ms, retention)
  assert dry_again == dry
  let assert Ok(live) = storage.prune(conn, now_ms, retention)
  assert live == dry
  let assert Ok(empty) = storage.prune(conn, now_ms, retention)
  assert empty == storage.PruneCounts(succeeded: 0, dead_letter: 0, events: 0)
  Nil
}

pub fn prune_dry_run_matches_live_prune_across_scenarios_test() {
  let now = 100 * day_ms
  let ago = fn(days: Int) { now - days * day_ms }
  let retention =
    storage.Retention(succeeded_days: 10, dead_letter_days: 30, events_days: 20)

  with_seeded_db(seed_prune_db, fn(conn) {
    assert_prune_dry_run_parity(
      conn,
      now,
      retention,
      storage.PruneCounts(succeeded: 2, dead_letter: 1, events: 3),
    )
  })

  // terminal Delivery の削除で Event が孤児になる組み合わせを含む
  with_seeded_db(
    fn(conn) {
      insert_event_at(conn, "e-orphan-by-succ", ago(30))
      insert_delivery_at(
        conn,
        "d-orphan-by-succ",
        "e-orphan-by-succ",
        "ci",
        "succeeded",
        ago(15),
      )
      insert_event_at(conn, "e-remain-by-pending", ago(30))
      insert_delivery_at(
        conn,
        "d-remain-by-succ",
        "e-remain-by-pending",
        "ci",
        "succeeded",
        ago(15),
      )
      insert_delivery_at(
        conn,
        "d-remain-by-pending",
        "e-remain-by-pending",
        "audit",
        "pending",
        ago(50),
      )
      insert_event_at(conn, "e-dead-new", ago(30))
      insert_delivery_at(
        conn,
        "d-dead-new-orphan",
        "e-dead-new",
        "ci",
        "dead_letter",
        ago(25),
      )
      insert_event_at(conn, "e-orphan-by-dead", ago(30))
      insert_delivery_at(
        conn,
        "d-orphan-by-dead",
        "e-orphan-by-dead",
        "ci",
        "dead_letter",
        ago(40),
      )
      insert_event_at(conn, "e-fresh-succ", ago(5))
      insert_delivery_at(
        conn,
        "d-fresh-succ",
        "e-fresh-succ",
        "ci",
        "succeeded",
        ago(15),
      )
      insert_event_at(conn, "e-old-orphan", ago(50))
      insert_event_at(conn, "e-edge-orphan", ago(20))
    },
    fn(conn) {
      assert_prune_dry_run_parity(
        conn,
        now,
        retention,
        storage.PruneCounts(succeeded: 3, dead_letter: 1, events: 3),
      )
      let assert Ok(pending) = storage.get_delivery(conn, "d-remain-by-pending")
      assert pending.status == storage.Pending
      let assert Ok(_) = storage.get_event(conn, "e-remain-by-pending")
      let assert Ok(_) = storage.get_event(conn, "e-edge-orphan")
      let assert Ok(_) = storage.get_event(conn, "e-fresh-succ")
      Nil
    },
  )

  // 混在 cutoff: succeeded 5 日 / dead_letter 50 日 / events 10 日
  let mixed =
    storage.Retention(succeeded_days: 5, dead_letter_days: 50, events_days: 10)
  with_seeded_db(
    fn(conn) {
      insert_event_at(conn, "m-e1", ago(20))
      insert_delivery_at(conn, "m-d1", "m-e1", "ci", "succeeded", ago(10))
      insert_event_at(conn, "m-e2", ago(12))
      insert_delivery_at(conn, "m-d2", "m-e2", "ci", "dead_letter", ago(60))
      insert_event_at(conn, "m-e3", ago(8))
      insert_delivery_at(conn, "m-d3", "m-e3", "ci", "succeeded", ago(10))
      insert_event_at(conn, "m-e4", ago(20))
      insert_delivery_at(conn, "m-d4-s", "m-e4", "ci", "succeeded", ago(10))
      insert_delivery_at(
        conn,
        "m-d4-d",
        "m-e4",
        "audit",
        "dead_letter",
        ago(60),
      )
      insert_event_at(conn, "m-e5", ago(20))
      insert_delivery_at(conn, "m-d5", "m-e5", "ci", "dead_letter", ago(30))
      insert_event_at(conn, "m-e6", ago(15))
    },
    fn(conn) {
      assert_prune_dry_run_parity(
        conn,
        now,
        mixed,
        storage.PruneCounts(succeeded: 3, dead_letter: 2, events: 4),
      )
    },
  )
}

pub fn prune_dry_run_with_events_days_zero_matches_live_test() {
  let now = 100 * day_ms
  let ago = fn(days: Int) { now - days * day_ms }
  let retention =
    storage.Retention(succeeded_days: 10, dead_letter_days: 0, events_days: 0)
  with_seeded_db(
    fn(conn) {
      insert_event_at(conn, "z-succ", ago(50))
      insert_delivery_at(conn, "z-d-succ", "z-succ", "ci", "succeeded", ago(40))
      insert_event_at(conn, "z-dead", ago(50))
      insert_delivery_at(
        conn,
        "z-d-dead",
        "z-dead",
        "ci",
        "dead_letter",
        ago(40),
      )
      insert_event_at(conn, "z-orphan", ago(50))
      insert_event_at(conn, "z-open", ago(50))
      insert_delivery_at(
        conn,
        "z-d-retry",
        "z-open",
        "ci",
        "retry_scheduled",
        ago(40),
      )
    },
    fn(conn) {
      assert_prune_dry_run_parity(
        conn,
        now,
        retention,
        storage.PruneCounts(succeeded: 1, dead_letter: 0, events: 0),
      )
      // events_days=0 なので孤児 Event も terminal 削除後の Event も残る
      let assert Ok(events) = storage.list_events(conn, None, None, 100)
      let ids = list.map(events, fn(e) { e.id })
      assert list.contains(ids, "z-succ")
      assert list.contains(ids, "z-dead")
      assert list.contains(ids, "z-orphan")
      assert list.contains(ids, "z-open")
      let assert Ok([retry]) =
        storage.list_deliveries(conn, Some(storage.RetryScheduled), None, 10)
      assert retry.id == "z-d-retry"
    },
  )
}

pub fn prune_dry_run_all_disabled_is_zero_test() {
  use conn <- with_db
  seed_prune_db(conn)
  let retention =
    storage.Retention(succeeded_days: 0, dead_letter_days: 0, events_days: 0)
  let assert Ok(dry) = storage.prune_dry_run(conn, 100 * day_ms, retention)
  assert dry == storage.PruneCounts(succeeded: 0, dead_letter: 0, events: 0)
  let assert Ok(live) = storage.prune(conn, 100 * day_ms, retention)
  assert live == dry
}

pub fn prune_dry_run_succeeds_while_writer_holds_lock_test() {
  let path = "tmp/vectum-prune-dryrun-lock-test.db"
  let _ = simplifile.create_directory("tmp")
  remove_db(path)
  let now = 100 * day_ms
  let ago = fn(days: Int) { now - days * day_ms }

  let assert Ok(conn) = storage.connect(path)
  let assert Ok(Nil) = storage.migrate(conn)
  insert_event_at(conn, "l-succ", ago(50))
  insert_delivery_at(conn, "l-d-succ", "l-succ", "ci", "succeeded", ago(40))
  insert_event_at(conn, "l-orphan", ago(60))

  let assert Ok(writer) = storage.connect(path)
  // dry-run 側の busy_timeout を短くし、write lock を取ろうとすれば
  // すぐ SQLITE_BUSY になるようにする。
  let assert Ok(Nil) = sqlight.exec("pragma busy_timeout = 50", conn)
  let assert Ok(Nil) = sqlight.exec("pragma busy_timeout = 50", writer)
  let assert Ok(Nil) = sqlight.exec("begin immediate", writer)
  let assert Ok(_) =
    sqlight.query(
      "insert into events
       (id, source, event_type, timestamp, received_at, payload, metadata)
       values ('l-uncommitted', 'github', 'push', 't', ?, '{}', '{}')",
      on: writer,
      with: [sqlight.int(now)],
      expecting: decode.success(Nil),
    )

  let retention =
    storage.Retention(succeeded_days: 10, dead_letter_days: 30, events_days: 20)
  let assert Ok(dry) = storage.prune_dry_run(conn, now, retention)
  // 未コミットの writer 行は見えず、commit 済みの削除対象だけを数える
  assert dry == storage.PruneCounts(succeeded: 1, dead_letter: 0, events: 2)

  let assert Ok(Nil) = sqlight.exec("rollback", writer)
  let assert Ok(Nil) = sqlight.close(writer)
  // dry-run は書き込んでいない
  let assert Ok(events) = storage.list_events(conn, None, None, 10)
  assert list.map(events, fn(e) { e.id }) == ["l-succ", "l-orphan"]
  let assert Ok(live) = storage.prune(conn, now, retention)
  assert live == dry
  let assert Ok(Nil) = sqlight.close(conn)
  remove_db(path)
}

// ---- Event Envelope snapshot (schema + storage read path) ----

fn event_columns(conn: sqlight.Connection) -> List(String) {
  let assert Ok(columns) =
    sqlight.query("pragma table_info(events)", on: conn, with: [], expecting: {
      use name <- decode.field(1, decode.string)
      decode.success(name)
    })
  columns
}

fn raw_event_envelope(conn: sqlight.Connection, id: String) -> Option(String) {
  let assert Ok(rows) =
    sqlight.query(
      "select envelope from events where id = ?",
      on: conn,
      with: [sqlight.text(id)],
      expecting: {
        use envelope <- decode.field(0, decode.optional(decode.string))
        decode.success(envelope)
      },
    )
  case rows {
    [value] -> value
    _ -> None
  }
}

pub fn accept_stores_event_envelope_and_new_schema_has_column_test() {
  use conn <- with_db
  assert list.contains(event_columns(conn), "envelope")
  let ev = sample_event("evt-env-new")
  let assert Ok([_]) = storage.accept(conn, ev, ["ci"], 1000, ["d-env-new"])
  assert raw_event_envelope(conn, "evt-env-new")
    == Some(event.envelope_string(ev))
  let assert Ok(body) = storage.get_event_body(conn, "evt-env-new")
  assert body == event.envelope_string(ev)

  let ev_payload = sample_event("evt-env-payload")
  let assert Ok([_]) =
    storage.accept_with_payloads(
      conn,
      ev_payload,
      ["ci"],
      [Some("{\"transformed\":true}")],
      2000,
      ["d-env-payload"],
    )
  let assert Ok(body_payload) = storage.get_event_body(conn, "evt-env-payload")
  assert body_payload == event.envelope_string(ev_payload)
}

pub fn migrate_adds_envelope_column_and_legacy_rows_fall_back_test() {
  let assert Ok(conn) = storage.connect(":memory:")
  let assert Ok(Nil) = sqlight.exec(old_deliveries_schema, conn)
  assert !list.contains(event_columns(conn), "envelope")
  let assert Ok(_) =
    sqlight.query(
      "insert into events
       (id, source, event_type, timestamp, received_at, payload, metadata)
       values ('evt-legacy-env', 'github', 'push',
               '2026-01-01T00:00:00.000Z', 1000,
               '{\"ref\":\"main\"}', '{}')",
      on: conn,
      with: [],
      expecting: decode.success(Nil),
    )

  let assert Ok(Nil) = storage.migrate(conn)
  assert list.contains(event_columns(conn), "envelope")
  assert raw_event_envelope(conn, "evt-legacy-env") == None
  let assert Ok(parsed) = storage.get_event(conn, "evt-legacy-env")
  let assert Ok(body) = storage.get_event_body(conn, "evt-legacy-env")
  assert body == event.envelope_string(parsed)

  // 再実行しても冪等で、既存行の fallback も壊さない。
  let assert Ok(Nil) = storage.migrate(conn)
  let assert Ok(Nil) = storage.migrate(conn)
  let assert Ok(body_again) = storage.get_event_body(conn, "evt-legacy-env")
  assert body_again == body
}

pub fn legacy_corrupt_rows_still_return_event_corrupt_test() {
  use conn <- with_db
  insert_raw_event(conn, "evt-body-bad-payload", "{not json", "{}")
  insert_raw_event(conn, "evt-body-bad-meta", "{\"a\": 1}", "{not json")
  assert raw_event_envelope(conn, "evt-body-bad-payload") == None
  let assert Error(storage.EventCorrupt(detail)) =
    storage.get_event_body(conn, "evt-body-bad-payload")
  assert string.contains(detail, "payload")
  let assert Error(storage.EventCorrupt(detail_meta)) =
    storage.get_event_body(conn, "evt-body-bad-meta")
  assert string.contains(detail_meta, "metadata")
  let assert Error(storage.EventNotFound) =
    storage.get_event_body(conn, "evt-body-missing")
}

pub fn stored_envelope_wins_over_corrupted_payload_and_metadata_test() {
  use conn <- with_db
  let ev = sample_event("evt-envelope-authority")
  let assert Ok([_]) =
    storage.accept(conn, ev, ["ci"], 1000, ["d-envelope-authority"])
  let assert Ok(Nil) =
    sqlight.exec(
      "update events
       set payload = '{broken', metadata = '{broken'
       where id = 'evt-envelope-authority'",
      conn,
    )
  // 既存 API の Event 復号は破損を検出するが、配送本文は保存済み
  // envelope snapshot をそのまま返し、payload/metadata を解析しない。
  let assert Error(storage.EventCorrupt(_)) =
    storage.get_event(conn, "evt-envelope-authority")
  let assert Ok(body) = storage.get_event_body(conn, "evt-envelope-authority")
  assert body == event.envelope_string(ev)
}

pub fn call_get_event_body_returns_typed_errors_and_snapshot_test() {
  let path = "tmp/vectum-event-body-read-test.db"
  let _ = simplifile.create_directory("tmp")
  remove_db(path)

  let assert Ok(conn) = storage.connect(path)
  let assert Ok(_) = storage.migrate(conn)
  insert_raw_event(conn, "evt-body-store-bad", "{broken", "{}")
  let ev = sample_event("evt-body-store-ok")
  let assert Ok(_) = storage.accept(conn, ev, ["ci"], 1000, ["d-body-ok"])
  let assert Ok(_) = sqlight.close(conn)

  let assert Ok(store) = storage.start(path)
  let assert Ok(body) = storage.call_get_event_body(store, "evt-body-store-ok")
  assert body == event.envelope_string(ev)
  let assert Error(storage.EventNotFound) =
    storage.call_get_event_body(store, "evt-body-store-missing")
  let assert Error(storage.EventCorrupt(detail)) =
    storage.call_get_event_body(store, "evt-body-store-bad")
  assert string.contains(detail, "payload")

  let assert Ok(store_pid) = process.subject_owner(store.subject)
  process.unlink(store_pid)
  process.kill(store_pid)
  assert wait_until(fn() { !process.is_alive(store_pid) }, 1000)
  let assert Error(storage.EventUnavailable(_)) =
    storage.call_get_event_body(store, "evt-body-store-ok")
  remove_db(path)
}

// ---- accept_many / coalescing ----

@external(erlang, "source_test_ffi", "range")
fn int_range(from: Int, to: Int) -> List(Int)

@external(erlang, "source_test_ffi", "suspend")
fn suspend(pid: process.Pid) -> Nil

@external(erlang, "source_test_ffi", "resume")
fn resume(pid: process.Pid) -> Nil

@external(erlang, "trace_ffi", "start_exec_trace")
fn trace_start(pid: process.Pid) -> process.Pid

@external(erlang, "trace_ffi", "stop_exec_trace")
fn trace_stop(target: process.Pid, collector: process.Pid) -> Nil

@external(erlang, "trace_ffi", "exec_counts")
fn trace_counts(collector: process.Pid) -> #(Int, Int, Int, Int)

@external(erlang, "trace_ffi", "wait_exec_count")
fn trace_wait(
  collector: process.Pid,
  which: String,
  min: Int,
  timeout_ms: Int,
) -> Bool

@external(erlang, "process_ffi", "message_queue_len")
fn message_queue_len(pid: process.Pid) -> Int

fn accept_item(
  event: event.Event,
  destinations: List(String),
  payloads: List(Option(String)),
  now_ms: Int,
  delivery_ids: List(String),
) -> storage.AcceptItem {
  storage.AcceptItem(event:, destinations:, payloads:, now_ms:, delivery_ids:)
}

fn is_constraint_error(error: sqlight.Error) -> Bool {
  case error {
    sqlight.SqlightError(code:, ..) ->
      case code {
        sqlight.Constraint
        | sqlight.ConstraintCheck
        | sqlight.ConstraintForeignkey
        | sqlight.ConstraintNotnull
        | sqlight.ConstraintPrimarykey
        | sqlight.ConstraintUnique -> True
        _ -> False
      }
  }
}

fn spawn_accept_call(
  store: storage.Store,
  event: event.Event,
  destinations: List(String),
  payloads: List(Option(String)),
  now_ms: Int,
  delivery_ids: List(String),
  replies: process.Subject(Result(List(storage.Delivery), sqlight.Error)),
) -> Nil {
  let _ =
    process.spawn_unlinked(fn() {
      let result =
        storage.call_accept_with_payloads(
          store,
          event,
          destinations,
          payloads,
          now_ms,
          delivery_ids,
        )
      process.send(replies, result)
      Nil
    })
  Nil
}

pub fn accept_many_empty_returns_ok_without_work_test() {
  use conn <- with_db
  let assert Ok([]) = storage.accept_many(conn, [])
  let assert Ok(0) = storage.count_pending(conn)
  // 接続はそのまま再利用できる。
  let assert Ok([_]) =
    storage.accept(conn, sample_event("evt-after-empty"), ["ci"], 1000, ["d-ae"])
  Nil
}

pub fn accept_many_commits_batch_with_dedup_payloads_and_envelopes_test() {
  use conn <- with_db
  let ev1 = sample_event("evt-many-1")
  let ev2 = sample_event("evt-many-2")
  let item1 =
    accept_item(
      ev1,
      ["ci", "audit", "ci"],
      [Some("payload-ci"), None, Some("payload-dup")],
      1000,
      ["dm-1", "dm-2", "dm-3"],
    )
  let item2 =
    accept_item(ev2, ["audit"], [Some("payload-audit-2")], 1100, ["dm-4"])
  let assert Ok([Ok(d1s), Ok(d2s)]) = storage.accept_many(conn, [item1, item2])
  assert list.map(d1s, fn(d) { #(d.event_id, d.destination, d.payload) })
    == [
      #("evt-many-1", "ci", Some("payload-ci")),
      #("evt-many-1", "audit", None),
    ]
  assert list.map(d2s, fn(d) { #(d.event_id, d.destination, d.payload) })
    == [#("evt-many-2", "audit", Some("payload-audit-2"))]
  let assert Ok(loaded1) = storage.get_event(conn, "evt-many-1")
  assert loaded1 == ev1
  let assert Ok(loaded2) = storage.get_event(conn, "evt-many-2")
  assert loaded2 == ev2
  assert raw_event_envelope(conn, "evt-many-1")
    == Some(event.envelope_string(ev1))
  assert raw_event_envelope(conn, "evt-many-2")
    == Some(event.envelope_string(ev2))
  let assert Ok(body1) = storage.get_event_body(conn, "evt-many-1")
  assert body1 == event.envelope_string(ev1)
  let assert Ok(body2) = storage.get_event_body(conn, "evt-many-2")
  assert body2 == event.envelope_string(ev2)
  let assert Ok(3) = storage.count_pending(conn)
  Nil
}

pub fn accept_many_malformed_items_are_item_level_misuse_test() {
  use conn <- with_db
  let good1 =
    accept_item(sample_event("evt-iso-good-1"), ["ci"], [Some("p")], 1000, [
      "d-iso-1",
    ])
  let bad_payload =
    accept_item(
      sample_event("evt-iso-bad-payload"),
      ["ci", "audit"],
      [Some("only")],
      1000,
      ["d-iso-2", "d-iso-3"],
    )
  let bad_ids =
    accept_item(
      sample_event("evt-iso-bad-ids"),
      ["ci", "audit"],
      [None, None],
      1000,
      ["only-one"],
    )
  let good2 = accept_item(sample_event("evt-iso-good-2"), [], [], 1000, [])
  let assert Ok([Ok(_), Error(payload_err), Error(ids_err), Ok([])]) =
    storage.accept_many(conn, [good1, bad_payload, bad_ids, good2])
  assert payload_err
    == sqlight.SqlightError(
      sqlight.Misuse,
      "payloads shorter than destinations",
      -1,
    )
  assert ids_err
    == sqlight.SqlightError(
      sqlight.Misuse,
      "delivery_ids shorter than destinations",
      -1,
    )
  let assert Ok(_) = storage.get_event(conn, "evt-iso-good-1")
  let assert Ok(_) = storage.get_event(conn, "evt-iso-good-2")
  let assert Error(storage.EventNotFound) =
    storage.get_event(conn, "evt-iso-bad-payload")
  let assert Error(storage.EventNotFound) =
    storage.get_event(conn, "evt-iso-bad-ids")
  Nil
}

pub fn accept_many_constraint_failure_isolates_items_test() {
  use conn <- with_db
  let existing = sample_event("evt-many-existing")
  let assert Ok([_]) = storage.accept(conn, existing, ["ci"], 900, ["d-exists"])
  let ok1 =
    accept_item(sample_event("evt-many-ok-1"), ["ci"], [None], 1000, ["d-ok-1"])
  let dup_event =
    accept_item(sample_event("evt-many-existing"), ["audit"], [None], 1000, [
      "d-dup-event",
    ])
  let dup_delivery =
    accept_item(sample_event("evt-many-ok-2"), ["audit"], [None], 1000, [
      "d-exists",
    ])
  let ok2 =
    accept_item(sample_event("evt-many-ok-3"), ["audit"], [None], 1000, [
      "d-ok-3",
    ])
  let assert Ok([Ok(_), Error(dup_event_err), Error(dup_delivery_err), Ok(_)]) =
    storage.accept_many(conn, [ok1, dup_event, dup_delivery, ok2])
  assert is_constraint_error(dup_event_err)
  assert is_constraint_error(dup_delivery_err)
  let assert Ok(_) = storage.get_event(conn, "evt-many-ok-1")
  let assert Ok(_) = storage.get_event(conn, "evt-many-ok-3")
  // dup_delivery の event insert も item transaction ごと巻き戻る。
  let assert Error(storage.EventNotFound) =
    storage.get_event(conn, "evt-many-ok-2")
  let assert Ok(existing_deliveries) =
    storage.list_event_deliveries(conn, "evt-many-existing")
  assert list.map(existing_deliveries, fn(d) { d.id }) == ["d-exists"]
  // 同一 batch 内の重複 event ID は先頭が勝ち、後続だけが Error になる。
  let same1 =
    accept_item(sample_event("evt-many-same"), ["ci"], [None], 1000, [
      "d-same-1",
    ])
  let same2 =
    accept_item(sample_event("evt-many-same"), ["ci"], [None], 1000, [
      "d-same-2",
    ])
  let assert Ok([Ok([d_same]), Error(same_err)]) =
    storage.accept_many(conn, [same1, same2])
  assert d_same.id == "d-same-1"
  assert is_constraint_error(same_err)
  let assert Ok(same_events) = storage.list_events(conn, None, None, 100)
  assert list.filter(same_events, fn(e) { e.id == "evt-many-same" })
    |> list.length
    == 1
  Nil
}

pub fn accept_many_non_constraint_error_rolls_back_and_reuses_connection_test() {
  use conn <- with_db
  let assert Ok(Nil) =
    sqlight.exec(
      "create trigger fail_batch_abort before insert on events
       when new.id = 'evt-abort-2'
       begin select raise(abort, 'batch abort'); end",
      conn,
    )
  let item1 =
    accept_item(sample_event("evt-abort-1"), ["ci"], [None], 1000, ["d-ab-1"])
  let item2 =
    accept_item(sample_event("evt-abort-2"), ["ci"], [None], 1000, ["d-ab-2"])
  let assert Error(error) = storage.accept_many(conn, [item1, item2])
  case error {
    sqlight.SqlightError(code: sqlight.ConstraintTrigger, ..) -> Nil
    _ -> panic as "expected non-isolated trigger abort error"
  }
  // batch 全体が 1 transaction なので item1 も残らない。
  let assert Error(storage.EventNotFound) =
    storage.get_event(conn, "evt-abort-1")
  let assert Error(storage.EventNotFound) =
    storage.get_event(conn, "evt-abort-2")
  let assert Ok(0) = storage.count_pending(conn)
  // trigger を外せば同じ接続で再利用できる。
  let assert Ok(Nil) = sqlight.exec("drop trigger fail_batch_abort", conn)
  let assert Ok([Ok(_), Ok(_)]) = storage.accept_many(conn, [item1, item2])
  let assert Ok(_) = storage.get_event(conn, "evt-abort-1")
  let assert Ok(_) = storage.get_event(conn, "evt-abort-2")
  Nil
}

pub fn accept_many_retry_is_idempotent_and_preserves_order_test() {
  use conn <- with_db
  let items = [
    accept_item(sample_event("evt-order-1"), ["ci"], [None], 1000, ["d-ord-1"]),
    accept_item(sample_event("evt-order-2"), ["ci"], [None], 1001, ["d-ord-2"]),
    accept_item(sample_event("evt-order-3"), ["ci"], [None], 1002, ["d-ord-3"]),
  ]
  let assert Ok([Ok([d1]), Ok([d2]), Ok([d3])]) =
    storage.accept_many(conn, items)
  assert #(d1.event_id, d2.event_id, d3.event_id)
    == #("evt-order-1", "evt-order-2", "evt-order-3")
  // 同じ batch を再投入しても重複せず、全件が制約 Error になる。
  let assert Ok([Error(e1), Error(e2), Error(e3)]) =
    storage.accept_many(conn, items)
  assert is_constraint_error(e1)
  assert is_constraint_error(e2)
  assert is_constraint_error(e3)
  let assert Ok(events) = storage.list_events(conn, None, None, 10)
  assert list.length(events) == 3
  let assert Ok(3) = storage.count_pending(conn)
  Nil
}

pub fn concurrent_accepts_coalesce_into_one_transaction_test() {
  let assert Ok(store) = storage.start(":memory:")
  let assert Ok(store_pid) = process.subject_owner(store.subject)
  let collector = trace_start(store_pid)
  let replies = process.new_subject()
  suspend(store_pid)
  list.each(int_range(0, 15), fn(n) {
    spawn_accept_call(
      store,
      sample_event("evt-c-" <> int.to_string(n)),
      ["ci"],
      [None],
      1000 + n,
      ["d-c-" <> int.to_string(n)],
      replies,
    )
  })
  assert wait_until(fn() { message_queue_len(store_pid) >= 16 }, 2000)
  resume(store_pid)
  let results =
    list.fold(int_range(0, 15), [], fn(acc, _) {
      case process.receive(replies, 5000) {
        Ok(result) -> [result, ..acc]
        Error(_) -> acc
      }
    })
  assert list.length(results) == 16
  assert list.all(results, fn(result) {
    case result {
      Ok(_) -> True
      Error(_) -> False
    }
  })
  assert trace_wait(collector, "commit", 1, 2000)
  process.sleep(40)
  let #(begins, commits, rollbacks, _) = trace_counts(collector)
  assert begins == 1
  assert commits == 1
  assert rollbacks == 0
  trace_stop(store_pid, collector)
  let assert Ok(events) = storage.call_list_events(store, None, None, 100)
  assert list.length(events) == 16
  process.unlink(store_pid)
  process.kill(store_pid)
  Nil
}

pub fn concurrent_accepts_over_cap_split_into_bounded_batches_test() {
  let assert Ok(store) = storage.start(":memory:")
  let assert Ok(store_pid) = process.subject_owner(store.subject)
  let collector = trace_start(store_pid)
  let replies = process.new_subject()
  let total = 33
  suspend(store_pid)
  list.each(int_range(0, total - 1), fn(n) {
    spawn_accept_call(
      store,
      sample_event("evt-cap-" <> int.to_string(n)),
      ["ci"],
      [None],
      2000 + n,
      ["d-cap-" <> int.to_string(n)],
      replies,
    )
  })
  assert wait_until(fn() { message_queue_len(store_pid) >= total }, 3000)
  resume(store_pid)
  let results =
    list.fold(int_range(1, total), [], fn(acc, _) {
      case process.receive(replies, 5000) {
        Ok(result) -> [result, ..acc]
        Error(_) -> acc
      }
    })
  assert list.length(results) == total
  assert list.all(results, fn(result) {
    case result {
      Ok(_) -> True
      Error(_) -> False
    }
  })
  assert trace_wait(collector, "commit", 2, 3000)
  process.sleep(40)
  let #(begins, commits, rollbacks, _) = trace_counts(collector)
  assert begins == 2
  assert commits == 2
  assert rollbacks == 0
  trace_stop(store_pid, collector)
  process.unlink(store_pid)
  process.kill(store_pid)
  Nil
}

pub fn concurrent_accepts_isolate_constraint_and_outer_errors_test() {
  // Constraint error は batch 内で隔離され、成功項目だけ commit される。
  let assert Ok(store) = storage.start(":memory:")
  let assert Ok(store_pid) = process.subject_owner(store.subject)
  let collector = trace_start(store_pid)
  let replies = process.new_subject()
  suspend(store_pid)
  spawn_accept_call(
    store,
    sample_event("evt-actor-same"),
    ["ci"],
    [None],
    1000,
    ["d-actor-same-1"],
    replies,
  )
  spawn_accept_call(
    store,
    sample_event("evt-actor-same"),
    ["ci"],
    [None],
    1001,
    ["d-actor-same-2"],
    replies,
  )
  spawn_accept_call(
    store,
    sample_event("evt-actor-fresh"),
    ["ci"],
    [None],
    1002,
    ["d-actor-fresh"],
    replies,
  )
  assert wait_until(fn() { message_queue_len(store_pid) >= 3 }, 2000)
  resume(store_pid)
  let results =
    list.fold(int_range(1, 3), [], fn(acc, _) {
      case process.receive(replies, 5000) {
        Ok(result) -> [result, ..acc]
        Error(_) -> acc
      }
    })
  assert list.length(results) == 3
  let oks =
    list.filter_map(results, fn(result) {
      case result {
        Ok([delivery]) -> Ok(delivery.event_id)
        _ -> Error(Nil)
      }
    })
  assert list.length(oks) == 2
  assert list.contains(oks, "evt-actor-same")
  assert list.contains(oks, "evt-actor-fresh")
  let errors =
    list.filter_map(results, fn(result) {
      case result {
        Error(error) -> Ok(error)
        Ok(_) -> Error(Nil)
      }
    })
  assert list.length(errors) == 1
  case list.first(errors) {
    Ok(error) -> {
      assert is_constraint_error(error)
      Nil
    }
    Error(_) -> panic as "expected constraint error"
  }
  assert trace_wait(collector, "commit", 2, 3000)
  process.sleep(30)
  let #(begins, commits, rollbacks, _) = trace_counts(collector)
  // 1 batch tx + 3 per-item fallback tx; 2 commit, 2 rollback.
  assert begins == 4
  assert commits == 2
  assert rollbacks == 2
  trace_stop(store_pid, collector)
  process.unlink(store_pid)
  process.kill(store_pid)

  // 非制約エラーは batch 全体を rollback し、待機中の全 caller に Error を返す。
  let path = "tmp/vectum-accept-coalesce-outer-error-test.db"
  let _ = simplifile.create_directory("tmp")
  remove_db(path)
  let assert Ok(conn) = storage.connect(path)
  let assert Ok(Nil) = storage.migrate(conn)
  let assert Ok(Nil) =
    sqlight.exec(
      "create trigger fail_coalesce_abort before insert on events
       when new.id = 'evt-coalesce-poison'
       begin select raise(abort, 'poison'); end",
      conn,
    )
  let assert Ok(Nil) = sqlight.close(conn)
  let assert Ok(store2) = storage.start(path)
  let assert Ok(store2_pid) = process.subject_owner(store2.subject)
  let replies2 = process.new_subject()
  suspend(store2_pid)
  spawn_accept_call(
    store2,
    sample_event("evt-coalesce-ok"),
    ["ci"],
    [None],
    1000,
    ["d-poison-ok"],
    replies2,
  )
  spawn_accept_call(
    store2,
    sample_event("evt-coalesce-poison"),
    ["ci"],
    [None],
    1001,
    ["d-poison-bad"],
    replies2,
  )
  assert wait_until(fn() { message_queue_len(store2_pid) >= 2 }, 2000)
  resume(store2_pid)
  let results2 =
    list.fold(int_range(1, 2), [], fn(acc, _) {
      case process.receive(replies2, 5000) {
        Ok(result) -> [result, ..acc]
        Error(_) -> acc
      }
    })
  assert list.length(results2) == 2
  assert list.all(results2, fn(result) {
    case result {
      Error(_) -> True
      Ok(_) -> False
    }
  })
  let assert Ok(events) = storage.call_list_events(store2, None, None, 10)
  assert events == []
  process.unlink(store2_pid)
  process.kill(store2_pid)
  remove_db(path)
  Nil
}

pub fn single_accept_stays_one_transaction_test() {
  let assert Ok(store) = storage.start(":memory:")
  let assert Ok(store_pid) = process.subject_owner(store.subject)
  let collector = trace_start(store_pid)
  let assert Ok([delivery]) =
    storage.call_accept_with_payloads(
      store,
      sample_event("evt-single-tx"),
      ["ci"],
      [None],
      1000,
      ["d-single-tx"],
    )
  assert delivery.destination == "ci"
  assert trace_wait(collector, "commit", 1, 2000)
  process.sleep(30)
  let #(begins, commits, rollbacks, _) = trace_counts(collector)
  assert begins == 1
  assert commits == 1
  assert rollbacks == 0
  trace_stop(store_pid, collector)
  process.unlink(store_pid)
  process.kill(store_pid)
  Nil
}

// ---- RPC timeout cancellation, mailbox discard, and claim deadlines ----

fn timeout_error() -> sqlight.Error {
  sqlight.SqlightError(sqlight.BusyTimeout, "storage call timeout", -1)
}

fn raw_claim_deadline(conn: sqlight.Connection, id: String) -> Option(Int) {
  let assert Ok(rows) =
    sqlight.query(
      "select claim_deadline_ms from deliveries where id = ?",
      on: conn,
      with: [sqlight.text(id)],
      expecting: {
        use value <- decode.field(0, decode.optional(decode.int))
        decode.success(value)
      },
    )
  case rows {
    [value] -> value
    _ -> None
  }
}

/// 呼出側タイムアウト後に fake store が遅延返信しても、呼出側の
/// メールボックスには残らず BusyTimeout が返ること。
pub fn call_timeout_discards_late_reply_from_delayed_store_test() {
  let baseline = message_queue_len(process.self())
  let ready: process.Subject(process.Subject(storage.Message)) =
    process.new_subject()
  let replied: process.Subject(Nil) = process.new_subject()
  let _ =
    process.spawn_unlinked(fn() {
      let subject: process.Subject(storage.Message) = process.new_subject()
      process.send(ready, subject)
      let reply = case process.receive(subject, 2000) {
        Ok(storage.Accept(reply:, ..)) -> reply
        _ -> panic as "expected Accept request"
      }
      process.sleep(80)
      process.send(reply, Ok([]))
      process.send(replied, Nil)
      Nil
    })
  let assert Ok(subject) = process.receive(ready, 1000)
  let store = storage.Store(subject)
  let timeout_ms = 30
  let deadline_ms = clock.now_ms() + timeout_ms
  let result =
    storage.call_with_timeout(store, timeout_ms, fn(reply) {
      storage.Accept(
        reply:,
        event: sample_event("evt-late-reply"),
        destinations: ["ci"],
        payloads: [None],
        now_ms: 1000,
        delivery_ids: ["d-late-reply"],
        deadline_ms:,
      )
    })
  assert result == Error(timeout_error())
  let assert Ok(Nil) = process.receive(replied, 2000)
  process.sleep(20)
  assert message_queue_len(process.self()) == baseline
}

/// 実 storage actor が停止中にタイムアウトした Accept は、再開後に
/// 期限切れとして破棄され、state を変更せず遅延返信も漏れないこと。
pub fn queued_accept_after_timeout_does_not_mutate_real_actor_test() {
  let assert Ok(store) = storage.start(":memory:")
  let assert Ok(store_pid) = process.subject_owner(store.subject)
  let baseline = message_queue_len(process.self())
  suspend(store_pid)
  let timeout_ms = 120
  let deadline_ms = clock.now_ms() + timeout_ms
  let result =
    storage.call_with_timeout(store, timeout_ms, fn(reply) {
      storage.Accept(
        reply:,
        event: sample_event("evt-timeout-real"),
        destinations: ["ci"],
        payloads: [None],
        now_ms: 1000,
        delivery_ids: ["d-timeout-real"],
        deadline_ms:,
      )
    })
  assert result == Error(timeout_error())
  assert wait_until(fn() { message_queue_len(store_pid) >= 1 }, 1000)
  assert message_queue_len(process.self()) == baseline
  resume(store_pid)
  let assert Ok(Nil) = storage.call_ping(store)
  assert storage.call_list_events(store, None, None, 10) == Ok([])
  assert storage.call_pending_count(store) == Ok(0)
  process.sleep(30)
  assert message_queue_len(process.self()) == baseline
  process.unlink(store_pid)
  process.kill(store_pid)
  assert wait_until(fn() { !process.is_alive(store_pid) }, 1000)
}

/// 期限切れの Accept / ClaimDue / PruneBatch / ReapStale は実行されず
/// BusyTimeout を返し、DB を変更しないこと。
pub fn expired_requests_reply_busy_timeout_without_mutation_test() {
  let path = "tmp/vectum-expired-rpc-test.db"
  let _ = simplifile.create_directory("tmp")
  remove_db(path)
  let now = 100 * day_ms
  let assert Ok(conn) = storage.connect(path)
  let assert Ok(Nil) = storage.migrate(conn)
  insert_event_at(conn, "e-rpc-pending", 1000)
  insert_delivery_at(
    conn,
    "d-rpc-pending",
    "e-rpc-pending",
    "ci",
    "pending",
    1000,
  )
  insert_event_at(conn, "e-rpc-old", 1000)
  insert_delivery_at(conn, "d-rpc-old", "e-rpc-old", "ci", "succeeded", 1000)
  insert_event_at(conn, "e-rpc-deliv", 1000)
  insert_delivery_at(
    conn,
    "d-rpc-deliv",
    "e-rpc-deliv",
    "ci",
    "delivering",
    1000,
  )
  let assert Ok(Nil) = sqlight.close(conn)

  let assert Ok(store) = storage.start(path)
  let assert Ok(store_pid) = process.subject_owner(store.subject)
  let accept_reply = process.new_subject()
  let claim_reply = process.new_subject()
  let prune_reply = process.new_subject()
  let reap_reply = process.new_subject()
  suspend(store_pid)
  process.send(
    store.subject,
    storage.Accept(
      reply: accept_reply,
      event: sample_event("evt-rpc-expired"),
      destinations: ["ci"],
      payloads: [None],
      now_ms: 1000,
      delivery_ids: ["d-rpc-expired"],
      deadline_ms: 0,
    ),
  )
  process.send(
    store.subject,
    storage.ClaimDue(
      reply: claim_reply,
      now_ms: now,
      limit: 10,
      deadlines: [#("ci", now + 100_000)],
      fallback_deadline_ms: Some(now + 100_000),
      deadline_ms: 0,
    ),
  )
  process.send(
    store.subject,
    storage.PruneBatch(
      reply: prune_reply,
      now_ms: now,
      retention: storage.Retention(1, 0, 0),
      limit: 10,
      deadline_ms: 0,
    ),
  )
  process.send(
    store.subject,
    storage.ReapStaleWithThresholds(
      reply: reap_reply,
      thresholds: [#("ci", 10_000)],
      fallback_ms: 10_000,
      now_ms: now,
      deadline_ms: 0,
    ),
  )
  resume(store_pid)
  assert process.receive(accept_reply, 2000) == Ok(Error(timeout_error()))
  assert process.receive(claim_reply, 2000) == Ok(Error(timeout_error()))
  assert process.receive(prune_reply, 2000) == Ok(Error(timeout_error()))
  assert process.receive(reap_reply, 2000) == Ok(Error(timeout_error()))

  let assert Ok(events) = storage.call_list_events(store, None, None, 10)
  let event_ids = list.map(events, fn(e) { e.id })
  assert list.sort(event_ids, by: string.compare)
    == ["e-rpc-deliv", "e-rpc-old", "e-rpc-pending"]
  let assert Ok(d_old) = storage.call_get_delivery(store, "d-rpc-old")
  assert d_old.status == storage.Succeeded
  let assert Ok(d_deliv) = storage.call_get_delivery(store, "d-rpc-deliv")
  assert d_deliv.status == storage.Delivering
  assert d_deliv.updated_at == 1000
  let assert Ok(d_pending) = storage.call_get_delivery(store, "d-rpc-pending")
  assert d_pending.status == storage.Pending

  process.unlink(store_pid)
  process.kill(store_pid)
  assert wait_until(fn() { !process.is_alive(store_pid) }, 1000)
  remove_db(path)
}

/// 同じ coalesced Accept バッチに期限切れと有効項目が混在しても、
/// 期限切れだけ BusyTimeout にして有効項目だけをコミットすること。
pub fn coalesced_accept_skips_mixed_expired_items_test() {
  let assert Ok(store) = storage.start(":memory:")
  let assert Ok(store_pid) = process.subject_owner(store.subject)
  let expired_1 = process.new_subject()
  let active = process.new_subject()
  let expired_2 = process.new_subject()
  suspend(store_pid)
  let future = clock.now_ms() + 10_000
  process.send(
    store.subject,
    storage.Accept(
      reply: expired_1,
      event: sample_event("evt-mix-expired-1"),
      destinations: ["ci"],
      payloads: [None],
      now_ms: 1000,
      delivery_ids: ["d-mix-expired-1"],
      deadline_ms: 0,
    ),
  )
  process.send(
    store.subject,
    storage.Accept(
      reply: active,
      event: sample_event("evt-mix-active"),
      destinations: ["ci"],
      payloads: [None],
      now_ms: 1000,
      delivery_ids: ["d-mix-active"],
      deadline_ms: future,
    ),
  )
  process.send(
    store.subject,
    storage.Accept(
      reply: expired_2,
      event: sample_event("evt-mix-expired-2"),
      destinations: ["ci"],
      payloads: [None],
      now_ms: 1000,
      delivery_ids: ["d-mix-expired-2"],
      deadline_ms: 0,
    ),
  )
  resume(store_pid)
  assert process.receive(expired_1, 2000) == Ok(Error(timeout_error()))
  assert process.receive(expired_2, 2000) == Ok(Error(timeout_error()))
  let assert Ok(Ok([delivery])) = process.receive(active, 2000)
  assert delivery.id == "d-mix-active"
  assert delivery.event_id == "evt-mix-active"
  let assert Ok(events) = storage.call_list_events(store, None, None, 10)
  assert list.map(events, fn(e) { e.id }) == ["evt-mix-active"]
  assert storage.call_pending_count(store) == Ok(1)
  process.unlink(store_pid)
  process.kill(store_pid)
  assert wait_until(fn() { !process.is_alive(store_pid) }, 1000)
}

/// coalesced Accept が全件期限切れならトランザクションを開始せず、
/// すべてに BusyTimeout を返して何も永続化しないこと。
pub fn coalesced_accept_all_expired_skips_transaction_test() {
  let assert Ok(store) = storage.start(":memory:")
  let assert Ok(store_pid) = process.subject_owner(store.subject)
  let collector = trace_start(store_pid)
  let reply_1 = process.new_subject()
  let reply_2 = process.new_subject()
  suspend(store_pid)
  process.send(
    store.subject,
    storage.Accept(
      reply: reply_1,
      event: sample_event("evt-all-expired-1"),
      destinations: ["ci"],
      payloads: [None],
      now_ms: 1000,
      delivery_ids: ["d-all-expired-1"],
      deadline_ms: 0,
    ),
  )
  process.send(
    store.subject,
    storage.Accept(
      reply: reply_2,
      event: sample_event("evt-all-expired-2"),
      destinations: ["ci"],
      payloads: [None],
      now_ms: 1000,
      delivery_ids: ["d-all-expired-2"],
      deadline_ms: 0,
    ),
  )
  resume(store_pid)
  assert process.receive(reply_1, 2000) == Ok(Error(timeout_error()))
  assert process.receive(reply_2, 2000) == Ok(Error(timeout_error()))
  process.sleep(20)
  let #(begins, commits, rollbacks, _) = trace_counts(collector)
  trace_stop(store_pid, collector)
  assert begins == 0
  assert commits == 0
  assert rollbacks == 0
  assert storage.call_list_events(store, None, None, 10) == Ok([])
  assert storage.call_pending_count(store) == Ok(0)
  process.unlink(store_pid)
  process.kill(store_pid)
  assert wait_until(fn() { !process.is_alive(store_pid) }, 1000)
}

pub fn migration_adds_nullable_claim_deadline_idempotently_test() {
  let assert Ok(conn) = storage.connect(":memory:")
  let assert Ok(Nil) = sqlight.exec(old_deliveries_schema, conn)
  assert !list.contains(
    table_column_names(conn, "deliveries"),
    "claim_deadline_ms",
  )
  let assert Ok(_) =
    sqlight.query(
      "insert into events
       (id, source, event_type, timestamp, received_at, payload, metadata)
       values ('evt-old-dl', 'github', 'push',
               '2026-01-01T00:00:00.000Z', 1000,
               '{\"ref\":\"main\"}', '{}')",
      on: conn,
      with: [],
      expecting: decode.success(Nil),
    )
  insert_old_delivery_row(conn, "old-dl", "evt-old-dl")
  let assert Ok(Nil) = storage.migrate(conn)
  assert list.contains(
    table_column_names(conn, "deliveries"),
    "claim_deadline_ms",
  )
  assert raw_claim_deadline(conn, "old-dl") == None
  let assert Ok(Nil) = storage.migrate(conn)
  let assert Ok(Nil) = storage.migrate(conn)
  assert raw_claim_deadline(conn, "old-dl") == None
  let assert Ok([old]) = storage.claim_due(conn, 1000, 10)
  assert old.id == "old-dl"
}

pub fn claim_due_with_deadlines_honors_deadlines_and_clears_on_terminal_test() {
  use conn <- with_db
  let assert Ok(_) =
    storage.accept(conn, sample_event("evt-deadline"), ["fast", "slow"], 1000, [
      "d-dl-fast",
      "d-dl-slow",
    ])
  assert storage.claim_budget_ms(5000)
    == 5000 + 2 * storage.call_timeout_ms + storage.claim_budget_margin_ms
  let fast_deadline = storage.claim_deadline_at(1000, 5000)
  let slow_deadline = storage.claim_deadline_at(1000, 60_000)
  let assert Ok(claimed) =
    storage.claim_due_with_deadlines(
      conn,
      1000,
      10,
      [#("fast", fast_deadline), #("slow", slow_deadline)],
      slow_deadline,
    )
  assert list.length(claimed) == 2
  assert raw_claim_deadline(conn, "d-dl-fast") == Some(fast_deadline)
  assert raw_claim_deadline(conn, "d-dl-slow") == Some(slow_deadline)

  let thresholds = [#("fast", 10_000), #("slow", 120_000)]
  // 旧来の閾値(updated_at+10s)は過ぎているが claim 期限内なので reap しない
  let assert Ok(0) =
    storage.reap_stale_delivering_with_thresholds(
      conn,
      thresholds,
      120_000,
      fast_deadline - 1,
    )
  assert raw_claim_deadline(conn, "d-dl-fast") == Some(fast_deadline)
  let assert Ok(1) =
    storage.reap_stale_delivering_with_thresholds(
      conn,
      thresholds,
      120_000,
      fast_deadline,
    )
  let assert Ok(d_fast) = storage.get_delivery(conn, "d-dl-fast")
  assert d_fast.status == storage.Pending
  assert raw_claim_deadline(conn, "d-dl-fast") == None
  let assert Ok(d_slow) = storage.get_delivery(conn, "d-dl-slow")
  assert d_slow.status == storage.Delivering
  let assert Ok(1) =
    storage.reap_stale_delivering_with_thresholds(
      conn,
      thresholds,
      120_000,
      slow_deadline,
    )

  // Mark 系は claim_deadline_ms をクリアする。
  let assert Ok(reclaimed) =
    storage.claim_due_with_deadlines(
      conn,
      2000,
      10,
      [#("fast", 50_000)],
      60_000,
    )
  let assert Ok(fast_again) =
    list.find(reclaimed, fn(d) { d.id == "d-dl-fast" })
  assert raw_claim_deadline(conn, "d-dl-fast") == Some(50_000)
  assert raw_claim_deadline(conn, "d-dl-slow") == Some(60_000)
  let assert Ok(1) =
    storage.mark_retry(
      conn,
      fast_again.id,
      1,
      9000,
      "retry",
      2000,
      fast_again.updated_at,
    )
  assert raw_claim_deadline(conn, "d-dl-fast") == None
  assert raw_claim_deadline(conn, "d-dl-slow") == Some(60_000)
  let assert Ok([retried]) =
    storage.claim_due_with_deadlines(
      conn,
      9000,
      10,
      [#("fast", 70_000)],
      70_000,
    )
  assert retried.id == "d-dl-fast"
  let assert Ok(1) =
    storage.mark_success(conn, retried.id, 2, 9001, retried.updated_at)
  assert raw_claim_deadline(conn, "d-dl-fast") == None

  let assert Ok(_) =
    storage.accept(conn, sample_event("evt-deadline-dead"), ["fast"], 10_000, [
      "d-dl-dead",
    ])
  let assert Ok([dead_claim]) =
    storage.claim_due_with_deadlines(
      conn,
      10_000,
      10,
      [#("fast", 80_000)],
      80_000,
    )
  assert raw_claim_deadline(conn, "d-dl-dead") == Some(80_000)
  let assert Ok(1) =
    storage.mark_dead(
      conn,
      dead_claim.id,
      1,
      "dead",
      10_001,
      dead_claim.updated_at,
    )
  assert raw_claim_deadline(conn, "d-dl-dead") == None
  let assert Ok(1) = storage.retry_dead(conn, "d-dl-dead", 10_002)
  assert raw_claim_deadline(conn, "d-dl-dead") == None

  let assert Ok([recover_claim]) =
    storage.claim_due_with_deadlines(
      conn,
      10_002,
      10,
      [#("fast", 90_000)],
      90_000,
    )
  assert raw_claim_deadline(conn, "d-dl-dead") == Some(90_000)
  let assert Ok(_) = storage.recover(conn, 10_003)
  let assert Ok(d_dead) = storage.get_delivery(conn, "d-dl-dead")
  assert d_dead.status == storage.Pending
  assert raw_claim_deadline(conn, "d-dl-dead") == None
  let _ = recover_claim
  Nil
}

pub fn legacy_null_claim_deadline_falls_back_to_threshold_test() {
  use conn <- with_db
  let assert Ok(_) =
    storage.accept(conn, sample_event("evt-legacy-dl"), ["ci"], 1000, [
      "d-legacy-dl",
    ])
  let assert Ok([claimed]) = storage.claim_due(conn, 1000, 10)
  assert raw_claim_deadline(conn, claimed.id) == None
  let assert Ok(0) =
    storage.reap_stale_delivering_with_thresholds(
      conn,
      [#("ci", 10_000)],
      10_000,
      claimed.updated_at + 9999,
    )
  let assert Ok(1) =
    storage.reap_stale_delivering_with_thresholds(
      conn,
      [#("ci", 10_000)],
      10_000,
      claimed.updated_at + 10_000,
    )
  let assert Ok(row) = storage.get_delivery(conn, claimed.id)
  assert row.status == storage.Pending

  insert_event_at(conn, "e-null-dl", 2000)
  insert_delivery_at(
    conn,
    "d-null-dl",
    "e-null-dl",
    "unknown",
    "delivering",
    2000,
  )
  assert raw_claim_deadline(conn, "d-null-dl") == None
  let assert Ok(0) =
    storage.reap_stale_delivering_with_thresholds(
      conn,
      [#("ci", 10_000)],
      50_000,
      51_999,
    )
  let assert Ok(1) =
    storage.reap_stale_delivering_with_thresholds(
      conn,
      [#("ci", 10_000)],
      50_000,
      52_000,
    )
  let assert Ok(d_null) = storage.get_delivery(conn, "d-null-dl")
  assert d_null.status == storage.Pending
}

// ---- read-only WAL sidecar behavior ----

/// checkpoint 済みで -wal/-shm が無い WAL モード DB を読み取り専用で開いても、
/// dry-run を含め sidecar を作成せず、DB とディレクトリのファイル状態を変えないこと。
pub fn readonly_prune_dry_run_does_not_create_wal_sidecars_test() {
  let dir = "tmp/vectum-readonly-no-sidecars-test"
  let path = dir <> "/router.db"
  let _ = simplifile.create_directory("tmp")
  let _ = simplifile.delete(dir)
  let assert Ok(_) = simplifile.create_directory_all(dir)

  let assert Ok(conn) = storage.connect(path)
  let assert Ok(Nil) = storage.migrate(conn)
  let assert Ok([_]) =
    storage.accept(conn, sample_event("evt-ro-nosidecar"), ["ci"], 1000, [
      "ro-nosidecar",
    ])
  let assert Ok([claimed]) = storage.claim_due(conn, 1000, 10)
  let assert Ok(1) =
    storage.mark_success(conn, claimed.id, 1, 1500, claimed.updated_at)
  let assert Ok(_) = sqlight.exec("pragma wal_checkpoint(truncate)", conn)
  let assert Ok(Nil) = sqlight.close(conn)
  // checkpoint 済みの WAL DB 本体だけにする(sidecar は存在しない)。
  let _ =
    simplifile.delete_all([
      path <> "-wal",
      path <> "-shm",
      path <> "-journal",
    ])
  let assert Ok(["router.db"]) = simplifile.read_directory(dir)
  let assert Ok(info_before) = simplifile.file_info(path)
  let assert Ok(dir_before) = simplifile.file_info(dir)

  let assert Ok(store) = storage.start_readonly(path)
  let assert Ok(events) = storage.call_list_events(store, None, None, 10)
  assert list.map(events, fn(e) { e.id }) == ["evt-ro-nosidecar"]
  let retention =
    storage.Retention(succeeded_days: 1, dead_letter_days: 0, events_days: 1)
  let assert Ok(counts) =
    storage.call_prune_dry_run(store, 5 * day_ms, retention)
  assert counts == storage.PruneCounts(succeeded: 1, dead_letter: 0, events: 1)
  // 接続が開いている間も sidecar が作られていないこと。
  let assert Ok(["router.db"]) = simplifile.read_directory(dir)
  assert simplifile.is_file(path <> "-wal") == Ok(False)
  assert simplifile.is_file(path <> "-shm") == Ok(False)
  let assert Ok(store_pid) = process.subject_owner(store.subject)
  process.unlink(store_pid)
  process.kill(store_pid)
  assert wait_until(fn() { !process.is_alive(store_pid) }, 1000)

  // dry-run・読み取り後に WAL/SHM/journal が作られていないこと。
  let assert Ok(["router.db"]) = simplifile.read_directory(dir)
  assert simplifile.is_file(path <> "-wal") == Ok(False)
  assert simplifile.is_file(path <> "-shm") == Ok(False)
  assert simplifile.is_file(path <> "-journal") == Ok(False)
  let assert Ok(info_after) = simplifile.file_info(path)
  let assert Ok(dir_after) = simplifile.file_info(dir)
  assert info_after.size == info_before.size
  assert info_after.inode == info_before.inode
  assert info_after.mtime_seconds == info_before.mtime_seconds
  assert dir_after.mtime_seconds == dir_before.mtime_seconds

  let _ =
    simplifile.delete_all([
      path,
      path <> "-wal",
      path <> "-shm",
      path <> "-journal",
    ])
  let _ = simplifile.delete(dir)
}

/// WAL sidecar に未 checkpoint の commit 済みデータがある場合、
/// 読み取り専用ストアは immutable で古い本体だけを見ず、WAL の最新行を読めること。
pub fn readonly_store_reads_committed_wal_content_test() {
  let dir = "tmp/vectum-readonly-wal-content-test"
  let path = dir <> "/router.db"
  let snap_dir = "tmp/vectum-readonly-wal-snapshot-test"
  let snap = snap_dir <> "/router.db"
  let _ = simplifile.create_directory("tmp")
  let _ = simplifile.delete(dir)
  let _ = simplifile.delete(snap_dir)
  let assert Ok(_) = simplifile.create_directory_all(dir)
  let assert Ok(_) = simplifile.create_directory_all(snap_dir)

  // writer 接続を開いたまま WAL にだけ commit を残す。
  let assert Ok(writer) = storage.connect(path)
  let assert Ok(Nil) = storage.migrate(writer)
  let assert Ok(Nil) = sqlight.exec("pragma wal_autocheckpoint = 0", writer)
  let assert Ok([_]) =
    storage.accept(writer, sample_event("evt-wal-base"), ["ci"], 1000, [
      "d-wal-base",
    ])
  let assert Ok(Nil) = sqlight.exec("pragma wal_checkpoint(truncate)", writer)
  let assert Ok([_]) =
    storage.accept(writer, sample_event("evt-wal-recent"), ["ci"], 2000, [
      "d-wal-recent",
    ])
  let assert Ok(wal_info) = simplifile.file_info(path <> "-wal")
  assert wal_info.size > 0

  // WAL + SHM が実在する状態で読み取り専用接続が最新行を見えること。
  let assert Ok(store) = storage.start_readonly(path)
  let assert Ok(events) = storage.call_list_events(store, None, None, 10)
  let ids = list.map(events, fn(e) { e.id })
  assert list.contains(ids, "evt-wal-base")
  assert list.contains(ids, "evt-wal-recent")
  let assert Ok(store_pid) = process.subject_owner(store.subject)
  process.unlink(store_pid)
  process.kill(store_pid)
  assert wait_until(fn() { !process.is_alive(store_pid) }, 1000)

  // WAL だけをコピーした SHM 無しのスナップショットでも、WAL の commit 済み
  // データを失わずに読めること(immutable ではなく mode=ro を選ぶ)。
  let assert Ok(_) = simplifile.copy_file(path, snap)
  let assert Ok(_) = simplifile.copy_file(path <> "-wal", snap <> "-wal")
  assert simplifile.is_file(snap <> "-shm") == Ok(False)
  let assert Ok(ro) = storage.connect_readonly(snap)
  let assert Ok(snap_events) = storage.list_events(ro, None, None, 10)
  let snap_ids = list.map(snap_events, fn(e) { e.id })
  assert list.contains(snap_ids, "evt-wal-base")
  assert list.contains(snap_ids, "evt-wal-recent")
  let assert Ok(Nil) = sqlight.close(ro)

  let assert Ok(Nil) = sqlight.close(writer)
  let _ =
    simplifile.delete_all([
      path,
      path <> "-wal",
      path <> "-shm",
      path <> "-journal",
      snap,
      snap <> "-wal",
      snap <> "-shm",
      snap <> "-journal",
    ])
  let _ = simplifile.delete(dir)
  let _ = simplifile.delete(snap_dir)
}
