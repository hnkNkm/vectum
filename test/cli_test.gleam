import gleam/dict
import gleam/dynamic/decode
import gleam/erlang/process
import gleam/int
import gleam/list
import gleam/option.{None, Some}
import gleam/string
import simplifile
import sqlight
import vectum/app
import vectum/cli
import vectum/clock
import vectum/env
import vectum/event
import vectum/replay
import vectum/storage.{Delivery}

@external(erlang, "log_capture_ffi", "capture")
fn capture_output(body: fn() -> Nil) -> String

@external(erlang, "fs_ffi", "chmod")
fn chmod(path: String, mode: Int) -> Result(Nil, String)

pub fn parse_run_and_validate_test() {
  let assert cli.Run("router.toml") = cli.parse([])
  let assert cli.Run("x.toml") = cli.parse(["run", "--config", "x.toml"])
  let assert cli.Validate("x.toml") =
    cli.parse(["validate", "--config", "x.toml"])
  let assert cli.Help = cli.parse(["--help"])
}

pub fn help_subcommand_validates_flags_test() {
  let assert cli.Help = cli.parse(["help"])
  let assert cli.Help = cli.parse(["-h"])
  let assert cli.Help = cli.parse(["--help"])
  // グローバルな --config は既存規約どおり受理する。
  let assert cli.Help = cli.parse(["--config", "x.toml", "help"])
  let assert cli.Help = cli.parse(["help", "--config=x.toml"])

  // prune / list 専用フラグや未知の位置引数は Usage エラー。
  let assert cli.Usage(_) = cli.parse(["help", "--json"])
  let assert cli.Usage(_) = cli.parse(["--json", "--help"])
  let assert cli.Usage(_) = cli.parse(["help", "--source", "x"])
  let assert cli.Usage(_) = cli.parse(["-h", "--dry-run"])
  let assert cli.Usage(_) = cli.parse(["--limit", "5", "help"])
  let assert cli.Usage(_) = cli.parse(["help", "extra"])
}

pub fn parse_dead_letter_commands_test() {
  let assert cli.DeadList("db.toml") =
    cli.parse(["dead", "list", "--config", "db.toml"])
  let assert cli.DeadRetry("router.toml", "d1") =
    cli.parse(["dead", "retry", "d1"])
  let assert cli.DeadDelete("c.toml", "d2") =
    cli.parse(["dead", "delete", "d2", "--config", "c.toml"])
}

pub fn parse_config_equals_and_leading_flag_test() {
  let assert cli.Run("x.toml") = cli.parse(["run", "--config=x.toml"])
  let assert cli.Run("x.toml") = cli.parse(["--config", "x.toml", "run"])
  let assert cli.Validate("v.toml") = cli.parse(["--config=v.toml", "validate"])
  let assert cli.DeadRetry("c.toml", "d2") =
    cli.parse(["dead", "retry", "--config", "c.toml", "d2"])
  let assert cli.DeadList("db.toml") =
    cli.parse(["dead", "list", "--config=db.toml"])
}

pub fn format_dead_table_test() {
  assert cli.format_dead([]) == "no dead-letter deliveries"
  let row =
    Delivery(
      id: "d1",
      event_id: "e1",
      destination: "audit",
      status: storage.DeadLetter,
      attempts: 8,
      next_attempt_at: 1,
      last_attempt_at: Some(1),
      last_error: Some("timeout"),
      created_at: 1,
      updated_at: 1,
      payload: None,
    )
  let text = cli.format_dead([row])
  assert string.contains(text, "d1")
  assert string.contains(text, "timeout")
}

/// --- #31: read-only ops CLI ---
pub fn parse_read_only_commands_test() {
  let assert cli.Status("db.toml") =
    cli.parse(["status", "--config", "db.toml"])
  let assert cli.Status("x.toml") = cli.parse(["--config=x.toml", "status"])

  let assert cli.EventsList("router.toml", None, None, 50) =
    cli.parse(["events", "list"])
  let assert cli.EventsList("c.toml", Some("github"), Some("push"), 7) =
    cli.parse([
      "events",
      "list",
      "--config",
      "c.toml",
      "--source",
      "github",
      "--type",
      "push",
      "--limit",
      "7",
    ])
  let assert cli.EventsList("c.toml", Some("github"), None, 3) =
    cli.parse([
      "events",
      "list",
      "--source=github",
      "--limit=3",
      "--config=c.toml",
    ])
  let assert cli.EventsShow("router.toml", "evt-1") =
    cli.parse(["events", "show", "evt-1"])

  let assert cli.DeliveriesList("router.toml", None, None, 50) =
    cli.parse(["deliveries", "list"])
  let assert cli.DeliveriesList(
    "db.toml",
    Some(storage.RetryScheduled),
    Some("ci"),
    100,
  ) =
    cli.parse([
      "deliveries",
      "list",
      "--config",
      "db.toml",
      "--status",
      "retry_scheduled",
      "--destination",
      "ci",
      "--limit",
      "100",
    ])
  let assert cli.DeliveriesShow("c.toml", "del-9") =
    cli.parse(["deliveries", "show", "del-9", "--config", "c.toml"])
}

pub fn parse_all_delivery_status_values_test() {
  let assert cli.DeliveriesList("router.toml", Some(storage.Pending), None, 50) =
    cli.parse(["deliveries", "list", "--status", "pending"])
  let assert cli.DeliveriesList(
    "router.toml",
    Some(storage.Delivering),
    None,
    50,
  ) = cli.parse(["deliveries", "list", "--status", "delivering"])
  let assert cli.DeliveriesList(
    "router.toml",
    Some(storage.RetryScheduled),
    None,
    50,
  ) = cli.parse(["deliveries", "list", "--status", "retry_scheduled"])
  let assert cli.DeliveriesList(
    "router.toml",
    Some(storage.Succeeded),
    None,
    50,
  ) = cli.parse(["deliveries", "list", "--status", "succeeded"])
  let assert cli.DeliveriesList(
    "router.toml",
    Some(storage.DeadLetter),
    None,
    50,
  ) = cli.parse(["deliveries", "list", "--status", "dead_letter"])
}

pub fn parse_limit_bounds_test() {
  // 既定 50・上限 1000 に clamp
  let assert cli.EventsList("router.toml", None, None, 50) =
    cli.parse(["events", "list"])
  let assert cli.EventsList("router.toml", None, None, 1000) =
    cli.parse(["events", "list", "--limit", "5000"])
  let assert cli.EventsList("router.toml", None, None, 1000) =
    cli.parse(["events", "list", "--limit", "1000"])
  let assert cli.EventsList("router.toml", None, None, 1) =
    cli.parse(["events", "list", "--limit", "1"])
  // 範囲外・非整数は Usage
  let assert cli.Usage(_) = cli.parse(["events", "list", "--limit", "0"])
  let assert cli.Usage(_) = cli.parse(["events", "list", "--limit", "-3"])
  let assert cli.Usage(_) = cli.parse(["events", "list", "--limit", "abc"])
}

pub fn parse_rejects_invalid_status_and_unexpected_flags_test() {
  let assert cli.Usage(_) =
    cli.parse(["deliveries", "list", "--status", "bogus"])
  // show / status / run は絞り込みフラグを受け付けない
  let assert cli.Usage(_) =
    cli.parse(["events", "show", "e1", "--source", "github"])
  let assert cli.Usage(_) = cli.parse(["status", "--limit", "5"])
  let assert cli.Usage(_) =
    cli.parse(["deliveries", "show", "d1", "--destination", "ci"])
  let assert cli.Usage(_) = cli.parse(["run", "--source", "x"])
  // list でも無関係なフラグは拒否
  let assert cli.Usage(_) = cli.parse(["events", "list", "--destination", "ci"])
  let assert cli.Usage(_) =
    cli.parse(["deliveries", "list", "--source", "github"])
}

pub fn parse_rejects_missing_flag_values_test() {
  let assert cli.Usage(message) =
    cli.parse(["events", "show", "--source", "--config", "router.toml"])
  assert string.contains(message, "missing value for --source")

  let assert cli.Usage(_) = cli.parse(["events", "show", "--source"])
  let assert cli.Usage(_) =
    cli.parse(["events", "list", "--source", "--type", "push"])
  let assert cli.Usage(_) = cli.parse(["deliveries", "list", "--status"])
  let assert cli.Usage(_) = cli.parse(["deliveries", "list", "--destination"])
  let assert cli.Usage(_) =
    cli.parse(["events", "list", "--limit", "--config", "router.toml"])
  let assert cli.Usage(_) = cli.parse(["status", "--config"])
  let assert cli.Usage(_) =
    cli.parse(["--config", "--source", "x", "events", "list"])
}

pub fn help_text_lists_read_only_commands_test() {
  let text = cli.help_text()
  assert string.contains(text, "vectum status")
  assert string.contains(text, "vectum events list")
  assert string.contains(text, "vectum events show")
  assert string.contains(text, "vectum deliveries list")
  assert string.contains(text, "vectum deliveries show")
  assert string.contains(text, "--limit")
}

// --- #30: prune ---
pub fn parse_prune_commands_test() {
  let assert cli.Prune("router.toml", False, False, False) =
    cli.parse(["prune"])
  let assert cli.Prune("router.toml", True, False, False) =
    cli.parse(["prune", "--dry-run"])
  let assert cli.Prune("c.toml", True, False, False) =
    cli.parse(["prune", "--dry-run", "--config", "c.toml"])
  let assert cli.Prune("c.toml", True, False, False) =
    cli.parse(["--config=c.toml", "prune", "--dry-run"])
  let assert cli.Prune("router.toml", False, False, False) =
    cli.parse(["prune", "--config", "router.toml"])
  let assert cli.Prune("router.toml", False, True, False) =
    cli.parse(["prune", "--json"])
  let assert cli.Prune("router.toml", False, False, True) =
    cli.parse(["prune", "--progress"])
  let assert cli.Prune("c.toml", True, True, True) =
    cli.parse(["--config=c.toml", "prune", "--dry-run", "--json", "--progress"])
}

pub fn parse_rejects_flags_on_prune_test() {
  // prune は --dry-run / --json / --progress 以外のフラグを受け付けない
  let assert cli.Usage(_) = cli.parse(["prune", "--limit", "5"])
  let assert cli.Usage(_) = cli.parse(["prune", "--dry-run", "--source", "x"])
  let assert cli.Usage(_) = cli.parse(["prune", "extra-arg"])
  // 他コマンドは prune 用フラグを受け付けない
  let assert cli.Usage(_) = cli.parse(["run", "--dry-run"])
  let assert cli.Usage(_) = cli.parse(["run", "--json"])
  let assert cli.Usage(_) = cli.parse(["status", "--progress"])
  let assert cli.Usage(_) = cli.parse(["events", "list", "--json"])
  let assert cli.Usage(_) = cli.parse(["deliveries", "list", "--progress"])
}

pub fn help_text_lists_prune_test() {
  let text = cli.help_text()
  assert string.contains(text, "vectum prune")
  assert string.contains(text, "--dry-run")
  assert string.contains(text, "--json")
  assert string.contains(text, "--progress")
}

pub fn format_prune_output_test() {
  let counts = storage.PruneCounts(succeeded: 3, dead_letter: 1, events: 2)
  let real = cli.format_prune(counts, False)
  assert string.contains(real, "succeeded_deliveries\t3")
  assert string.contains(real, "dead_letter_deliveries\t1")
  assert string.contains(real, "events\t2")
  assert string.contains(real, "deleted 4 deliveries and 2 events")

  let dry = cli.format_prune(counts, True)
  assert string.contains(dry, "would delete 4 deliveries and 2 events")
  assert string.contains(dry, "no changes made")

  let zero =
    cli.format_prune(
      storage.PruneCounts(succeeded: 0, dead_letter: 0, events: 0),
      True,
    )
  assert string.contains(zero, "would delete 0 deliveries and 0 events")
}

pub fn format_prune_json_and_progress_test() {
  let counts = storage.PruneCounts(succeeded: 3, dead_letter: 1, events: 2)
  assert cli.format_prune_json(counts, False)
    == "{\"dry_run\":false,\"succeeded\":3,\"dead_letter\":1,\"events\":2}"
  assert cli.format_prune_json(counts, True)
    == "{\"dry_run\":true,\"succeeded\":3,\"dead_letter\":1,\"events\":2}"
  assert cli.format_prune_progress(counts)
    == "prune progress: succeeded=3 dead_letter=1 events=2"
}

fn sample_event(id: String) {
  event.Event(
    id:,
    source: "github",
    event_type: "push",
    timestamp: "2026-01-01T00:00:00.000Z",
    data: event.Object(dict.from_list([#("ref", event.String("main"))])),
    metadata: dict.new(),
  )
}

fn sample_delivery(id: String) {
  Delivery(
    id:,
    event_id: "e1",
    destination: "ci",
    status: storage.RetryScheduled,
    attempts: 3,
    next_attempt_at: 5000,
    last_attempt_at: Some(4000),
    last_error: Some("timeout"),
    created_at: 1000,
    updated_at: 4000,
    payload: None,
  )
}

pub fn format_events_output_test() {
  assert cli.format_events([]) == "no events"
  let text = cli.format_events([sample_event("evt-1")])
  assert string.contains(text, "id\tsource\ttype\ttime\tpayload")
  assert string.contains(text, "evt-1")
  assert string.contains(text, "github")
  assert string.contains(text, "push")
  assert string.contains(text, "main")
}

pub fn format_deliveries_output_test() {
  assert cli.format_deliveries([]) == "no deliveries"
  let text = cli.format_deliveries([sample_delivery("del-1")])
  assert string.contains(text, "del-1")
  assert string.contains(text, "retry_scheduled")
  assert string.contains(text, "timeout")
  assert string.contains(text, "e1")
  // last_attempt_at / last_error の列がある
  assert string.contains(text, "last_attempt_at")
  assert string.contains(text, "last_error")
}

pub fn format_event_show_contains_event_and_deliveries_test() {
  let text =
    cli.format_event_show(sample_event("evt-1"), [sample_delivery("del-1")])
  assert string.contains(text, "event:")
  assert string.contains(text, "deliveries:")
  assert string.contains(text, "evt-1")
  assert string.contains(text, "del-1")
}

pub fn format_status_output_test() {
  let snapshot =
    storage.StatusSnapshot(
      counts: [#(storage.Pending, 2), #(storage.Succeeded, 5)],
      oldest_open_since_ms: Some(123_456),
    )
  let text = cli.format_status("/data/router.db", snapshot, 163_456)
  assert string.contains(text, "storage_path\t/data/router.db")
  // 5 status すべて行がある(0 も明示)
  assert string.contains(text, "pending\t2")
  assert string.contains(text, "delivering\t0")
  assert string.contains(text, "retry_scheduled\t0")
  assert string.contains(text, "succeeded\t5")
  assert string.contains(text, "dead_letter\t0")
  // 未完了合計は pending + delivering + retry_scheduled
  assert string.contains(text, "pending_total\t2")
  // age = (163456 - 123456) / 1000 = 40 秒
  assert string.contains(text, "oldest_open_since_ms\t123456")
  assert string.contains(text, "oldest_open_age_s\t40")

  let empty = storage.StatusSnapshot(counts: [], oldest_open_since_ms: None)
  let text2 = cli.format_status("p.db", empty, 200_000)
  assert string.contains(text2, "oldest_open_since_ms") == False
  assert string.contains(text2, "oldest_open_age_s") == False
}

// --- #80: prune CLI の実 DB dry-run / live テスト ---

fn remove_cli_prune_files(path: String) -> Nil {
  let _ = simplifile.delete(path)
  let _ = simplifile.delete(path <> "-wal")
  let _ = simplifile.delete(path <> "-shm")
  let _ = simplifile.delete(path <> "-journal")
  Nil
}

fn scalar(conn: sqlight.Connection, sql: String) -> Int {
  let assert Ok(rows) =
    sqlight.query(sql, on: conn, with: [], expecting: {
      use n <- decode.field(0, decode.int)
      decode.success(n)
    })
  case rows {
    [n] -> n
    _ -> 0
  }
}

fn seed_cli_prune_db(conn: sqlight.Connection, now_ms: Int) -> Nil {
  let old = now_ms - 2 * 86_400_000
  let insert_event = fn(id: String, received_at: Int) {
    let assert Ok(_) =
      sqlight.query(
        "insert into events
         (id, source, event_type, timestamp, received_at, payload, metadata)
         values (?, 'internal', 'ping', '2026-01-01T00:00:00.000Z', ?, '{}', '{}')",
        on: conn,
        with: [sqlight.text(id), sqlight.int(received_at)],
        expecting: decode.success(Nil),
      )
    Nil
  }
  let insert_delivery = fn(
    id: String,
    event_id: String,
    status: String,
    updated_at: Int,
  ) {
    let assert Ok(_) =
      sqlight.query(
        "insert into deliveries
         (id, event_id, destination, status, attempts, next_attempt_at,
          last_attempt_at, last_error, created_at, updated_at)
         values (?, ?, 'audit', ?, 0, 0, null, null, ?, ?)",
        on: conn,
        with: [
          sqlight.text(id),
          sqlight.text(event_id),
          sqlight.text(status),
          sqlight.int(updated_at),
          sqlight.int(updated_at),
        ],
        expecting: decode.success(Nil),
      )
    Nil
  }

  insert_event("e-succ-old", old)
  insert_delivery("d-succ-old", "e-succ-old", "succeeded", old)
  insert_event("e-dead-old", old)
  insert_delivery("d-dead-old", "e-dead-old", "dead_letter", old)
  // 保護対象: delivering / pending は古くても残る
  insert_event("e-deliv-old", old)
  insert_delivery("d-deliv-old", "e-deliv-old", "delivering", old)
  insert_event("e-pending-old", old)
  insert_delivery("d-pending-old", "e-pending-old", "pending", old)
  // 新しい terminal 行は残る
  insert_event("e-fresh", now_ms)
  insert_delivery("d-fresh", "e-fresh", "succeeded", now_ms)
  // 古い孤児 Event は削除対象
  insert_event("e-orphan-old", old)
  Nil
}

/// #80: 実 DB に対して `vectum prune --dry-run` が件数のみ表示して削除せず、
/// 続く live 実行が期限切れ terminal 行と孤児 Event だけ削除し、protected
/// 行 (`delivering` / `pending`) を残すこと。
pub fn cli_prune_dry_run_and_live_on_real_db_test() {
  let config_path = "tmp/vectum-cli-prune-test.toml"
  let db_path = "tmp/vectum-cli-prune-test.db"
  let _ = simplifile.create_directory("tmp")
  remove_cli_prune_files(db_path)
  let _ = simplifile.delete(config_path)

  let config_text =
    "
[storage]
path = \"tmp/vectum-cli-prune-test.db\"

[retention]
succeeded_days = 1
dead_letter_days = 1
events_days = 1
"
  let assert Ok(_) = simplifile.write(config_path, config_text)

  let now = clock.now_ms()
  let assert Ok(conn) = storage.connect(db_path)
  let assert Ok(_) = storage.migrate(conn)
  seed_cli_prune_db(conn, now)
  let assert Ok(_) = sqlight.close(conn)

  let dry_output =
    capture_output(fn() {
      app.run_command(["prune", "--dry-run", "--config", config_path])
      Nil
    })
  assert string.contains(dry_output, "succeeded_deliveries\t1")
  assert string.contains(dry_output, "dead_letter_deliveries\t1")
  assert string.contains(dry_output, "events\t3")
  assert string.contains(dry_output, "would delete 2 deliveries and 3 events")
  assert string.contains(dry_output, "no changes made")

  // dry-run は 1 行も変更しない
  let assert Ok(check) = sqlight.open(db_path)
  assert scalar(check, "select count(*) from deliveries") == 5
  assert scalar(check, "select count(*) from events") == 6
  let assert Ok(_) = sqlight.close(check)

  let live_output =
    capture_output(fn() {
      app.run_command(["prune", "--config", config_path])
      Nil
    })
  assert string.contains(live_output, "deleted 2 deliveries and 3 events")

  let assert Ok(after) = sqlight.open(db_path)
  assert scalar(after, "select count(*) from deliveries") == 3
  assert scalar(after, "select count(*) from events") == 3
  // protected 行とその Event は残る
  assert scalar(
      after,
      "select count(*) from deliveries where id = 'd-deliv-old' and status = 'delivering'",
    )
    == 1
  assert scalar(
      after,
      "select count(*) from deliveries where id = 'd-pending-old' and status = 'pending'",
    )
    == 1
  assert scalar(after, "select count(*) from events where id = 'e-deliv-old'")
    == 1
  assert scalar(after, "select count(*) from events where id = 'e-pending-old'")
    == 1
  assert scalar(after, "select count(*) from events where id = 'e-succ-old'")
    == 0
  assert scalar(after, "select count(*) from events where id = 'e-orphan-old'")
    == 0
  let assert Ok(_) = sqlight.close(after)

  let _ = simplifile.delete(config_path)
  remove_cli_prune_files(db_path)
}

/// `--json` は dry-run / live の結果を 1 行 JSON で stdout に出し、
/// `--progress` はライブ実行の進捗を stderr に出すだけで stdout を汚さない。
pub fn cli_prune_json_and_progress_flags_on_real_db_test() {
  let config_path = "tmp/vectum-cli-prune-json-test.toml"
  let db_path = "tmp/vectum-cli-prune-json-test.db"
  let _ = simplifile.create_directory("tmp")
  remove_cli_prune_files(db_path)
  let _ = simplifile.delete(config_path)

  let config_text =
    "
[storage]
path = \"tmp/vectum-cli-prune-json-test.db\"

[retention]
succeeded_days = 1
dead_letter_days = 1
events_days = 1
"
  let assert Ok(_) = simplifile.write(config_path, config_text)

  let now = clock.now_ms()
  let assert Ok(conn) = storage.connect(db_path)
  let assert Ok(_) = storage.migrate(conn)
  seed_cli_prune_db(conn, now)
  let assert Ok(_) = sqlight.close(conn)

  let dry_json =
    capture_output(fn() {
      app.run_command([
        "prune",
        "--dry-run",
        "--json",
        "--progress",
        "--config",
        config_path,
      ])
      Nil
    })
  assert string.trim(dry_json)
    == "{\"dry_run\":true,\"succeeded\":1,\"dead_letter\":1,\"events\":3}"
  assert !string.contains(dry_json, "succeeded_deliveries")
  assert !string.contains(dry_json, "prune progress")

  let assert Ok(check) = sqlight.open(db_path)
  assert scalar(check, "select count(*) from deliveries") == 5
  assert scalar(check, "select count(*) from events") == 6
  let assert Ok(_) = sqlight.close(check)

  let live_json =
    capture_output(fn() {
      app.run_command([
        "prune",
        "--json",
        "--progress",
        "--config",
        config_path,
      ])
      Nil
    })
  assert string.trim(live_json)
    == "{\"dry_run\":false,\"succeeded\":1,\"dead_letter\":1,\"events\":3}"
  assert !string.contains(live_json, "prune progress")
  assert !string.contains(live_json, "succeeded_deliveries")

  let assert Ok(after) = sqlight.open(db_path)
  assert scalar(after, "select count(*) from deliveries") == 3
  assert scalar(after, "select count(*) from events") == 3
  let assert Ok(_) = sqlight.close(after)

  let _ = simplifile.delete(config_path)
  remove_cli_prune_files(db_path)
}

/// retention 未設定でも `--json` は 0 件の JSON オブジェクトを返す
/// (人間向けの "no retention configured" メッセージは既定出力のみ)。
pub fn cli_prune_json_without_retention_outputs_zero_counts_test() {
  let config_path = "tmp/vectum-cli-prune-json-no-retention-test.toml"
  let db_path = "tmp/vectum-cli-prune-json-no-retention-test.db"
  let _ = simplifile.create_directory("tmp")
  remove_cli_prune_files(db_path)
  let _ = simplifile.delete(config_path)
  let config_text =
    "
[storage]
path = \"tmp/vectum-cli-prune-json-no-retention-test.db\"
"
  let assert Ok(_) = simplifile.write(config_path, config_text)

  let output =
    capture_output(fn() {
      app.run_command(["prune", "--json", "--config", config_path])
      Nil
    })
  assert string.trim(output)
    == "{\"dry_run\":false,\"succeeded\":0,\"dead_letter\":0,\"events\":0}"
  assert !string.contains(output, "no retention configured")

  let _ = simplifile.delete(config_path)
  remove_cli_prune_files(db_path)
}

/// 500 件を超える古い succeeded 行を 1 トランザクションで seed する。
/// 1 イベントに destination の異なる Delivery を多数ぶら下げ、最後に
/// 全 Delivery が消えたら孤児 Event も削除対象になる。
fn seed_cli_large_prune_db(
  conn: sqlight.Connection,
  now_ms: Int,
  count: Int,
) -> Nil {
  let old = now_ms - 2 * 86_400_000
  let assert Ok(Nil) = sqlight.exec("begin immediate", conn)
  let assert Ok(_) =
    sqlight.query(
      "insert into events
       (id, source, event_type, timestamp, received_at, payload, metadata)
       values ('e-large', 'internal', 'ping', '2026-01-01T00:00:00.000Z', ?, '{}', '{}')",
      on: conn,
      with: [sqlight.int(old)],
      expecting: decode.success(Nil),
    )
  seed_cli_large_prune_rows(conn, old, 1, count)
  let assert Ok(Nil) = sqlight.exec("commit", conn)
  Nil
}

fn seed_cli_large_prune_rows(
  conn: sqlight.Connection,
  old: Int,
  i: Int,
  count: Int,
) -> Nil {
  case i > count {
    True -> Nil
    False -> {
      let id = "d-large-" <> int.to_string(i)
      let destination = "dest-" <> int.to_string(i)
      let assert Ok(_) =
        sqlight.query(
          "insert into deliveries
           (id, event_id, destination, status, attempts, next_attempt_at,
            last_attempt_at, last_error, created_at, updated_at)
           values (?, 'e-large', ?, 'succeeded', 0, 0, null, null, ?, ?)",
          on: conn,
          with: [
            sqlight.text(id),
            sqlight.text(destination),
            sqlight.int(old),
            sqlight.int(old + i),
          ],
          expecting: decode.success(Nil),
        )
      seed_cli_large_prune_rows(conn, old, i + 1, count)
    }
  }
}

/// 手動 prune は 500 件ずつ複数バッチで実行し、合計件数は従来の
/// 一括 prune と同じ表示になる。最後の short batch で孤児 Event も消える。
pub fn cli_prune_live_runs_multiple_batches_and_totals_match_test() {
  let config_path = "tmp/vectum-cli-prune-large-test.toml"
  let db_path = "tmp/vectum-cli-prune-large-test.db"
  let _ = simplifile.create_directory("tmp")
  remove_cli_prune_files(db_path)
  let _ = simplifile.delete(config_path)

  let total = storage.prune_batch_size + 1
  let config_text =
    "
[storage]
path = \"tmp/vectum-cli-prune-large-test.db\"

[retention]
succeeded_days = 1
dead_letter_days = 0
events_days = 1
"
  let assert Ok(_) = simplifile.write(config_path, config_text)

  let now = clock.now_ms()
  let assert Ok(conn) = storage.connect(db_path)
  let assert Ok(_) = storage.migrate(conn)
  seed_cli_large_prune_db(conn, now, total)
  let assert Ok(_) = sqlight.close(conn)

  let dry_output =
    capture_output(fn() {
      app.run_command(["prune", "--dry-run", "--config", config_path])
      Nil
    })
  assert string.contains(
    dry_output,
    "would delete "
      <> int.to_string(total)
      <> " deliveries and 1 events (dry-run; no changes made)",
  )
  let assert Ok(check) = sqlight.open(db_path)
  assert scalar(check, "select count(*) from deliveries") == total
  assert scalar(check, "select count(*) from events") == 1
  let assert Ok(_) = sqlight.close(check)

  let live_output =
    capture_output(fn() {
      app.run_command(["prune", "--config", config_path])
      Nil
    })
  assert string.contains(
    live_output,
    "succeeded_deliveries\t" <> int.to_string(total),
  )
  assert string.contains(
    live_output,
    "deleted " <> int.to_string(total) <> " deliveries and 1 events",
  )
  let assert Ok(after) = sqlight.open(db_path)
  assert scalar(after, "select count(*) from deliveries") == 0
  assert scalar(after, "select count(*) from events") == 0
  let assert Ok(_) = sqlight.close(after)

  let _ = simplifile.delete(config_path)
  remove_cli_prune_files(db_path)
}

fn receive_prune_batch(
  queue: process.Subject(Result(storage.PruneBatchOutcome, sqlight.Error)),
) -> Result(storage.PruneBatchOutcome, sqlight.Error) {
  case process.receive(queue, 1000) {
    Ok(result) -> result
    Error(_) ->
      Error(sqlight.SqlightError(
        sqlight.GenericError,
        "prune batch queue timeout",
        -1,
      ))
  }
}

/// `prune_batch_loop_with_progress` は成功した各バッチ後に累計件数で
/// コールバックを呼び、最終結果も累計と一致する。
pub fn prune_batch_loop_with_progress_reports_cumulative_counts_test() {
  let queue = process.new_subject()
  let progress = process.new_subject()
  let first =
    storage.PruneBatchOutcome(
      counts: storage.PruneCounts(succeeded: 2, dead_letter: 1, events: 0),
      more: True,
    )
  let second =
    storage.PruneBatchOutcome(
      counts: storage.PruneCounts(succeeded: 1, dead_letter: 1, events: 2),
      more: False,
    )
  process.send(queue, Ok(first))
  process.send(queue, Ok(second))
  let result =
    app.prune_batch_loop_with_progress(
      fn() { receive_prune_batch(queue) },
      storage.PruneCounts(succeeded: 0, dead_letter: 0, events: 0),
      fn(counts) { process.send(progress, counts) },
    )
  assert result
    == Ok(storage.PruneCounts(succeeded: 3, dead_letter: 2, events: 2))
  assert process.receive(progress, 100)
    == Ok(storage.PruneCounts(succeeded: 2, dead_letter: 1, events: 0))
  assert process.receive(progress, 100)
    == Ok(storage.PruneCounts(succeeded: 3, dead_letter: 2, events: 2))
  assert process.receive(progress, 50) == Error(Nil)
}

/// 途中失敗時はコミット済みバッチの累計件数とエラーを返し、失敗バッチでは
/// 進捗コールバックを呼ばない。
pub fn prune_batch_loop_with_progress_stops_on_partial_failure_test() {
  let queue = process.new_subject()
  let progress = process.new_subject()
  let first =
    storage.PruneBatchOutcome(
      counts: storage.PruneCounts(succeeded: 2, dead_letter: 1, events: 1),
      more: True,
    )
  let failure =
    sqlight.SqlightError(sqlight.GenericError, "injected batch failure", -1)
  process.send(queue, Ok(first))
  process.send(queue, Error(failure))
  let result =
    app.prune_batch_loop_with_progress(
      fn() { receive_prune_batch(queue) },
      storage.PruneCounts(succeeded: 0, dead_letter: 0, events: 0),
      fn(counts) { process.send(progress, counts) },
    )
  assert result
    == Error(#(
      storage.PruneCounts(succeeded: 2, dead_letter: 1, events: 1),
      failure,
    ))
  assert process.receive(progress, 100)
    == Ok(storage.PruneCounts(succeeded: 2, dead_letter: 1, events: 1))
  assert process.receive(progress, 50) == Error(Nil)
}

/// バッチ途中で storage エラーになった場合、ループは成功扱いせず
/// コミット済みの partial counts とエラーを返し、CLI メッセージにも
/// 部分削除件数が入る。SQLite trigger で 2 バッチ目だけを失敗させる。
pub fn prune_batch_loop_reports_partial_counts_on_mid_run_failure_test() {
  let db_path = "tmp/vectum-cli-prune-fail-test.db"
  let _ = simplifile.create_directory("tmp")
  remove_cli_prune_files(db_path)
  let now = 100 * 86_400_000
  let total = storage.prune_batch_size + 1
  let assert Ok(conn) = storage.connect(db_path)
  let assert Ok(_) = storage.migrate(conn)
  seed_cli_large_prune_db(conn, now, total)
  let fail_id = "d-large-" <> int.to_string(total)
  let assert Ok(_) =
    sqlight.query("create trigger fail_second_batch before delete on deliveries
       when old.id = '" <> fail_id <> "'
       begin select raise(abort, 'injected batch failure'); end", on: conn, with: [], expecting: decode.success(
      Nil,
    ))

  let retention =
    storage.Retention(succeeded_days: 1, dead_letter_days: 0, events_days: 1)
  let result =
    app.prune_batch_loop(
      fn() {
        storage.prune_batch(conn, now, retention, storage.prune_batch_size)
      },
      storage.PruneCounts(succeeded: 0, dead_letter: 0, events: 0),
    )
  case result {
    Ok(_) -> panic as "expected second batch to fail"
    Error(#(partial, error)) -> {
      assert partial
        == storage.PruneCounts(
          succeeded: storage.prune_batch_size,
          dead_letter: 0,
          events: 0,
        )
      let message = app.prune_partial_failure_message(partial, error)
      assert string.contains(
        message,
        "partially deleted "
          <> int.to_string(storage.prune_batch_size)
          <> " deliveries and 0 events",
      )
      assert string.contains(message, "injected batch failure")
    }
  }
  // 1 バッチ目はコミット済み、失敗した 2 バッチ目はロールバック済み
  assert scalar(conn, "select count(*) from deliveries") == 1
  assert scalar(conn, "select count(*) from events") == 1
  let assert Ok(_) = sqlight.close(conn)
  remove_cli_prune_files(db_path)
}

const old_schema_sql = "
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

/// Read-only CLI ops must work against a DB created before the deliveries
/// payload column existed (no migration is run for status/events/deliveries).
pub fn cli_readonly_ops_work_on_pre_payload_schema_test() {
  let config_path = "tmp/vectum-cli-old-schema-test.toml"
  let db_path = "tmp/vectum-cli-old-schema-test.db"
  let _ = simplifile.create_directory("tmp")
  remove_cli_prune_files(db_path)
  let _ = simplifile.delete(config_path)
  let assert Ok(_) =
    simplifile.write(config_path, "[storage]\npath = \"" <> db_path <> "\"\n")

  let assert Ok(conn) = storage.connect(db_path)
  let assert Ok(Nil) = sqlight.exec(old_schema_sql, conn)
  let assert Ok(_) =
    sqlight.query(
      "insert into events
       (id, source, event_type, timestamp, received_at, payload, metadata)
       values ('e-old-cli', 'github', 'push', '2026-01-01T00:00:00.000Z',
               1000, '{\"ref\":\"main\"}', '{}')",
      on: conn,
      with: [],
      expecting: decode.success(Nil),
    )
  let assert Ok(_) =
    sqlight.query(
      "insert into deliveries
       (id, event_id, destination, status, attempts, next_attempt_at,
        last_attempt_at, last_error, created_at, updated_at)
       values ('d-old-cli', 'e-old-cli', 'ci', 'pending', 0, 1000,
               null, null, 1000, 1000)",
      on: conn,
      with: [],
      expecting: decode.success(Nil),
    )
  let assert Ok(Nil) = sqlight.close(conn)
  let _ = simplifile.delete(db_path <> "-wal")
  let _ = simplifile.delete(db_path <> "-shm")

  let status_output =
    capture_output(fn() {
      app.run_command(["status", "--config", config_path])
      Nil
    })
  let deliveries_output =
    capture_output(fn() {
      app.run_command([
        "deliveries",
        "show",
        "d-old-cli",
        "--config",
        config_path,
      ])
      Nil
    })
  let events_output =
    capture_output(fn() {
      app.run_command(["events", "list", "--config", config_path])
      Nil
    })
  let event_show_output =
    capture_output(fn() {
      app.run_command([
        "events",
        "show",
        "e-old-cli",
        "--config",
        config_path,
      ])
      Nil
    })

  let _ = simplifile.delete(config_path)
  remove_cli_prune_files(db_path)

  assert string.contains(status_output, "storage_path\t" <> db_path)
  assert string.contains(status_output, "pending_total\t1")
  assert string.contains(deliveries_output, "d-old-cli")
  assert string.contains(deliveries_output, "e-old-cli")
  assert string.contains(events_output, "e-old-cli")
  assert string.contains(event_show_output, "e-old-cli")
}

pub fn events_show_error_messages_test() {
  assert app.events_show_error_message("evt-x", storage.EventNotFound)
    == "no event with id evt-x"
  let corrupt =
    app.events_show_error_message(
      "evt-x",
      storage.EventCorrupt("event payload is not valid JSON"),
    )
  assert corrupt
    == "failed to load event evt-x: corrupt event: event payload is not valid JSON"
  let unavailable =
    app.events_show_error_message(
      "evt-x",
      storage.EventUnavailable(sqlight.SqlightError(
        sqlight.BusyTimeout,
        "busy",
        -1,
      )),
    )
  assert string.contains(unavailable, "failed to load event evt-x: ")
  assert string.contains(unavailable, "busy")
}

pub fn default_config_path_uses_vectum_config_env_test() {
  let previous = env.get("VECTUM_CONFIG")
  env.unset("VECTUM_CONFIG")
  let assert cli.Run("router.toml") = cli.parse([])
  env.set("VECTUM_CONFIG", "custom.toml")
  let assert cli.Run("custom.toml") = cli.parse([])
  let assert cli.Status("custom.toml") = cli.parse(["status"])
  env.set("VECTUM_CONFIG", "   ")
  let assert cli.Run("router.toml") = cli.parse([])
  case previous {
    Ok(value) -> env.set("VECTUM_CONFIG", value)
    Error(_) -> env.unset("VECTUM_CONFIG")
  }
}

// --- Audit fixes: TSV escaping and read-only prune dry-run ---

pub fn format_events_escapes_tsv_controls_test() {
  let dirty =
    event.Event(
      id: "evt\t1",
      source: "source\nwith\rcontrol\u{001b}",
      event_type: "push\ttype\u{001b}",
      timestamp: "2026-01-01T00:00:00.000Z",
      data: event.Object(dict.from_list([#("ref", event.String("main"))])),
      metadata: dict.new(),
    )
  let text = cli.format_events([dirty, sample_event("evt-2")])
  let lines = string.split(text, "\n")
  assert list.length(lines) == 3
  let assert [_, row1, row2] = lines
  assert row1
    == "evt\\t1\tsource\\nwith\\rcontrol\\x1B\tpush\\ttype\\x1B\t2026-01-01T00:00:00.000Z\t{\"ref\":\"main\"}"
  assert row2
    == "evt-2\tgithub\tpush\t2026-01-01T00:00:00.000Z\t{\"ref\":\"main\"}"
  assert !string.contains(row1, "\u{001b}")
}

pub fn format_deliveries_and_dead_escape_tsv_controls_test() {
  let dirty =
    Delivery(
      id: "d\t1",
      event_id: "e\n1",
      destination: "dest\r\u{001b}",
      status: storage.DeadLetter,
      attempts: 8,
      next_attempt_at: 1,
      last_attempt_at: Some(1),
      last_error: Some("line1\nline2\t\u{001b}[31m\\tail"),
      created_at: 1,
      updated_at: 1,
      payload: None,
    )
  let delivery_text = cli.format_deliveries([dirty, sample_delivery("del-2")])
  let delivery_lines = string.split(delivery_text, "\n")
  assert list.length(delivery_lines) == 3
  let assert [_, drow1, drow2] = delivery_lines
  assert drow1
    == "d\\t1\te\\n1\tdest\\r\\x1B\tdead_letter\t8\t1\t1\t1\t1\tline1\\nline2\\t\\x1B[31m\\\\tail"
  assert drow2
    == "del-2\te1\tci\tretry_scheduled\t3\t5000\t4000\t1000\t4000\ttimeout"

  let dead_text = cli.format_dead([dirty, sample_delivery("del-2")])
  let dead_lines = string.split(dead_text, "\n")
  assert list.length(dead_lines) == 3
  let assert [_, dead1, dead2] = dead_lines
  assert dead1
    == "d\\t1\te\\n1\tdest\\r\\x1B\t8\tline1\\nline2\\t\\x1B[31m\\\\tail"
  assert dead2 == "del-2\te1\tci\t3\ttimeout"
}

pub fn format_replay_escapes_tsv_controls_test() {
  let replayed =
    replay.Replayed(
      original_id: "orig\nid",
      event: sample_event("evt-1"),
      deliveries: [
        Delivery(
          id: "del\t1",
          event_id: "evt-1",
          destination: "dest\r\u{001b}",
          status: storage.Pending,
          attempts: 0,
          next_attempt_at: 1,
          last_attempt_at: None,
          last_error: None,
          created_at: 1,
          updated_at: 1,
          payload: None,
        ),
      ],
    )
  let text = cli.format_replay(replayed)
  let lines = string.split(text, "\n")
  assert list.length(lines) == 5
  assert string.contains(text, "original_event_id\torig\\nid\n")
  assert string.contains(text, "event_id\tevt-1\n")
  assert string.contains(
    text,
    "destination\tdelivery_id\ndest\\r\\x1B\tdel\\t1",
  )
  assert !string.contains(text, "\u{001b}")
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

fn file_absent(path: String) -> Bool {
  case simplifile.file_info(path) {
    Error(_) -> True
    Ok(_) -> False
  }
}

/// prune dry-run は旧スキーマ DB を migrate せず、列・行・journal mode を
/// 変更しない。dry-run 自体は読み取り専用接続で成功する。
pub fn cli_prune_dry_run_on_old_schema_does_not_migrate_test() {
  let config_path = "tmp/vectum-cli-prune-old-schema-test.toml"
  let db_path = "tmp/vectum-cli-prune-old-schema-test.db"
  let _ = simplifile.create_directory("tmp")
  remove_cli_prune_files(db_path)
  let _ = simplifile.delete(config_path)
  let config_text =
    "
[storage]
path = \"tmp/vectum-cli-prune-old-schema-test.db\"

[retention]
succeeded_days = 1
dead_letter_days = 1
events_days = 1
"
  let assert Ok(_) = simplifile.write(config_path, config_text)

  let now = clock.now_ms()
  let assert Ok(conn) = storage.connect(db_path)
  let assert Ok(Nil) = sqlight.exec(old_schema_sql, conn)
  seed_cli_prune_db(conn, now)
  let assert Ok(_) = sqlight.close(conn)
  let columns_before = {
    let assert Ok(check) = sqlight.open(db_path)
    let deliveries = table_column_names(check, "deliveries")
    let events = table_column_names(check, "events")
    let assert Ok(_) = sqlight.close(check)
    #(deliveries, events)
  }
  assert !list.contains(columns_before.0, "payload")
  assert !list.contains(columns_before.1, "envelope")

  let dry_output =
    capture_output(fn() {
      app.run_command(["prune", "--dry-run", "--config", config_path])
      Nil
    })
  assert string.contains(dry_output, "succeeded_deliveries\t1")
  assert string.contains(dry_output, "dead_letter_deliveries\t1")
  assert string.contains(dry_output, "events\t3")
  assert string.contains(
    dry_output,
    "would delete 2 deliveries and 3 events (dry-run; no changes made)",
  )

  let assert Ok(check) = sqlight.open(db_path)
  assert table_column_names(check, "deliveries") == columns_before.0
  assert table_column_names(check, "events") == columns_before.1
  assert scalar(check, "select count(*) from deliveries") == 5
  assert scalar(check, "select count(*) from events") == 6
  let assert Ok(modes) =
    sqlight.query("pragma journal_mode", on: check, with: [], expecting: {
      use mode <- decode.field(0, decode.string)
      decode.success(mode)
    })
  assert modes == ["delete"]
  let assert Ok(_) = sqlight.close(check)

  let _ = simplifile.delete(config_path)
  remove_cli_prune_files(db_path)
}

/// 存在しない DB への dry-run は read-only store のオープン失敗になり、
/// DB / WAL / shm / journal を新規作成しない。
pub fn cli_prune_dry_run_missing_db_is_not_created_test() {
  let db_path = "tmp/vectum-cli-prune-missing-test.db"
  let _ = simplifile.create_directory("tmp")
  remove_cli_prune_files(db_path)

  let assert Error(message) = app.open_prune_store(db_path, True)
  assert string.contains(message, "failed to open storage")
  assert string.contains(message, "read-only")
  assert file_absent(db_path)
  assert file_absent(db_path <> "-wal")
  assert file_absent(db_path <> "-shm")
  assert file_absent(db_path <> "-journal")
}

/// DB (444) とディレクトリ (555) が読み取り専用でも dry-run が動作し、
/// カウントを返す(immutable read-only フォールバック経由)。
pub fn cli_prune_dry_run_works_on_readonly_db_test() {
  let dir = "tmp/vectum-cli-prune-ro-dir"
  let db_path = dir <> "/router.db"
  let config_path = "tmp/vectum-cli-prune-ro-test.toml"
  let _ = simplifile.create_directory("tmp")
  let _ = chmod(dir, 493)
  let _ =
    simplifile.delete_all([
      db_path,
      db_path <> "-wal",
      db_path <> "-shm",
      db_path <> "-journal",
    ])
  let _ = simplifile.delete(dir)
  let assert Ok(_) = simplifile.create_directory_all(dir)
  remove_cli_prune_files(db_path)
  let _ = simplifile.delete(config_path)
  let config_text =
    "
[storage]
path = \"tmp/vectum-cli-prune-ro-dir/router.db\"

[retention]
succeeded_days = 1
dead_letter_days = 1
events_days = 1
"
  let assert Ok(_) = simplifile.write(config_path, config_text)

  let now = clock.now_ms()
  let assert Ok(conn) = storage.connect(db_path)
  let assert Ok(_) = storage.migrate(conn)
  seed_cli_prune_db(conn, now)
  let assert Ok(_) = sqlight.exec("pragma wal_checkpoint(truncate)", conn)
  let assert Ok(_) = sqlight.close(conn)
  let _ = simplifile.delete(db_path <> "-wal")
  let _ = simplifile.delete(db_path <> "-shm")
  let _ = simplifile.delete(db_path <> "-journal")

  let assert Ok(_) = chmod(db_path, 292)
  let assert Ok(_) = chmod(dir, 365)
  let dry_output =
    capture_output(fn() {
      app.run_command(["prune", "--dry-run", "--config", config_path])
      Nil
    })
  let _ = chmod(dir, 493)
  let _ = chmod(db_path, 420)
  let _ = simplifile.delete(config_path)
  remove_cli_prune_files(db_path)
  let _ = simplifile.delete(dir)

  assert string.contains(dry_output, "succeeded_deliveries\t1")
  assert string.contains(dry_output, "dead_letter_deliveries\t1")
  assert string.contains(dry_output, "events\t3")
  assert string.contains(
    dry_output,
    "would delete 2 deliveries and 3 events (dry-run; no changes made)",
  )
}
