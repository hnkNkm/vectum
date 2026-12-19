import gleam/dict
import gleam/int
import gleam/list
import gleam/option.{type Option, None, Some}
import gleam/string
import vectum/env
import vectum/event
import vectum/replay
import vectum/storage.{type Delivery}

pub type Command {
  Run(config: String)
  Validate(config: String)
  DeadList(config: String)
  DeadRetry(config: String, id: String)
  DeadDelete(config: String, id: String)
  // #31: read-only ops CLI
  Status(config: String)
  EventsList(
    config: String,
    source: Option(String),
    event_type: Option(String),
    limit: Int,
  )
  EventsShow(config: String, id: String)
  // #32: basic replay
  EventsReplay(config: String, id: String)
  DeliveriesList(
    config: String,
    status: Option(storage.DeliveryStatus),
    destination: Option(String),
    limit: Int,
  )
  DeliveriesShow(config: String, id: String)
  // #30: retention prune
  Prune(config: String, dry_run: Bool, json: Bool, progress: Bool)
  Help
  Usage(String)
}

/// list 系の絞り込みフラグ。値は raw のまま保持し、
/// サブコマンド側で解釈・検証する(--limit / --status)。
type Flags {
  Flags(
    source: Option(String),
    event_type: Option(String),
    destination: Option(String),
    status_raw: Option(String),
    limit_raw: Option(String),
    dry_run: Bool,
    json: Bool,
    progress: Bool,
  )
}

fn empty_flags() -> Flags {
  Flags(
    source: None,
    event_type: None,
    destination: None,
    status_raw: None,
    limit_raw: None,
    dry_run: False,
    json: False,
    progress: False,
  )
}

const default_limit = 50

const max_limit = 1000

pub fn default_config_path() -> String {
  case env.get("VECTUM_CONFIG") {
    // 空 (set 済み) は未設定扱いにし、原因不明の読込失敗を避ける。
    Ok(path) ->
      case string.trim(path) {
        "" -> "router.toml"
        _ -> path
      }
    Error(_) -> "router.toml"
  }
}

pub fn parse(arguments: List(String)) -> Command {
  // `--flag=X` を2語形に正規化し、既知フラグを位置によらず取り出す。
  let normalized = normalize_equals(arguments)
  case take_config_flag(normalized, default_config_path()) {
    Error(message) -> Usage(message)
    Ok(#(no_config, config)) ->
      case take_flags(no_config) {
        Error(message) -> Usage(message)
        Ok(#(rest, flags)) ->
          case parse_limit(flags.limit_raw) {
            Error(message) -> Usage(message)
            Ok(limit) -> parse_command(rest, flags, config, limit)
          }
      }
  }
}

fn parse_command(
  rest: List(String),
  flags: Flags,
  config: String,
  limit: Int,
) -> Command {
  case rest {
    [] | ["run"] -> check_flags(flags, [], Run(config))
    ["validate"] -> check_flags(flags, [], Validate(config))
    ["status"] -> check_flags(flags, [], Status(config))
    ["dead", "list"] -> check_flags(flags, [], DeadList(config))
    ["dead", "retry", id] -> check_flags(flags, [], DeadRetry(config, id))
    ["dead", "delete", id] -> check_flags(flags, [], DeadDelete(config, id))
    ["events", "list"] ->
      check_flags(
        flags,
        ["--source", "--type", "--limit"],
        EventsList(
          config:,
          source: flags.source,
          event_type: flags.event_type,
          limit:,
        ),
      )
    ["events", "show", id] -> check_flags(flags, [], EventsShow(config, id))
    ["events", "replay", id] -> check_flags(flags, [], EventsReplay(config, id))
    ["deliveries", "list"] ->
      case parse_status_flag(flags.status_raw) {
        Error(message) -> Usage(message)
        Ok(status) ->
          check_flags(
            flags,
            ["--status", "--destination", "--limit"],
            DeliveriesList(
              config:,
              status:,
              destination: flags.destination,
              limit:,
            ),
          )
      }
    ["deliveries", "show", id] ->
      check_flags(flags, [], DeliveriesShow(config, id))
    ["prune"] ->
      check_flags(
        flags,
        ["--dry-run", "--json", "--progress"],
        Prune(
          config:,
          dry_run: flags.dry_run,
          json: flags.json,
          progress: flags.progress,
        ),
      )
    ["-h"] | ["--help"] | ["help"] -> check_flags(flags, [], Help)
    other -> Usage("unknown arguments: " <> string.join(other, " "))
  }
}

fn normalize_equals(arguments: List(String)) -> List(String) {
  list.flat_map(arguments, fn(arg) {
    case expand_equals_flag(arg) {
      Some(pair) -> [pair.0, pair.1]
      None -> [arg]
    }
  })
}

/// `--flag=value` を `--flag` `value` に分割する。未知フラグはそのまま残し、
/// 後段の "unknown arguments" に落ちるようにする。
fn expand_equals_flag(arg: String) -> Option(#(String, String)) {
  let #(flag, value) = split_once(arg, "=")
  case flag, value {
    "--config", Some(value) -> Some(#("--config", value))
    "--source", Some(value) -> Some(#("--source", value))
    "--type", Some(value) -> Some(#("--type", value))
    "--destination", Some(value) -> Some(#("--destination", value))
    "--status", Some(value) -> Some(#("--status", value))
    "--limit", Some(value) -> Some(#("--limit", value))
    _, _ -> None
  }
}

fn split_once(text: String, separator: String) -> #(String, Option(String)) {
  case string.split_once(text, on: separator) {
    Ok(#(left, right)) -> #(left, Some(right))
    Error(_) -> #(text, None)
  }
}

fn take_config_flag(
  arguments: List(String),
  default: String,
) -> Result(#(List(String), String), String) {
  case remove_config_flag(arguments, []) {
    Error(message) -> Error(message)
    Ok(#(rest, Some(path))) -> Ok(#(rest, path))
    Ok(#(rest, None)) -> Ok(#(rest, default))
  }
}

fn remove_config_flag(
  arguments: List(String),
  kept: List(String),
) -> Result(#(List(String), Option(String)), String) {
  case arguments {
    [] -> Ok(#(list.reverse(kept), None))
    ["--config", ..rest] ->
      case consume_value("--config", rest) {
        Error(message) -> Error(message)
        Ok(#(path, remaining)) ->
          Ok(#(list.append(list.reverse(kept), remaining), Some(path)))
      }
    [head, ..tail] -> remove_config_flag(tail, [head, ..kept])
  }
}

/// フラグの直後から値を1つ取り出す。値が無い、または次のフラグが来た場合は
/// 欠落としてエラーにする(positional ID として取り込まない)。
fn consume_value(
  flag: String,
  arguments: List(String),
) -> Result(#(String, List(String)), String) {
  case arguments {
    [value, ..rest] ->
      case string.starts_with(value, "--") {
        True -> Error("missing value for " <> flag)
        False -> Ok(#(value, rest))
      }
    [] -> Error("missing value for " <> flag)
  }
}

fn take_flags(
  arguments: List(String),
) -> Result(#(List(String), Flags), String) {
  remove_flags(arguments, [], empty_flags())
}

/// フラグと値を取り除き、位置引数だけを残す。同フラグが複数あれば最後が勝つ。
fn remove_flags(
  arguments: List(String),
  kept: List(String),
  flags: Flags,
) -> Result(#(List(String), Flags), String) {
  case arguments {
    [] -> Ok(#(list.reverse(kept), flags))
    ["--source", ..rest] ->
      case consume_value("--source", rest) {
        Error(message) -> Error(message)
        Ok(#(value, remaining)) ->
          remove_flags(remaining, kept, Flags(..flags, source: Some(value)))
      }
    ["--type", ..rest] ->
      case consume_value("--type", rest) {
        Error(message) -> Error(message)
        Ok(#(value, remaining)) ->
          remove_flags(remaining, kept, Flags(..flags, event_type: Some(value)))
      }
    ["--destination", ..rest] ->
      case consume_value("--destination", rest) {
        Error(message) -> Error(message)
        Ok(#(value, remaining)) ->
          remove_flags(
            remaining,
            kept,
            Flags(..flags, destination: Some(value)),
          )
      }
    ["--status", ..rest] ->
      case consume_value("--status", rest) {
        Error(message) -> Error(message)
        Ok(#(value, remaining)) ->
          remove_flags(remaining, kept, Flags(..flags, status_raw: Some(value)))
      }
    ["--limit", ..rest] ->
      case consume_value("--limit", rest) {
        Error(message) -> Error(message)
        Ok(#(value, remaining)) ->
          remove_flags(remaining, kept, Flags(..flags, limit_raw: Some(value)))
      }
    ["--dry-run", ..rest] ->
      remove_flags(rest, kept, Flags(..flags, dry_run: True))
    ["--json", ..rest] -> remove_flags(rest, kept, Flags(..flags, json: True))
    ["--progress", ..rest] ->
      remove_flags(rest, kept, Flags(..flags, progress: True))
    [head, ..tail] -> remove_flags(tail, [head, ..kept], flags)
  }
}

fn parse_limit(raw: Option(String)) -> Result(Int, String) {
  case raw {
    None -> Ok(default_limit)
    Some(text) ->
      case int.parse(text) {
        Error(_) -> Error("invalid --limit value: " <> text)
        Ok(value) ->
          case value {
            n if n < 1 -> Error("--limit must be at least 1")
            n if n > max_limit -> Ok(max_limit)
            n -> Ok(n)
          }
      }
  }
}

fn parse_status_flag(
  raw: Option(String),
) -> Result(Option(storage.DeliveryStatus), String) {
  case raw {
    None -> Ok(None)
    Some(value) ->
      case storage.parse_status_name(value) {
        Ok(status) -> Ok(Some(status))
        Error(_) ->
          Error(
            "invalid --status value: "
            <> value
            <> " (expected pending, delivering, retry_scheduled, succeeded or dead_letter)",
          )
      }
  }
}

/// コマンドが受け付けないフラグが付いていたら Usage エラーにする。
fn check_flags(
  flags: Flags,
  allowed: List(String),
  command: Command,
) -> Command {
  let used = [
    #("--source", present(flags.source)),
    #("--type", present(flags.event_type)),
    #("--destination", present(flags.destination)),
    #("--status", present(flags.status_raw)),
    #("--limit", present(flags.limit_raw)),
    #("--dry-run", flags.dry_run),
    #("--json", flags.json),
    #("--progress", flags.progress),
  ]
  case list.find(used, fn(pair) { pair.1 && !list.contains(allowed, pair.0) }) {
    Ok(pair) -> Usage("unexpected flag " <> pair.0 <> " for this command")
    Error(_) -> command
  }
}

fn present(value: Option(a)) -> Bool {
  case value {
    Some(_) -> True
    None -> False
  }
}

pub fn help_text() -> String {
  string.join(
    [
      "vectum - lightweight self-hosted event router",
      "",
      "Usage:",
      "  vectum run [--config router.toml]",
      "  vectum validate [--config router.toml]",
      "  vectum status [--config router.toml]",
      "  vectum events list [--source S] [--type T] [--limit N] [--config router.toml]",
      "  vectum events show <event-id> [--config router.toml]",
      "  vectum events replay <event-id> [--config router.toml]",
      "  vectum deliveries list [--status pending|delivering|retry_scheduled|succeeded|dead_letter] [--destination D] [--limit N] [--config router.toml]",
      "  vectum deliveries show <delivery-id> [--config router.toml]",
      "  vectum dead list [--config router.toml]",
      "  vectum dead retry <delivery-id> [--config router.toml]",
      "  vectum dead delete <delivery-id> [--config router.toml]",
      "  vectum prune [--dry-run] [--json] [--progress] [--config router.toml]",
      "",
      "status / events list|show / deliveries は読み取り専用で、状態を変更しない。",
      "events replay は保存済み Event を新しい Event ID で clone し、",
      "現在の routes で再評価して新しい pending Delivery を作成する。",
      "prune は [retention] の保持日数を過ぎた succeeded / dead_letter の",
      "Delivery と孤児 Event を削除する(--dry-run は削除せず件数だけ表示)。",
      "--json は結果を 1 行 JSON で stdout に出力し、--progress はライブ実行中に",
      "バッチごとの累計件数を stderr へ出力する。",
      "--limit は既定 50、上限 1000。",
    ],
    "\n",
  )
}

/// 行を構造化データ(ここでは行のリスト)として組み立て、最後に TSV 化する。
/// 将来 JSON 出力を足すときはこの段階のデータをそのまま使える。
pub fn format_status(
  storage_path: String,
  snapshot: storage.StatusSnapshot,
  now_ms: Int,
) -> String {
  let counts = dict.from_list(snapshot.counts)
  let outstanding =
    list.fold(
      [storage.Pending, storage.Delivering, storage.RetryScheduled],
      0,
      fn(total, status) { total + count_of(counts, status) },
    )
  let oldest_lines = case snapshot.oldest_open_since_ms {
    None -> []
    Some(since) -> [
      "oldest_open_since_ms\t" <> int.to_string(since),
      "oldest_open_age_s\t" <> int.to_string({ now_ms - since } / 1000),
    ]
  }
  [
    "storage_path\t" <> storage_path,
    ..list.map(status_order(), fn(status) {
      storage.status_name(status)
      <> "\t"
      <> int.to_string(count_of(counts, status))
    })
  ]
  |> list.append(["pending_total\t" <> int.to_string(outstanding)])
  |> list.append(oldest_lines)
  |> string.join("\n")
}

fn count_of(
  counts: dict.Dict(storage.DeliveryStatus, Int),
  status: storage.DeliveryStatus,
) -> Int {
  case dict.get(counts, status) {
    Ok(count) -> count
    Error(_) -> 0
  }
}

fn status_order() -> List(storage.DeliveryStatus) {
  storage.statuses()
}

pub fn format_dead(deliveries: List(Delivery)) -> String {
  case deliveries {
    [] -> "no dead-letter deliveries"
    _ ->
      [
        "id\tevent_id\tdestination\tattempts\terror",
        ..list.map(deliveries, format_row)
      ]
      |> string.join("\n")
  }
}

fn format_row(delivery: Delivery) -> String {
  string.join(
    [
      escape_tsv_field(delivery.id),
      escape_tsv_field(delivery.event_id),
      escape_tsv_field(delivery.destination),
      int.to_string(delivery.attempts),
      escape_tsv_field(option.unwrap(delivery.last_error, or: "")),
    ],
    "\t",
  )
}

/// TSV のセル境界や行境界を壊す制御文字を、可逆なバックスラッシュ表記へ
/// エスケープする。通常の文字列はそのまま返す。
fn escape_tsv_field(value: String) -> String {
  value
  |> string.to_utf_codepoints()
  |> list.map(fn(codepoint) {
    let code = string.utf_codepoint_to_int(codepoint)
    case code {
      9 -> "\\t"
      10 -> "\\n"
      13 -> "\\r"
      92 -> "\\\\"
      _ ->
        case is_tsv_control_code(code) {
          True -> "\\x" <> hex_byte(code)
          False -> string.from_utf_codepoints([codepoint])
        }
    }
  })
  |> string.join("")
}

fn is_tsv_control_code(code: Int) -> Bool {
  code < 32 || code == 127 || code >= 128 && code <= 159
}

fn hex_byte(code: Int) -> String {
  let hex = int.to_base16(code)
  case string.length(hex) {
    1 -> "0" <> hex
    _ -> hex
  }
}

/// prune の実行結果 / dry-run の予測件数。区分別の TSV 行と 1 行のサマリ。
pub fn format_prune(counts: storage.PruneCounts, dry_run: Bool) -> String {
  let storage.PruneCounts(succeeded:, dead_letter:, events:) = counts
  let deliveries = succeeded + dead_letter
  let summary = case dry_run {
    True ->
      "would delete "
      <> int.to_string(deliveries)
      <> " deliveries and "
      <> int.to_string(events)
      <> " events (dry-run; no changes made)"
    False ->
      "deleted "
      <> int.to_string(deliveries)
      <> " deliveries and "
      <> int.to_string(events)
      <> " events"
  }
  [
    "succeeded_deliveries\t" <> int.to_string(succeeded),
    "dead_letter_deliveries\t" <> int.to_string(dead_letter),
    "events\t" <> int.to_string(events),
    summary,
  ]
  |> string.join("\n")
}

/// prune の結果を 1 行 JSON で返す(--json)。dry-run でも同じ形。
pub fn format_prune_json(counts: storage.PruneCounts, dry_run: Bool) -> String {
  let storage.PruneCounts(succeeded:, dead_letter:, events:) = counts
  let dry_run_text = case dry_run {
    True -> "true"
    False -> "false"
  }
  "{\"dry_run\":"
  <> dry_run_text
  <> ",\"succeeded\":"
  <> int.to_string(succeeded)
  <> ",\"dead_letter\":"
  <> int.to_string(dead_letter)
  <> ",\"events\":"
  <> int.to_string(events)
  <> "}"
}

/// バッチ完了ごとの累計件数(--progress、stderr 用の 1 行)。
pub fn format_prune_progress(counts: storage.PruneCounts) -> String {
  let storage.PruneCounts(succeeded:, dead_letter:, events:) = counts
  "prune progress: succeeded="
  <> int.to_string(succeeded)
  <> " dead_letter="
  <> int.to_string(dead_letter)
  <> " events="
  <> int.to_string(events)
}

pub fn format_events(events: List(event.Event)) -> String {
  case events {
    [] -> "no events"
    _ ->
      ["id\tsource\ttype\ttime\tpayload", ..list.map(events, format_event_row)]
      |> string.join("\n")
  }
}

fn format_event_row(event: event.Event) -> String {
  string.join(
    [
      escape_tsv_field(event.id),
      escape_tsv_field(event.source),
      escape_tsv_field(event.event_type),
      escape_tsv_field(event.timestamp),
      escape_tsv_field(event.to_json_string(event.data)),
    ],
    "\t",
  )
}

/// `events show`: 対象 Event 1 件と、それに紐づく Delivery 一覧。
pub fn format_event_show(
  event: event.Event,
  deliveries: List(Delivery),
) -> String {
  "event:\n"
  <> format_events([event])
  <> "\n\ndeliveries:\n"
  <> format_deliveries(deliveries)
}

/// `events replay`: 新しい Event ID と作成した Delivery(destination / delivery_id)。
pub fn format_replay(replayed: replay.Replayed) -> String {
  let replay.Replayed(original_id:, event:, deliveries:) = replayed
  let rows =
    list.map(deliveries, fn(delivery) {
      escape_tsv_field(delivery.destination)
      <> "\t"
      <> escape_tsv_field(delivery.id)
    })
  [
    "original_event_id\t" <> escape_tsv_field(original_id),
    "event_id\t" <> escape_tsv_field(event.id),
    "deliveries\t" <> int.to_string(list.length(deliveries)),
    "destination\tdelivery_id",
    ..rows
  ]
  |> string.join("\n")
}

pub fn format_deliveries(deliveries: List(Delivery)) -> String {
  case deliveries {
    [] -> "no deliveries"
    _ ->
      [
        "id\tevent_id\tdestination\tstatus\tattempts\tnext_attempt_at\tlast_attempt_at\tcreated_at\tupdated_at\tlast_error",
        ..list.map(deliveries, format_delivery_row)
      ]
      |> string.join("\n")
  }
}

fn format_delivery_row(delivery: Delivery) -> String {
  string.join(
    [
      escape_tsv_field(delivery.id),
      escape_tsv_field(delivery.event_id),
      escape_tsv_field(delivery.destination),
      storage.status_name(delivery.status),
      int.to_string(delivery.attempts),
      int.to_string(delivery.next_attempt_at),
      optional_int(delivery.last_attempt_at),
      int.to_string(delivery.created_at),
      int.to_string(delivery.updated_at),
      escape_tsv_field(option.unwrap(delivery.last_error, or: "")),
    ],
    "\t",
  )
}

fn optional_int(value: Option(Int)) -> String {
  case value {
    Some(n) -> int.to_string(n)
    None -> ""
  }
}

pub fn take_config(command: Command) -> Option(String) {
  case command {
    Run(path) | Validate(path) | DeadList(path) | Status(path) -> Some(path)
    DeadRetry(path, _) | DeadDelete(path, _) -> Some(path)
    Prune(path, _, _, _) -> Some(path)
    EventsList(path, _, _, _) | EventsShow(path, _) -> Some(path)
    EventsReplay(path, _) -> Some(path)
    DeliveriesList(path, _, _, _) | DeliveriesShow(path, _) -> Some(path)
    Help | Usage(_) -> None
  }
}
