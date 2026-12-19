import gleam/dict.{type Dict}
import gleam/dynamic/decode
import gleam/erlang/process.{type Selector, type Subject}
import gleam/int
import gleam/json
import gleam/list
import gleam/option.{type Option, None, Some}
import gleam/otp/actor
import gleam/result
import gleam/string
import gleam/uri
import simplifile
import sqlight
import vectum/clock
import vectum/event.{type Event, Event}
import vectum/rpc

pub type DeliveryStatus {
  Pending
  Delivering
  RetryScheduled
  Succeeded
  DeadLetter
}

pub type Delivery {
  Delivery(
    id: String,
    event_id: String,
    destination: String,
    status: DeliveryStatus,
    attempts: Int,
    next_attempt_at: Int,
    last_attempt_at: Option(Int),
    last_error: Option(String),
    created_at: Int,
    updated_at: Int,
    /// #35: transform 済みの outbound Envelope JSON。None は保存 Event から
    /// そのまま組み立てる(既存行・transform なし)。
    payload: Option(String),
  )
}

/// 1 件の Event 読み出しの型付きエラー。
/// 欠損は `EventNotFound`、保存 payload/metadata の JSON 破損は
/// `EventCorrupt`、SQLite/actor 呼び出し障害は `EventUnavailable`。
pub type EventReadError {
  EventNotFound
  EventCorrupt(detail: String)
  EventUnavailable(error: sqlight.Error)
}

/// バッチ受理の 1 件分。`accept_many` は入力と同じ位置対応で結果を返す。
pub type AcceptItem {
  AcceptItem(
    event: Event,
    destinations: List(String),
    payloads: List(Option(String)),
    now_ms: Int,
    delivery_ids: List(String),
  )
}

pub type Store {
  Store(subject: Subject(Message))
}

/// `[retention]` 設定。各区分の保持日数。0 は無期限保持を意味する。
pub type Retention {
  Retention(succeeded_days: Int, dead_letter_days: Int, events_days: Int)
}

/// prune 1 回(または dry-run 1 回)の削除対象件数。deliveries は
/// succeeded / dead_letter の区分別。
pub type PruneCounts {
  PruneCounts(succeeded: Int, dead_letter: Int, events: Int)
}

/// 自動 prune の 1 バッチ分の結果(#80)。`more` は同じ cutoff で削除対象が
/// まだ残っている可能性 (いずれかの区分が limit 件に達した) を表す。
pub type PruneBatchOutcome {
  PruneBatchOutcome(counts: PruneCounts, more: Bool)
}

pub type Message {
  Accept(
    reply: Subject(Result(List(Delivery), sqlight.Error)),
    event: Event,
    destinations: List(String),
    payloads: List(Option(String)),
    now_ms: Int,
    delivery_ids: List(String),
    deadline_ms: Int,
  )
  AcceptMany(
    reply: Subject(
      Result(List(Result(List(Delivery), sqlight.Error)), sqlight.Error),
    ),
    items: List(AcceptItem),
    deadline_ms: Int,
  )
  GetEvent(
    reply: Subject(Result(Event, EventReadError)),
    id: String,
    deadline_ms: Int,
  )
  GetEventBody(
    reply: Subject(Result(String, EventReadError)),
    id: String,
    deadline_ms: Int,
  )
  ClaimDue(
    reply: Subject(Result(List(Delivery), sqlight.Error)),
    now_ms: Int,
    limit: Int,
    deadlines: List(#(String, Int)),
    fallback_deadline_ms: Option(Int),
    deadline_ms: Int,
  )
  MarkSuccess(
    reply: Subject(Result(Int, sqlight.Error)),
    id: String,
    attempts: Int,
    now_ms: Int,
    token: Int,
    deadline_ms: Int,
  )
  MarkRetry(
    reply: Subject(Result(Int, sqlight.Error)),
    id: String,
    attempts: Int,
    next_attempt_at: Int,
    error: String,
    now_ms: Int,
    token: Int,
    deadline_ms: Int,
  )
  MarkDead(
    reply: Subject(Result(Int, sqlight.Error)),
    id: String,
    attempts: Int,
    error: String,
    now_ms: Int,
    token: Int,
    deadline_ms: Int,
  )
  ReapStale(
    reply: Subject(Result(Int, sqlight.Error)),
    cutoff_ms: Int,
    now_ms: Int,
    deadline_ms: Int,
  )
  // 宛先ごとの stale 閾値で reaper を実行する。thresholds に無い宛先は
  // fallback_ms を使う(設定から削除された destination 用)。
  // claim_deadline_ms が入っている行は deadlines を優先する。
  ReapStaleWithThresholds(
    reply: Subject(Result(Int, sqlight.Error)),
    thresholds: List(#(String, Int)),
    fallback_ms: Int,
    now_ms: Int,
    deadline_ms: Int,
  )
  ListDead(
    reply: Subject(Result(List(Delivery), sqlight.Error)),
    deadline_ms: Int,
  )
  RetryDead(
    reply: Subject(Result(Int, sqlight.Error)),
    id: String,
    now_ms: Int,
    deadline_ms: Int,
  )
  DeleteDead(
    reply: Subject(Result(Int, sqlight.Error)),
    id: String,
    deadline_ms: Int,
  )
  // #30: retention prune。PruneDryRun は削除せず件数だけ返す(rollback)。
  Prune(
    reply: Subject(Result(PruneCounts, sqlight.Error)),
    now_ms: Int,
    retention: Retention,
    deadline_ms: Int,
  )
  PruneDryRun(
    reply: Subject(Result(PruneCounts, sqlight.Error)),
    now_ms: Int,
    retention: Retention,
    deadline_ms: Int,
  )
  // #80: 自動 prune 用の有界バッチ。storage actor を長時間占有しない。
  PruneBatch(
    reply: Subject(Result(PruneBatchOutcome, sqlight.Error)),
    now_ms: Int,
    retention: Retention,
    limit: Int,
    deadline_ms: Int,
  )
  PendingCount(reply: Subject(Result(Int, sqlight.Error)), deadline_ms: Int)
  Ping(reply: Subject(Result(Nil, sqlight.Error)), deadline_ms: Int)
  // #31: read-only ops CLI queries. 参照のみで状態を変更しない。
  ReadStatus(
    reply: Subject(Result(StatusSnapshot, sqlight.Error)),
    deadline_ms: Int,
  )
  ListEvents(
    reply: Subject(Result(List(Event), sqlight.Error)),
    source: Option(String),
    event_type: Option(String),
    limit: Int,
    deadline_ms: Int,
  )
  ListEventDeliveries(
    reply: Subject(Result(List(Delivery), sqlight.Error)),
    event_id: String,
    deadline_ms: Int,
  )
  ListDeliveries(
    reply: Subject(Result(List(Delivery), sqlight.Error)),
    status: Option(DeliveryStatus),
    destination: Option(String),
    limit: Int,
    deadline_ms: Int,
  )
  GetDelivery(
    reply: Subject(Result(Delivery, sqlight.Error)),
    id: String,
    deadline_ms: Int,
  )
}

const schema = "
pragma foreign_keys = on;
pragma busy_timeout = 5000;
pragma journal_mode = wal;
-- WAL でも synchronous = full で各コミットを fsync する。
-- 202 応答はコミット完了後なので、電源断でも受理済み配送は失われない。
pragma synchronous = full;

create table if not exists events (
  id text primary key,
  source text not null,
  event_type text not null,
  timestamp text not null,
  received_at integer not null,
  payload text not null,
  metadata text not null,
  envelope text
);

create table if not exists deliveries (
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
  payload text,
  claim_deadline_ms integer,
  unique(event_id, destination)
);

create index if not exists idx_deliveries_due
  on deliveries(status, next_attempt_at);

-- #80: retention prune の削除対象検索用。events は received_at 範囲、
-- deliveries は status ごとの updated_at 範囲を索引で引く。
create index if not exists idx_events_received_at
  on events(received_at);

create index if not exists idx_deliveries_status_updated_at
  on deliveries(status, updated_at);

-- 運用 CLI の一覧クエリ用。指定されたフィルタと updated_at/received_at 順を
-- 索引で賄う。既存 DB でも migrate のたびに冪等に作成される。
create index if not exists idx_events_source_received_at
  on events(source, received_at);

create index if not exists idx_events_type_received_at
  on events(event_type, received_at);

create index if not exists idx_deliveries_destination_updated_at
  on deliveries(destination, updated_at);

create index if not exists idx_deliveries_updated_at
  on deliveries(updated_at);
"

pub fn connect(path: String) -> Result(sqlight.Connection, sqlight.Error) {
  sqlight.open(path)
}

/// 読み取り専用接続。書き込みも migrate もできない。
/// WAL モードの DB を `-wal`/`-shm` が無い状態で `mode=ro` で開くと SQLite が
/// sidecar を作ってしまうため、活動中の WAL/SHM が無い checkpoint 済み DB は
/// `immutable=1` で開いてファイルを一切変更しない。WAL に未 checkpoint の内容が
/// ある場合・WAL/SHM の両方が存在する場合(活動中の可能性がある)は、commit 済み
/// データを失わないよう `mode=ro` を使う(SHM が無い WAL では mode=ro が SHM を
/// 作るが、WAL の内容を読むことを優先する)。書き込み不可のディレクトリで
/// `mode=ro` が失敗した場合のみ、WAL/journal が無いことを確認して `immutable=1`
/// にフォールバックする。
pub fn connect_readonly(
  path: String,
) -> Result(sqlight.Connection, sqlight.Error) {
  case should_open_immutable(path) {
    True -> open_immutable_readonly(path)
    False -> open_mode_readonly(path)
  }
}

fn open_mode_readonly(
  path: String,
) -> Result(sqlight.Connection, sqlight.Error) {
  case sqlight.open(readonly_uri(path)) {
    Error(error) -> Error(error)
    Ok(conn) ->
      case prepare_readonly(conn) {
        Ok(_) -> Ok(conn)
        Error(probe_error) -> {
          let _ = sqlight.close(conn)
          case can_use_immutable_fallback(path) {
            False -> Error(probe_error)
            True -> open_immutable_readonly(path)
          }
        }
      }
  }
}

/// 読取り時に SQLite が `-wal`/`-shm` を作らないよう、sidecar が無い
/// checkpoint 済み DB では immutable オープンを使う。WAL が非空、または
/// WAL/SHM が両方存在する場合は活動中とみなし、`mode=ro` で読む。
fn should_open_immutable(path: String) -> Bool {
  case path {
    ":memory:" -> False
    _ -> {
      let wal_active = case simplifile.file_info(path <> "-wal") {
        Error(_) -> False
        Ok(wal) -> wal.size > 0 || file_nonempty(path <> "-shm")
      }
      !wal_active && !file_nonempty(path <> "-journal")
    }
  }
}

fn file_nonempty(path: String) -> Bool {
  case simplifile.file_info(path) {
    Error(_) -> False
    Ok(info) -> info.size > 0
  }
}

fn open_immutable_readonly(
  path: String,
) -> Result(sqlight.Connection, sqlight.Error) {
  case sqlight.open(immutable_uri(path)) {
    Error(error) -> Error(error)
    Ok(conn) ->
      case prepare_readonly(conn) {
        Ok(_) -> Ok(conn)
        Error(error) -> {
          let _ = sqlight.close(conn)
          Error(error)
        }
      }
  }
}

/// read-only 接続にも busy_timeout を設定してロック待ちの挙動を揃える。
fn prepare_readonly(conn: sqlight.Connection) -> Result(Nil, sqlight.Error) {
  use _ <- result.try(sqlight.exec("pragma busy_timeout = 5000", conn))
  probe_readonly(conn)
}

/// WAL の shared-memory/インデックスを開くには書き込み権限が要る場合がある。
/// 接続直後に schema を読ませ、mode=ro で読めない場合を検出する。
fn probe_readonly(conn: sqlight.Connection) -> Result(Nil, sqlight.Error) {
  sqlight.query(
    "select count(*) from sqlite_master",
    on: conn,
    with: [],
    expecting: {
      use _ <- decode.field(0, decode.int)
      decode.success(Nil)
    },
  )
  |> result.replace(Nil)
}

fn readonly_uri(path: String) -> String {
  case path {
    ":memory:" -> ":memory:"
    _ -> "file:" <> encode_uri_path(path) <> "?mode=ro"
  }
}

fn immutable_uri(path: String) -> String {
  "file:" <> encode_uri_path(path) <> "?mode=ro&immutable=1"
}

/// パス区切りの `/` は残し、各セグメントだけパーセントエンコードする。
fn encode_uri_path(path: String) -> String {
  path
  |> string.split("/")
  |> list.map(uri.percent_encode)
  |> string.join("/")
}

fn can_use_immutable_fallback(path: String) -> Bool {
  case path {
    ":memory:" -> False
    _ ->
      file_absent_or_empty(path <> "-wal")
      && file_absent_or_empty(path <> "-journal")
  }
}

fn file_absent_or_empty(path: String) -> Bool {
  case simplifile.file_info(path) {
    Error(_) -> True
    Ok(info) -> info.size == 0
  }
}

/// プロセス起動時に一度だけ呼ぶ全件復旧。
/// delivering を pending に戻し、未完了配送を再開する。
/// actor 再起動時には呼ばない(二重配送防止)。滞留は reaper が拾う。
pub fn open_and_recover(path: String, now_ms: Int) -> Result(Int, String) {
  use conn <- result.try(connect(path) |> result.map_error(string.inspect))
  let recovered = case migrate(conn) {
    Error(error) -> Error(string.inspect(error))
    Ok(_) -> recover(conn, now_ms) |> result.map_error(string.inspect)
  }
  let _ = sqlight.close(conn)
  recovered
}

pub fn migrate(conn: sqlight.Connection) -> Result(Nil, sqlight.Error) {
  use _ <- result.try(sqlight.exec(schema, conn))
  // #35: 既存 DB の deliveries に payload 列を後方互換で追加する。
  // 新規 DB は schema で作成済みなので何もしない。
  use _ <- result.try(ensure_text_column(
    conn,
    "deliveries",
    "payload",
    "alter table deliveries add column payload text",
  ))
  // 既存 DB に claim 期限列を後方互換で追加する。既存行は NULL のまま
  // 残し、reaper は従来の宛先別閾値にフォールバックする。
  use _ <- result.try(ensure_column(
    conn,
    "deliveries",
    "claim_deadline_ms",
    "alter table deliveries add column claim_deadline_ms integer",
  ))
  // 既存 DB の events に envelope 列を後方互換で追加する。
  // 新規 DB は schema で作成済みなので何もしない。既存行は NULL のまま
  // 残し、読み出し時に従来経路で Envelope を再構成する。
  ensure_text_column(
    conn,
    "events",
    "envelope",
    "alter table events add column envelope text",
  )
}

/// table に text 列が無ければ `alter_sql` で追加する。`ensure_column` の
/// text 列向け wrapper。`table` / `column` は内部の固定識別子のみを渡す
/// (SQL 断片を外部入力から作らない)。
pub fn ensure_text_column(
  conn: sqlight.Connection,
  table: String,
  column: String,
  alter_sql: String,
) -> Result(Nil, sqlight.Error) {
  ensure_column(conn, table, column, alter_sql)
}

/// table に任意の列が無ければ `alter_sql` で追加する。複数プロセスが同時に
/// migrate して pragma 確認後に競合 ALTER した場合は、ALTER エラー時に
/// `pragma table_info(table)` を再確認し、対象列が存在すれば冪等成功とみなす。
/// 対象列が無い場合や再確認クエリ自体が失敗した場合は元の ALTER エラーを返す。
/// エラーメッセージの文字列・ロケールには依存しない。
pub fn ensure_column(
  conn: sqlight.Connection,
  table: String,
  column: String,
  alter_sql: String,
) -> Result(Nil, sqlight.Error) {
  use columns <- result.try(table_columns(conn, table))
  case list.contains(columns, column) {
    True -> Ok(Nil)
    False ->
      case sqlight.exec(alter_sql, conn) {
        Ok(_) -> Ok(Nil)
        Error(error) ->
          ensure_column_after_alter_error(column, error, fn() {
            table_columns(conn, table)
          })
      }
  }
}

fn table_columns(
  conn: sqlight.Connection,
  table: String,
) -> Result(List(String), sqlight.Error) {
  sqlight.query(
    "pragma table_info(" <> table <> ")",
    on: conn,
    with: [],
    expecting: {
      use name <- decode.field(1, decode.string)
      decode.success(name)
    },
  )
}

/// ALTER 失敗後に再取得した列一覧から結果を判定する。対象列が追加済みなら
/// 競合追加として冪等成功、無ければ再取得自体が失敗した場合も含めて元の
/// ALTER エラーをそのまま返す。
pub fn ensure_column_after_alter_error(
  column: String,
  alter_error: sqlight.Error,
  recheck: fn() -> Result(List(String), sqlight.Error),
) -> Result(Nil, sqlight.Error) {
  case recheck() {
    Ok(columns) ->
      case list.contains(columns, column) {
        True -> Ok(Nil)
        False -> Error(alter_error)
      }
    Error(_) -> Error(alter_error)
  }
}

pub fn recover(
  conn: sqlight.Connection,
  now_ms: Int,
) -> Result(Int, sqlight.Error) {
  use _ <- result.try(sqlight.query(
    "update deliveries set status = 'pending', updated_at = ?,
       claim_deadline_ms = null
     where status = 'delivering'",
    on: conn,
    with: [sqlight.int(now_ms)],
    expecting: decode.success(Nil),
  ))
  count_pending(conn)
}

pub fn accept(
  conn: sqlight.Connection,
  event: Event,
  destinations: List(String),
  now_ms: Int,
  delivery_ids: List(String),
) -> Result(List(Delivery), sqlight.Error) {
  accept_with_payloads(
    conn,
    event,
    destinations,
    list.map(destinations, fn(_) { None }),
    now_ms,
    delivery_ids,
  )
}

/// #35: destination ごとに変換済み payload を持たせて受理する。
/// `payloads` は `destinations` と同じ長さ・位置対応。None は Event から
/// そのまま Envelope を組み立てることを意味する。
pub fn accept_with_payloads(
  conn: sqlight.Connection,
  event: Event,
  destinations: List(String),
  payloads: List(Option(String)),
  now_ms: Int,
  delivery_ids: List(String),
) -> Result(List(Delivery), sqlight.Error) {
  use prepared <- result.try(prepare_accept(
    event,
    destinations,
    payloads,
    now_ms,
    delivery_ids,
  ))
  in_transaction(conn, fn() { insert_prepared(conn, prepared) })
}

/// 複数件を 1 トランザクションで受理する。結果は入力と同じ長さ・位置対応。
///
/// - 空リストはトランザクションを張らず `Ok([])`。
/// - destinations/payloads/delivery_ids の不整合は事前検証し、その項目だけ
///   item-level の `Error(Misuse)` にする(他の正常項目はまとめて commit)。
/// - batch 実行が SQLite の制約エラーで失敗したら全体を rollback し、元の順序で
///   1 件ずつ再実行して正常項目のみ commit する(重複 event/delivery の隔離)。
/// - 制約以外のエラー (Busy/Io/Full/Interrupt/Misuse) は rollback して外側
///   `Error` を返す。この batch が commit した項目はない。
pub fn accept_many(
  conn: sqlight.Connection,
  items: List(AcceptItem),
) -> Result(List(Result(List(Delivery), sqlight.Error)), sqlight.Error) {
  case items {
    [] -> Ok([])
    _ -> {
      let prepared = list.map(items, prepare_item)
      let valid = valid_accepts(prepared, [])
      case valid {
        [] ->
          Ok(
            list.map(prepared, fn(item) {
              case item {
                PreparedOk(_) ->
                  Error(sqlight.SqlightError(
                    sqlight.Misuse,
                    "invalid prepared accept",
                    -1,
                  ))
                PreparedError(error) -> Error(error)
              }
            }),
          )
        _ ->
          case run_accept_batch(conn, valid) {
            Ok(results) -> Ok(attach_accept_results(prepared, results))
            Error(error) ->
              case is_constraint_error(error) {
                True -> Ok(fallback_accept_items(conn, prepared))
                False -> Error(error)
              }
          }
      }
    }
  }
}

type PreparedAccept {
  PreparedAccept(
    event: Event,
    serialized: SerializedEventRow,
    deliveries: List(#(String, Option(String))),
    delivery_ids: List(String),
    now_ms: Int,
  )
}

type PreparedItem {
  PreparedOk(PreparedAccept)
  PreparedError(sqlight.Error)
}

fn prepare_item(item: AcceptItem) -> PreparedItem {
  let AcceptItem(event:, destinations:, payloads:, now_ms:, delivery_ids:) =
    item
  case prepare_accept(event, destinations, payloads, now_ms, delivery_ids) {
    Ok(prepared) -> PreparedOk(prepared)
    Error(error) -> PreparedError(error)
  }
}

fn prepare_accept(
  event: Event,
  destinations: List(String),
  payloads: List(Option(String)),
  now_ms: Int,
  delivery_ids: List(String),
) -> Result(PreparedAccept, sqlight.Error) {
  use unique <- result.try(
    prepare_deliveries(destinations, payloads, dict.new(), []),
  )
  use ids <- result.try(pad_ids(delivery_ids, list.length(unique)))
  // JSON 整形はトランザクション開始前に 1 回だけ行い、lock 保持を短くする。
  // envelope は Event ごとに 1 回だけ保存し Delivery ごとには持たない。
  Ok(PreparedAccept(
    event:,
    serialized: serialize_event_row(event),
    deliveries: unique,
    delivery_ids: ids,
    now_ms:,
  ))
}

fn valid_accepts(
  prepared: List(PreparedItem),
  acc: List(PreparedAccept),
) -> List(PreparedAccept) {
  case prepared {
    [] -> list.reverse(acc)
    [PreparedOk(accept), ..rest] -> valid_accepts(rest, [accept, ..acc])
    [PreparedError(_), ..rest] -> valid_accepts(rest, acc)
  }
}

fn run_accept_batch(
  conn: sqlight.Connection,
  valid: List(PreparedAccept),
) -> Result(List(Result(List(Delivery), sqlight.Error)), sqlight.Error) {
  in_transaction(conn, fn() {
    valid
    |> list.try_map(fn(prepared) {
      insert_prepared(conn, prepared)
      |> result.map(fn(deliveries) { Ok(deliveries) })
    })
  })
}

fn attach_accept_results(
  prepared: List(PreparedItem),
  results: List(Result(List(Delivery), sqlight.Error)),
) -> List(Result(List(Delivery), sqlight.Error)) {
  case prepared {
    [] -> []
    [PreparedError(error), ..rest] -> [
      Error(error),
      ..attach_accept_results(rest, results)
    ]
    [PreparedOk(_), ..rest] ->
      case results {
        [result, ..remaining] -> [
          result,
          ..attach_accept_results(rest, remaining)
        ]
        [] -> []
      }
  }
}

fn fallback_accept_items(
  conn: sqlight.Connection,
  prepared: List(PreparedItem),
) -> List(Result(List(Delivery), sqlight.Error)) {
  list.map(prepared, fn(item) {
    case item {
      PreparedError(error) -> Error(error)
      PreparedOk(accept) ->
        in_transaction(conn, fn() { insert_prepared(conn, accept) })
    }
  })
}

fn is_constraint_error(error: sqlight.Error) -> Bool {
  case error {
    sqlight.SqlightError(code:, ..) ->
      case code {
        sqlight.Constraint
        | sqlight.ConstraintForeignkey
        | sqlight.ConstraintNotnull
        | sqlight.ConstraintPrimarykey
        | sqlight.ConstraintUnique -> True
        _ -> False
      }
  }
}

type SerializedEventRow {
  SerializedEventRow(payload: String, metadata: String, envelope: String)
}

fn serialize_event_row(event: Event) -> SerializedEventRow {
  SerializedEventRow(
    payload: event.to_json_string(event.data),
    metadata: metadata_json(event.metadata),
    envelope: event.envelope_string(event),
  )
}

/// `begin immediate` → body → `commit`。body または commit が失敗したら
/// rollback して同じ sqlight.Error を返す。接続は再利用可能な状態に戻る。
fn in_transaction(
  conn: sqlight.Connection,
  body: fn() -> Result(a, sqlight.Error),
) -> Result(a, sqlight.Error) {
  use _ <- result.try(sqlight.exec("begin immediate", conn))
  case body() {
    Ok(value) ->
      case sqlight.exec("commit", conn) {
        Ok(_) -> Ok(value)
        Error(error) -> {
          let _ = sqlight.exec("rollback", conn)
          Error(error)
        }
      }
    Error(error) -> {
      let _ = sqlight.exec("rollback", conn)
      Error(error)
    }
  }
}

/// 同一 destination は最初の 1 件だけを残す。payload も位置対応で一緒に畳む。
fn prepare_deliveries(
  destinations: List(String),
  payloads: List(Option(String)),
  seen: Dict(String, Bool),
  acc: List(#(String, Option(String))),
) -> Result(List(#(String, Option(String))), sqlight.Error) {
  case destinations, payloads {
    [], _ -> Ok(list.reverse(acc))
    [_dest, ..], [] ->
      Error(sqlight.SqlightError(
        sqlight.Misuse,
        "payloads shorter than destinations",
        -1,
      ))
    [destination, ..rest_dest], [payload, ..rest_payload] ->
      case dict.has_key(seen, destination) {
        True -> prepare_deliveries(rest_dest, rest_payload, seen, acc)
        False ->
          prepare_deliveries(
            rest_dest,
            rest_payload,
            dict.insert(seen, destination, True),
            [#(destination, payload), ..acc],
          )
      }
  }
}

fn insert_prepared(
  conn: sqlight.Connection,
  prepared: PreparedAccept,
) -> Result(List(Delivery), sqlight.Error) {
  let PreparedAccept(event:, serialized:, deliveries:, delivery_ids:, now_ms:) =
    prepared
  use _ <- result.try(sqlight.query(
    "insert into events
       (id, source, event_type, timestamp, received_at, payload, metadata, envelope)
     values (?, ?, ?, ?, ?, ?, ?, ?)",
    on: conn,
    with: [
      sqlight.text(event.id),
      sqlight.text(event.source),
      sqlight.text(event.event_type),
      sqlight.text(event.timestamp),
      sqlight.int(now_ms),
      sqlight.text(serialized.payload),
      sqlight.text(serialized.metadata),
      sqlight.text(serialized.envelope),
    ],
    expecting: decode.success(Nil),
  ))

  list.zip(deliveries, delivery_ids)
  |> list.try_map(fn(pair) {
    let #(#(destination, payload), delivery_id) = pair
    let delivery =
      Delivery(
        id: delivery_id,
        event_id: event.id,
        destination:,
        status: Pending,
        attempts: 0,
        next_attempt_at: now_ms,
        last_attempt_at: None,
        last_error: None,
        created_at: now_ms,
        updated_at: now_ms,
        payload:,
      )
    use _ <- result.try(sqlight.query(
      "insert into deliveries (
         id, event_id, destination, status, attempts,
         next_attempt_at, last_attempt_at, last_error, created_at, updated_at, payload
       ) values (?, ?, ?, 'pending', 0, ?, null, null, ?, ?, ?)",
      on: conn,
      with: [
        sqlight.text(delivery.id),
        sqlight.text(delivery.event_id),
        sqlight.text(delivery.destination),
        sqlight.int(now_ms),
        sqlight.int(now_ms),
        sqlight.int(now_ms),
        sqlight.nullable(sqlight.text, payload),
      ],
      expecting: decode.success(Nil),
    ))
    Ok(delivery)
  })
}

fn pad_ids(
  ids: List(String),
  needed: Int,
) -> Result(List(String), sqlight.Error) {
  let have = list.length(ids)
  case have >= needed {
    True -> Ok(list.take(ids, needed))
    False ->
      Error(sqlight.SqlightError(
        sqlight.Misuse,
        "delivery_ids shorter than destinations",
        -1,
      ))
  }
}

pub fn get_event(
  conn: sqlight.Connection,
  id: String,
) -> Result(Event, EventReadError) {
  // payload/metadata は SQLite の decoder に任せず生文字列で受け取り、
  // event の JSON parser の Result で破損を判定する(エラー文言に依存しない)。
  use rows <- result.try(
    sqlight.query(
      "select id, source, event_type, timestamp, payload, metadata
       from events where id = ?",
      on: conn,
      with: [sqlight.text(id)],
      expecting: raw_event_row_decoder(),
    )
    |> result.map_error(EventUnavailable),
  )
  case rows {
    [] -> Error(EventNotFound)
    [row] ->
      case
        parse_event_columns(
          row.id,
          row.source,
          row.event_type,
          row.timestamp,
          row.payload,
          row.metadata,
        )
      {
        Ok(event) -> Ok(event)
        Error(detail) -> Error(EventCorrupt(detail))
      }
    _ ->
      Error(
        EventUnavailable(sqlight.SqlightError(
          sqlight.Misuse,
          "multiple event rows for id",
          -1,
        )),
      )
  }
}

/// 配送に使う Event Envelope 本文を返す。新規 row は保存済み envelope を
/// そのまま返し、payload/metadata を解析しない(封じ込め済み snapshot を
/// 正とする)。envelope が NULL の既存 row だけ従来どおり get_event で
/// 復号して Envelope を組み立てる。
pub fn get_event_body(
  conn: sqlight.Connection,
  id: String,
) -> Result(String, EventReadError) {
  use rows <- result.try(
    sqlight.query(
      "select envelope from events where id = ?",
      on: conn,
      with: [sqlight.text(id)],
      expecting: {
        use envelope <- decode.field(0, decode.optional(decode.string))
        decode.success(envelope)
      },
    )
    |> result.map_error(EventUnavailable),
  )
  case rows {
    [] -> Error(EventNotFound)
    [Some(envelope)] -> Ok(envelope)
    [None] -> get_event(conn, id) |> result.map(event.envelope_string)
    _ ->
      Error(
        EventUnavailable(sqlight.SqlightError(
          sqlight.Misuse,
          "multiple event rows for id",
          -1,
        )),
      )
  }
}

/// claim 後の配送ワーカーが行う storage 呼び出し回数
/// (payload なしの body 取得 + mark_success/retry/dead)。
const claim_storage_call_budget = 2

/// claim 期限に含めるスケジューリング等の小さな余裕(ms)。
pub const claim_budget_margin_ms = 1000

/// claim 後の配送ワーカーに許す最大予算(ms)。
/// 宛先 timeout(送信上限)+ storage RPC 2 回分 + 余裕。
/// body 取得と送信後 mark の両方を最悪ケースとして含む。
pub fn claim_budget_ms(destination_timeout_ms: Int) -> Int {
  int.max(destination_timeout_ms, 0)
  + claim_storage_call_budget
  * call_timeout_ms
  + claim_budget_margin_ms
}

/// `now_ms` に claim した行の claim_deadline_ms。
pub fn claim_deadline_at(now_ms: Int, destination_timeout_ms: Int) -> Int {
  now_ms + claim_budget_ms(destination_timeout_ms)
}

/// 宛先情報を持たない従来 claim。claim_deadline_ms は NULL のままにし、
/// reaper は従来の宛先別閾値にフォールバックする(後方互換)。
pub fn claim_due(
  conn: sqlight.Connection,
  now_ms: Int,
  limit: Int,
) -> Result(List(Delivery), sqlight.Error) {
  // updated_at が claim 世代 token を兼ねる。reap と claim が同じミリ秒に
  // 重なっても前値と衝突しないよう、必ず直前の値より大きくする。
  // RETURNING で返る updated_at がそのまま mark_* の token になる。
  sqlight.query(
    "update deliveries
     set status = 'delivering', updated_at = max(?, updated_at + 1),
         claim_deadline_ms = null
     where id in (
       select id from deliveries
       where status in ('pending', 'retry_scheduled')
         and next_attempt_at <= ?
       order by next_attempt_at
       limit ?
     )
     returning id, event_id, destination, status, attempts, next_attempt_at,
            last_attempt_at, last_error, created_at, updated_at, payload",
    on: conn,
    with: [sqlight.int(now_ms), sqlight.int(now_ms), sqlight.int(limit)],
    expecting: delivery_with_payload_decoder(),
  )
}

/// 宛先ごとの `claim_deadline_ms` を設定して due を claim する。
/// `deadlines` に無い宛先は `fallback_deadline_ms` を使う。
/// 宛先名はすべて placeholder で渡す。
pub fn claim_due_with_deadlines(
  conn: sqlight.Connection,
  now_ms: Int,
  limit: Int,
  deadlines: List(#(String, Int)),
  fallback_deadline_ms: Int,
) -> Result(List(Delivery), sqlight.Error) {
  let deadline_assignment = case deadlines {
    [] -> "claim_deadline_ms = ?"
    _ ->
      "claim_deadline_ms = case destination "
      <> string.join(list.map(deadlines, fn(_) { "when ? then ?" }), " ")
      <> " else ? end"
  }
  let deadline_args =
    list.flat_map(deadlines, fn(entry) {
      let #(destination, deadline) = entry
      [sqlight.text(destination), sqlight.int(deadline)]
    })
  let args = [
    sqlight.int(now_ms),
    ..list.append(deadline_args, [
      sqlight.int(fallback_deadline_ms),
      sqlight.int(now_ms),
      sqlight.int(limit),
    ])
  ]
  sqlight.query("update deliveries
     set status = 'delivering',
         updated_at = max(?, updated_at + 1),
         " <> deadline_assignment <> "
     where id in (
       select id from deliveries
       where status in ('pending', 'retry_scheduled')
         and next_attempt_at <= ?
       order by next_attempt_at
       limit ?
     )
     returning id, event_id, destination, status, attempts, next_attempt_at,
            last_attempt_at, last_error, created_at, updated_at, payload", on: conn, with: args, expecting: delivery_with_payload_decoder())
}

/// delivering の行にだけ効く。戻り値は更新件数。
/// token は claim 時に返った updated_at(claim 世代)。
/// reaper に奪取された後の旧ワーカーの遅延完了は 0 件になり、
/// 呼出側は確定しなかったことを検知できる。
pub fn mark_success(
  conn: sqlight.Connection,
  id: String,
  attempts: Int,
  now_ms: Int,
  token: Int,
) -> Result(Int, sqlight.Error) {
  update_delivery(
    conn,
    id,
    Succeeded,
    attempts,
    None,
    now_ms,
    now_ms,
    None,
    token,
  )
}

/// delivering の行にだけ効き、かつ token(claim 時の updated_at)が現在値と
/// 一致する行にだけ効く。戻り値は更新件数。
/// reaper に奪取されて新世代が claim した後の旧ワーカーの遅延完了は
/// 0 件になり、呼出側は確定しなかったことを検知できる。
pub fn mark_retry(
  conn: sqlight.Connection,
  id: String,
  attempts: Int,
  next_attempt_at: Int,
  error: String,
  now_ms: Int,
  token: Int,
) -> Result(Int, sqlight.Error) {
  update_delivery(
    conn,
    id,
    RetryScheduled,
    attempts,
    Some(next_attempt_at),
    now_ms,
    now_ms,
    Some(error),
    token,
  )
}

pub fn mark_dead(
  conn: sqlight.Connection,
  id: String,
  attempts: Int,
  error: String,
  now_ms: Int,
  token: Int,
) -> Result(Int, sqlight.Error) {
  update_delivery(
    conn,
    id,
    DeadLetter,
    attempts,
    None,
    now_ms,
    now_ms,
    Some(error),
    token,
  )
}

fn update_delivery(
  conn: sqlight.Connection,
  id: String,
  status: DeliveryStatus,
  attempts: Int,
  next_attempt_at: Option(Int),
  last_attempt_at: Int,
  now_ms: Int,
  error: Option(String),
  token: Int,
) -> Result(Int, sqlight.Error) {
  // mark_* は delivering の間だけ有効。さらに claim 世代 token(claim 時に
  // 返った updated_at)が現在値と一致する行にだけ効く。reaper 後に新世代が
  // claim した行を、旧ワーカーの遅延完了が上書きできない(F2)。
  // next_attempt_at は retry 時のみ更新し、None では既存値を維持する。
  use _ <- result.try(sqlight.query(
    "update deliveries
     set status = ?, attempts = ?,
         next_attempt_at = coalesce(?, next_attempt_at),
         last_attempt_at = ?, last_error = ?, updated_at = ?,
         claim_deadline_ms = null
     where id = ? and status = 'delivering' and updated_at = ?",
    on: conn,
    with: [
      sqlight.text(status_name(status)),
      sqlight.int(attempts),
      sqlight.nullable(sqlight.int, next_attempt_at),
      sqlight.int(last_attempt_at),
      sqlight.nullable(sqlight.text, error),
      sqlight.int(now_ms),
      sqlight.text(id),
      sqlight.int(token),
    ],
    expecting: decode.success(Nil),
  ))
  changed_rows(conn)
}

/// updated_at が cutoff_ms より前の delivering を pending に戻し、
/// 戻した件数を返す。
/// 戻した行の updated_at は now_ms に置き換わるため、旧 claim の token は
/// 失効し、旧ワーカーの mark_* は以後 0 件になる(F2)。
/// claim_deadline_ms がある行はその期限到達時のみ再キューし、
/// NULL の既存行だけ従来の cutoff_ms 判定にフォールバックする。
pub fn reap_stale_delivering(
  conn: sqlight.Connection,
  cutoff_ms: Int,
  now_ms: Int,
) -> Result(Int, sqlight.Error) {
  use _ <- result.try(sqlight.query(
    "update deliveries
     set status = 'pending', updated_at = ?, claim_deadline_ms = null
     where status = 'delivering'
       and ((claim_deadline_ms is not null and claim_deadline_ms <= ?)
            or (claim_deadline_ms is null and updated_at < ?))",
    on: conn,
    with: [sqlight.int(now_ms), sqlight.int(now_ms), sqlight.int(cutoff_ms)],
    expecting: decode.success(Nil),
  ))
  changed_rows(conn)
}

/// 宛先ごとの stale 閾値(ミリ秒)で delivering を pending に戻し、件数を返す。
/// claim_deadline_ms がある行は `claim_deadline_ms <= now_ms` のときだけ対象。
/// NULL の既存行は `now_ms - updated_at >= threshold(destination)` のとき対象。
/// `thresholds` に無い宛先(設定から削除された destination など)は
/// `fallback_threshold_ms` を使う。更新条件は 1 本の parameter 化 SQL で
/// 評価し、宛先名はすべて placeholder で渡す。戻した行の updated_at は
/// now_ms に置き換わるため旧 claim の token は失効する(F2)。
pub fn reap_stale_delivering_with_thresholds(
  conn: sqlight.Connection,
  thresholds: List(#(String, Int)),
  fallback_threshold_ms: Int,
  now_ms: Int,
) -> Result(Int, sqlight.Error) {
  let fallback_cutoff_ms = now_ms - fallback_threshold_ms
  let #(sql, args) =
    reap_stale_with_thresholds_sql(thresholds, fallback_cutoff_ms, now_ms)
  use _ <- result.try(sqlight.query(
    sql,
    on: conn,
    with: args,
    expecting: decode.success(Nil),
  ))
  changed_rows(conn)
}

fn reap_stale_with_thresholds_sql(
  thresholds: List(#(String, Int)),
  fallback_cutoff_ms: Int,
  now_ms: Int,
) -> #(String, List(sqlight.Value)) {
  case thresholds {
    [] -> #(
      "update deliveries
         set status = 'pending', updated_at = ?, claim_deadline_ms = null
         where status = 'delivering'
           and ((claim_deadline_ms is not null and claim_deadline_ms <= ?)
                or (claim_deadline_ms is null and updated_at <= ?))",
      [
        sqlight.int(now_ms),
        sqlight.int(now_ms),
        sqlight.int(fallback_cutoff_ms),
      ],
    )
    _ -> {
      let when_clauses =
        list.map(thresholds, fn(_) { "when ? then ?" })
        |> string.join(" ")
      let cutoff_args =
        list.flat_map(thresholds, fn(pair) {
          let #(destination, threshold_ms) = pair
          [sqlight.text(destination), sqlight.int(now_ms - threshold_ms)]
        })
      #("update deliveries
         set status = 'pending', updated_at = ?, claim_deadline_ms = null
         where status = 'delivering'
           and ((claim_deadline_ms is not null and claim_deadline_ms <= ?)
                or (claim_deadline_ms is null and updated_at <= case destination " <> when_clauses <> " else ? end))", [
        sqlight.int(now_ms),
        sqlight.int(now_ms),
        ..list.append(cutoff_args, [sqlight.int(fallback_cutoff_ms)])
      ])
    }
  }
}

pub fn list_dead(
  conn: sqlight.Connection,
) -> Result(List(Delivery), sqlight.Error) {
  sqlight.query(
    "select id, event_id, destination, status, attempts, next_attempt_at,
            last_attempt_at, last_error, created_at, updated_at
     from deliveries
     where status = 'dead_letter'
     order by updated_at",
    on: conn,
    with: [],
    expecting: delivery_decoder(),
  )
}

pub fn retry_dead(
  conn: sqlight.Connection,
  id: String,
  now_ms: Int,
) -> Result(Int, sqlight.Error) {
  sqlight.query(
    "update deliveries
     set status = 'pending', attempts = 0, next_attempt_at = ?,
         last_error = null, updated_at = ?, claim_deadline_ms = null
     where id = ? and status = 'dead_letter'",
    on: conn,
    with: [sqlight.int(now_ms), sqlight.int(now_ms), sqlight.text(id)],
    expecting: decode.success(Nil),
  )
  |> result.map(fn(_) { Nil })
  |> result.try(fn(_) { changed_rows(conn) })
}

pub fn delete_dead(
  conn: sqlight.Connection,
  id: String,
) -> Result(Int, sqlight.Error) {
  sqlight.query(
    "delete from deliveries where id = ? and status = 'dead_letter'",
    on: conn,
    with: [sqlight.text(id)],
    expecting: decode.success(Nil),
  )
  |> result.map(fn(_) { Nil })
  |> result.try(fn(_) { changed_rows(conn) })
}

fn changed_rows(conn: sqlight.Connection) -> Result(Int, sqlight.Error) {
  use rows <- result.try(
    sqlight.query("select changes()", on: conn, with: [], expecting: {
      use n <- decode.field(0, decode.int)
      decode.success(n)
    }),
  )
  case rows {
    [n] -> Ok(n)
    _ -> Ok(0)
  }
}

// ---------------------------------------------------------------------------
// #30: retention prune
// 削除対象は succeeded / dead_letter の terminal な Delivery と、
// 参照する Delivery が残っていない古い Event(孤児)だけ。
// pending / delivering / retry_scheduled は絶対に消さない。
// ---------------------------------------------------------------------------

/// 1 日(ミリ秒)。日数はこの単位で now_ms から引いて cutoff にする。
const ms_per_day = 86_400_000

/// retention prune の 1 バッチで各区分から削除する最大行数。自動 prune
/// (dispatcher) と手動 `vectum prune` が共有し、1 トランザクション /
/// storage actor 占有を有界にして長時間の write lock を避ける。
pub const prune_batch_size = 500

/// retention のいずれかの区分が 0 より大きければ自動 prune が有効。
pub fn retention_enabled(retention: Retention) -> Bool {
  let Retention(succeeded_days:, dead_letter_days:, events_days:) = retention
  succeeded_days > 0 || dead_letter_days > 0 || events_days > 0
}

/// retention に従って terminal な行を削除する。1 トランザクションで
/// deliveries → 孤児 events の順に消し、失敗時は全体をロールバックする。
/// 日数 0 の区分は削除しない(無期限保持)。
pub fn prune(
  conn: sqlight.Connection,
  now_ms: Int,
  retention: Retention,
) -> Result(PruneCounts, sqlight.Error) {
  in_transaction(conn, fn() { prune_in_tx(conn, now_ms, retention) })
}

/// prune と同じ削除判定を SELECT COUNT(*) だけで集計し、件数だけ返す
/// (dry-run)。deferred の読み取りトランザクションを使い、DELETE も
/// write lock も取らないため、サーバ稼働中の write を妨げない。
pub fn prune_dry_run(
  conn: sqlight.Connection,
  now_ms: Int,
  retention: Retention,
) -> Result(PruneCounts, sqlight.Error) {
  in_read_transaction(conn, fn() {
    prune_dry_run_in_tx(conn, now_ms, retention)
  })
}

/// 読み取り専用の deferred トランザクション。最初の SELECT でスナップショットを
/// 固定し、commit/rollback で解放する。書込みは行わない。
fn in_read_transaction(
  conn: sqlight.Connection,
  body: fn() -> Result(a, sqlight.Error),
) -> Result(a, sqlight.Error) {
  use _ <- result.try(sqlight.exec("begin deferred", conn))
  case body() {
    Ok(value) ->
      case sqlight.exec("commit", conn) {
        Ok(_) -> Ok(value)
        Error(error) -> {
          let _ = sqlight.exec("rollback", conn)
          Error(error)
        }
      }
    Error(error) -> {
      let _ = sqlight.exec("rollback", conn)
      Error(error)
    }
  }
}

fn prune_dry_run_in_tx(
  conn: sqlight.Connection,
  now_ms: Int,
  retention: Retention,
) -> Result(PruneCounts, sqlight.Error) {
  let Retention(succeeded_days:, dead_letter_days:, events_days:) = retention
  let succeeded_cutoff = now_ms - succeeded_days * ms_per_day
  let dead_letter_cutoff = now_ms - dead_letter_days * ms_per_day
  let events_cutoff = now_ms - events_days * ms_per_day
  use succeeded <- result.try(case succeeded_days > 0 {
    True -> count_old_deliveries(conn, Succeeded, succeeded_cutoff)
    False -> Ok(0)
  })
  use dead_letter <- result.try(case dead_letter_days > 0 {
    True -> count_old_deliveries(conn, DeadLetter, dead_letter_cutoff)
    False -> Ok(0)
  })
  // 実際の prune は Delivery を消した後に孤児 Event を消す。dry-run では
  // 削除対象の terminal Delivery を「残らないもの」として数える。
  use events <- result.try(case events_days > 0 {
    True ->
      count_orphan_events_after_prune(
        conn,
        events_cutoff,
        case succeeded_days > 0 {
          True -> Some(succeeded_cutoff)
          False -> None
        },
        case dead_letter_days > 0 {
          True -> Some(dead_letter_cutoff)
          False -> None
        },
      )
    False -> Ok(0)
  })
  Ok(PruneCounts(succeeded:, dead_letter:, events:))
}

fn count_old_deliveries(
  conn: sqlight.Connection,
  status: DeliveryStatus,
  cutoff_ms: Int,
) -> Result(Int, sqlight.Error) {
  count_rows(
    conn,
    "select count(*) from deliveries where status = ? and updated_at < ?",
    [sqlight.text(status_name(status)), sqlight.int(cutoff_ms)],
  )
}

/// events_cutoff より古く、prune 対象の terminal Delivery を除いた後に
/// 参照する Delivery が 1 件も残らない Event を数える。
fn count_orphan_events_after_prune(
  conn: sqlight.Connection,
  events_cutoff: Int,
  succeeded_cutoff: Option(Int),
  dead_letter_cutoff: Option(Int),
) -> Result(Int, sqlight.Error) {
  let conditions: List(String) = []
  let args: List(sqlight.Value) = []
  let #(conditions, args) = case succeeded_cutoff {
    Some(cutoff) -> #(
      ["(deliveries.status = 'succeeded' and deliveries.updated_at < ?)"],
      [sqlight.int(cutoff)],
    )
    None -> #(conditions, args)
  }
  let #(conditions, args) = case dead_letter_cutoff {
    Some(cutoff) -> #(
      list.append(conditions, [
        "(deliveries.status = 'dead_letter' and deliveries.updated_at < ?)",
      ]),
      list.append(args, [sqlight.int(cutoff)]),
    )
    None -> #(conditions, args)
  }
  let sql = case conditions {
    [] ->
      "select count(*) from events
       where events.received_at < ?
         and not exists (
           select 1 from deliveries
           where deliveries.event_id = events.id
         )"
    _ -> "select count(*) from events
       where events.received_at < ?
         and not exists (
           select 1 from deliveries
           where deliveries.event_id = events.id
             and not (" <> string.join(conditions, " or ") <> "))"
  }
  count_rows(conn, sql, [sqlight.int(events_cutoff), ..args])
}

fn count_rows(
  conn: sqlight.Connection,
  sql: String,
  args: List(sqlight.Value),
) -> Result(Int, sqlight.Error) {
  use rows <- result.try(
    sqlight.query(sql, on: conn, with: args, expecting: {
      use count <- decode.field(0, decode.int)
      decode.success(count)
    }),
  )
  case rows {
    [count] -> Ok(count)
    _ -> Ok(0)
  }
}

fn prune_in_tx(
  conn: sqlight.Connection,
  now_ms: Int,
  retention: Retention,
) -> Result(PruneCounts, sqlight.Error) {
  let Retention(succeeded_days:, dead_letter_days:, events_days:) = retention
  use succeeded <- result.try(case succeeded_days > 0 {
    True ->
      delete_old_deliveries(
        conn,
        Succeeded,
        now_ms - succeeded_days * ms_per_day,
      )
    False -> Ok(0)
  })
  use dead_letter <- result.try(case dead_letter_days > 0 {
    True ->
      delete_old_deliveries(
        conn,
        DeadLetter,
        now_ms - dead_letter_days * ms_per_day,
      )
    False -> Ok(0)
  })
  // 直前に消した Delivery の Event も孤児として対象になる(FK 安全な順序)。
  use events <- result.try(case events_days > 0 {
    True -> delete_old_orphan_events(conn, now_ms - events_days * ms_per_day)
    False -> Ok(0)
  })
  Ok(PruneCounts(succeeded:, dead_letter:, events:))
}

/// status が一致し updated_at が cutoff より前の Delivery を削除し、件数を返す。
fn delete_old_deliveries(
  conn: sqlight.Connection,
  status: DeliveryStatus,
  cutoff_ms: Int,
) -> Result(Int, sqlight.Error) {
  use _ <- result.try(sqlight.query(
    "delete from deliveries where status = ? and updated_at < ?",
    on: conn,
    with: [sqlight.text(status_name(status)), sqlight.int(cutoff_ms)],
    expecting: decode.success(Nil),
  ))
  changed_rows(conn)
}

/// received_at が cutoff より前で、参照する Delivery が 1 件も残っていない
/// Event だけを削除し、件数を返す。FK 制約を壊さないよう孤児のみ対象。
fn delete_old_orphan_events(
  conn: sqlight.Connection,
  cutoff_ms: Int,
) -> Result(Int, sqlight.Error) {
  use _ <- result.try(sqlight.query(
    "delete from events
     where received_at < ?
       and not exists (
         select 1 from deliveries where deliveries.event_id = events.id
       )",
    on: conn,
    with: [sqlight.int(cutoff_ms)],
    expecting: decode.success(Nil),
  ))
  changed_rows(conn)
}

/// 自動 prune 用の有界バッチ削除(#80)。1 トランザクションで各区分を
/// 最大 limit 行だけ削除する。dispatcher は limit 件に達したら次バッチを
/// 別の storage 呼び出しで実行するため、 accept/claim が途中で割り込める。
/// 削除規則 (terminal のみ・孤児 Event のみ・Delivery → Event の順) は
/// `prune` と同じ。
pub fn prune_batch(
  conn: sqlight.Connection,
  now_ms: Int,
  retention: Retention,
  limit: Int,
) -> Result(PruneBatchOutcome, sqlight.Error) {
  let batch_limit = int.max(limit, 1)
  in_transaction(conn, fn() {
    prune_batch_in_tx(conn, now_ms, retention, batch_limit)
  })
}

fn prune_batch_in_tx(
  conn: sqlight.Connection,
  now_ms: Int,
  retention: Retention,
  limit: Int,
) -> Result(PruneBatchOutcome, sqlight.Error) {
  let Retention(succeeded_days:, dead_letter_days:, events_days:) = retention
  use succeeded <- result.try(case succeeded_days > 0 {
    True ->
      delete_old_deliveries_batch(
        conn,
        Succeeded,
        now_ms - succeeded_days * ms_per_day,
        limit,
      )
    False -> Ok(0)
  })
  use dead_letter <- result.try(case dead_letter_days > 0 {
    True ->
      delete_old_deliveries_batch(
        conn,
        DeadLetter,
        now_ms - dead_letter_days * ms_per_day,
        limit,
      )
    False -> Ok(0)
  })
  use events <- result.try(case events_days > 0 {
    True ->
      delete_old_orphan_events_batch(
        conn,
        now_ms - events_days * ms_per_day,
        limit,
      )
    False -> Ok(0)
  })
  let more = succeeded >= limit || dead_letter >= limit || events >= limit
  Ok(PruneBatchOutcome(
    counts: PruneCounts(succeeded:, dead_letter:, events:),
    more:,
  ))
}

fn delete_old_deliveries_batch(
  conn: sqlight.Connection,
  status: DeliveryStatus,
  cutoff_ms: Int,
  limit: Int,
) -> Result(Int, sqlight.Error) {
  use _ <- result.try(sqlight.query(
    "delete from deliveries where id in (
       select id from deliveries
       where status = ? and updated_at < ?
       order by updated_at
       limit ?
     )",
    on: conn,
    with: [
      sqlight.text(status_name(status)),
      sqlight.int(cutoff_ms),
      sqlight.int(limit),
    ],
    expecting: decode.success(Nil),
  ))
  changed_rows(conn)
}

fn delete_old_orphan_events_batch(
  conn: sqlight.Connection,
  cutoff_ms: Int,
  limit: Int,
) -> Result(Int, sqlight.Error) {
  use _ <- result.try(sqlight.query(
    "delete from events where id in (
       select events.id from events
       where events.received_at < ?
         and not exists (
           select 1 from deliveries where deliveries.event_id = events.id
         )
       order by events.received_at
       limit ?
     )",
    on: conn,
    with: [sqlight.int(cutoff_ms), sqlight.int(limit)],
    expecting: decode.success(Nil),
  ))
  changed_rows(conn)
}

pub fn count_pending(conn: sqlight.Connection) -> Result(Int, sqlight.Error) {
  use rows <- result.try(
    sqlight.query(
      "select count(*) from deliveries
     where status in ('pending', 'delivering', 'retry_scheduled')",
      on: conn,
      with: [],
      expecting: {
        use n <- decode.field(0, decode.int)
        decode.success(n)
      },
    ),
  )
  case rows {
    [n] -> Ok(n)
    _ -> Ok(0)
  }
}

pub fn ping(conn: sqlight.Connection) -> Result(Nil, sqlight.Error) {
  sqlight.query("select 1", on: conn, with: [], expecting: decode.success(Nil))
  |> result.replace(Nil)
}

pub fn start(path: String) -> Result(Store, String) {
  case start_supervised(path) {
    Ok(started) -> Ok(started.data)
    Error(error) -> Error(string.inspect(error))
  }
}

/// 読み取り専用の運用 CLI 用。migrate せず `mode=ro` 接続だけを使う。
pub fn start_readonly(path: String) -> Result(Store, String) {
  case start_actor(path, connect_readonly) {
    Ok(started) -> Ok(started.data)
    Error(error) -> Error(string.inspect(error))
  }
}

/// Supervisor 配下用。Started をそのまま返す。
pub fn start_supervised(
  path: String,
) -> Result(actor.Started(Store), actor.StartError) {
  start_actor(path, prepare_rw)
}

fn prepare_rw(path: String) -> Result(sqlight.Connection, sqlight.Error) {
  case connect(path) {
    Error(error) -> Error(error)
    Ok(conn) ->
      case migrate(conn) {
        Error(error) -> {
          let _ = sqlight.close(conn)
          Error(error)
        }
        // ここでは recover() を呼ばない。actor 再起動時に実行中ワーカーの
        // 配送を即 requeue すると二重送信になるため、滞留は reaper に委ねる。
        // 全件復旧はプロセス起動時に open_and_recover で明示的に行う。
        Ok(_) -> Ok(conn)
      }
  }
}

/// 既存 DB のマイグレーション(索引作成含む)が大きい環境でも初期化が
/// タイムアウトしないよう 10 秒待つ。
const init_timeout_ms = 10_000

fn start_actor(
  path: String,
  prepare: fn(String) -> Result(sqlight.Connection, sqlight.Error),
) -> Result(actor.Started(Store), actor.StartError) {
  actor.new_with_initialiser(init_timeout_ms, fn(subject) {
    case prepare(path) {
      Error(error) -> Error(string.inspect(error))
      Ok(conn) -> {
        // 同時に到着した単発 accept をまとめるため、actor 自身の subject で
        // 待機中のメッセージを非ブロッキングに取り出す selector を保持する。
        let drain_selector =
          process.new_selector()
          |> process.select_map(subject, fn(message) { message })
        actor.initialised(ActorState(conn:, subject:, drain_selector:))
        |> actor.returning(Store(subject))
        |> Ok
      }
    }
  })
  |> actor.on_message(handle)
  |> actor.start
}

type ActorState {
  ActorState(
    conn: sqlight.Connection,
    subject: Subject(Message),
    drain_selector: Selector(Message),
  )
}

const max_coalesced_accepts = 32

/// SQLite の busy_timeout (5000ms) より大きい呼び出しタイムアウト。
/// WAL のロック待ちで storage 呼び出しが busy_timeout より先に切れないようにする。
pub const call_timeout_ms = 10_000

/// process.call は応答なし・先方死で panic するため、監視付き select で待つ。
/// 使い捨てリレー経由にすることで、タイムアウト後の遅延応答を呼出側の
/// メールボックスに残さない。応答本体の型を問わない `await_call` に輸送失敗を
/// 切り出し、既存呼出側は `try_call` で sqlight.Error に、`call_get_event` は
/// EventUnavailable に写す。
fn await_call(
  subject: Subject(Message),
  timeout: Int,
  make_request: fn(Subject(a)) -> Message,
) -> Result(a, rpc.CallError) {
  rpc.call(subject, timeout, make_request)
}

fn call_failure_to_sqlight(error: rpc.CallError) -> sqlight.Error {
  case error {
    rpc.NoOwner ->
      sqlight.SqlightError(
        sqlight.GenericError,
        "storage callee has no owner",
        -1,
      )
    rpc.CalleeExited ->
      sqlight.SqlightError(sqlight.Interrupt, "storage callee exited", -1)
    rpc.TimedOut ->
      sqlight.SqlightError(sqlight.BusyTimeout, "storage call timeout", -1)
  }
}

fn try_call(
  subject: Subject(Message),
  timeout: Int,
  make_request: fn(Subject(Result(t, sqlight.Error))) -> Message,
) -> Result(t, sqlight.Error) {
  use reply <- result.try(
    await_call(subject, timeout, make_request)
    |> result.map_error(call_failure_to_sqlight),
  )
  reply
}

pub fn call_accept(
  store: Store,
  event: Event,
  destinations: List(String),
  now_ms: Int,
  delivery_ids: List(String),
) -> Result(List(Delivery), sqlight.Error) {
  call_accept_with_payloads(
    store,
    event,
    destinations,
    list.map(destinations, fn(_) { None }),
    now_ms,
    delivery_ids,
  )
}

/// RPC タイムアウトを呼び出しごとに指定する低レベル入口(テスト支援)。
/// リクエストの `deadline_ms` は呼出側が対応する期限を設定する。
pub fn call_with_timeout(
  store: Store,
  timeout_ms: Int,
  make_request: fn(Subject(Result(reply, sqlight.Error))) -> Message,
) -> Result(reply, sqlight.Error) {
  try_call(store.subject, timeout_ms, make_request)
}

pub fn call_accept_with_payloads(
  store: Store,
  event: Event,
  destinations: List(String),
  payloads: List(Option(String)),
  now_ms: Int,
  delivery_ids: List(String),
) -> Result(List(Delivery), sqlight.Error) {
  let deadline_ms = clock.now_ms() + call_timeout_ms
  try_call(store.subject, call_timeout_ms, fn(reply) {
    Accept(
      reply:,
      event:,
      destinations:,
      payloads:,
      now_ms:,
      delivery_ids:,
      deadline_ms:,
    )
  })
}

/// 複数件受理を storage actor に依頼する。結果は items と位置対応。
pub fn call_accept_many(
  store: Store,
  items: List(AcceptItem),
) -> Result(List(Result(List(Delivery), sqlight.Error)), sqlight.Error) {
  let deadline_ms = clock.now_ms() + call_timeout_ms
  try_call(store.subject, call_timeout_ms, fn(reply) {
    AcceptMany(reply:, items:, deadline_ms:)
  })
}

pub fn call_get_event(
  store: Store,
  id: String,
) -> Result(Event, EventReadError) {
  let deadline_ms = clock.now_ms() + call_timeout_ms
  case
    await_call(store.subject, call_timeout_ms, fn(reply) {
      GetEvent(reply:, id:, deadline_ms:)
    })
  {
    Ok(Ok(event)) -> Ok(event)
    Ok(Error(error)) -> Error(error)
    Error(error) -> Error(EventUnavailable(call_failure_to_sqlight(error)))
  }
}

pub fn call_get_event_body(
  store: Store,
  id: String,
) -> Result(String, EventReadError) {
  let deadline_ms = clock.now_ms() + call_timeout_ms
  case
    await_call(store.subject, call_timeout_ms, fn(reply) {
      GetEventBody(reply:, id:, deadline_ms:)
    })
  {
    Ok(Ok(body)) -> Ok(body)
    Ok(Error(error)) -> Error(error)
    Error(error) -> Error(EventUnavailable(call_failure_to_sqlight(error)))
  }
}

pub fn call_claim_due(
  store: Store,
  now_ms: Int,
  limit: Int,
) -> Result(List(Delivery), sqlight.Error) {
  let deadline_ms = clock.now_ms() + call_timeout_ms
  try_call(store.subject, call_timeout_ms, fn(reply) {
    ClaimDue(
      reply:,
      now_ms:,
      limit:,
      deadlines: [],
      fallback_deadline_ms: None,
      deadline_ms:,
    )
  })
}

/// dispatcher が claim 時点の設定から計算した宛先別期限で claiming する。
pub fn call_claim_due_with_deadlines(
  store: Store,
  now_ms: Int,
  limit: Int,
  deadlines: List(#(String, Int)),
  fallback_deadline_ms: Int,
) -> Result(List(Delivery), sqlight.Error) {
  let deadline_ms = clock.now_ms() + call_timeout_ms
  try_call(store.subject, call_timeout_ms, fn(reply) {
    ClaimDue(
      reply:,
      now_ms:,
      limit:,
      deadlines:,
      fallback_deadline_ms: Some(fallback_deadline_ms),
      deadline_ms:,
    )
  })
}

pub fn call_mark_success(
  store: Store,
  id: String,
  attempts: Int,
  now_ms: Int,
  token: Int,
) -> Result(Int, sqlight.Error) {
  let deadline_ms = clock.now_ms() + call_timeout_ms
  try_call(store.subject, call_timeout_ms, fn(reply) {
    MarkSuccess(reply:, id:, attempts:, now_ms:, token:, deadline_ms:)
  })
}

pub fn call_mark_retry(
  store: Store,
  id: String,
  attempts: Int,
  next_attempt_at: Int,
  error: String,
  now_ms: Int,
  token: Int,
) -> Result(Int, sqlight.Error) {
  let deadline_ms = clock.now_ms() + call_timeout_ms
  try_call(store.subject, call_timeout_ms, fn(reply) {
    MarkRetry(
      reply:,
      id:,
      attempts:,
      next_attempt_at:,
      error:,
      now_ms:,
      token:,
      deadline_ms:,
    )
  })
}

pub fn call_mark_dead(
  store: Store,
  id: String,
  attempts: Int,
  error: String,
  now_ms: Int,
  token: Int,
) -> Result(Int, sqlight.Error) {
  let deadline_ms = clock.now_ms() + call_timeout_ms
  try_call(store.subject, call_timeout_ms, fn(reply) {
    MarkDead(reply:, id:, attempts:, error:, now_ms:, token:, deadline_ms:)
  })
}

pub fn call_reap_stale(
  store: Store,
  cutoff_ms: Int,
  now_ms: Int,
) -> Result(Int, sqlight.Error) {
  let deadline_ms = clock.now_ms() + call_timeout_ms
  try_call(store.subject, call_timeout_ms, fn(reply) {
    ReapStale(reply:, cutoff_ms:, now_ms:, deadline_ms:)
  })
}

/// 宛先別 stale 閾値で reaper を実行する。thresholds は
/// `#(destination, threshold_ms)`、設定に無い宛先は fallback_ms を使う。
/// claim_deadline_ms がある行はそちらを優先する。
pub fn call_reap_stale_with_thresholds(
  store: Store,
  thresholds: List(#(String, Int)),
  fallback_ms: Int,
  now_ms: Int,
) -> Result(Int, sqlight.Error) {
  let deadline_ms = clock.now_ms() + call_timeout_ms
  try_call(store.subject, call_timeout_ms, fn(reply) {
    ReapStaleWithThresholds(
      reply:,
      thresholds:,
      fallback_ms:,
      now_ms:,
      deadline_ms:,
    )
  })
}

pub fn call_list_dead(store: Store) -> Result(List(Delivery), sqlight.Error) {
  let deadline_ms = clock.now_ms() + call_timeout_ms
  try_call(store.subject, call_timeout_ms, fn(reply) {
    ListDead(reply:, deadline_ms:)
  })
}

pub fn call_retry_dead(
  store: Store,
  id: String,
  now_ms: Int,
) -> Result(Int, sqlight.Error) {
  let deadline_ms = clock.now_ms() + call_timeout_ms
  try_call(store.subject, call_timeout_ms, fn(reply) {
    RetryDead(reply:, id:, now_ms:, deadline_ms:)
  })
}

pub fn call_delete_dead(
  store: Store,
  id: String,
) -> Result(Int, sqlight.Error) {
  let deadline_ms = clock.now_ms() + call_timeout_ms
  try_call(store.subject, call_timeout_ms, fn(reply) {
    DeleteDead(reply:, id:, deadline_ms:)
  })
}

pub fn call_prune(
  store: Store,
  now_ms: Int,
  retention: Retention,
) -> Result(PruneCounts, sqlight.Error) {
  let deadline_ms = clock.now_ms() + call_timeout_ms
  try_call(store.subject, call_timeout_ms, fn(reply) {
    Prune(reply:, now_ms:, retention:, deadline_ms:)
  })
}

pub fn call_prune_dry_run(
  store: Store,
  now_ms: Int,
  retention: Retention,
) -> Result(PruneCounts, sqlight.Error) {
  let deadline_ms = clock.now_ms() + call_timeout_ms
  try_call(store.subject, call_timeout_ms, fn(reply) {
    PruneDryRun(reply:, now_ms:, retention:, deadline_ms:)
  })
}

/// #80: 自動 prune の有界バッチ。1 回の呼び出しで storage actor を占有する
/// 時間を limit 行分に抑え、dispatcher 側は結果を見て次バッチを呼ぶ。
pub fn call_prune_batch(
  store: Store,
  now_ms: Int,
  retention: Retention,
  limit: Int,
) -> Result(PruneBatchOutcome, sqlight.Error) {
  let deadline_ms = clock.now_ms() + call_timeout_ms
  try_call(store.subject, call_timeout_ms, fn(reply) {
    PruneBatch(reply:, now_ms:, retention:, limit:, deadline_ms:)
  })
}

pub fn call_pending_count(store: Store) -> Result(Int, sqlight.Error) {
  let deadline_ms = clock.now_ms() + call_timeout_ms
  try_call(store.subject, call_timeout_ms, fn(reply) {
    PendingCount(reply:, deadline_ms:)
  })
}

pub fn call_ping(store: Store) -> Result(Nil, sqlight.Error) {
  let deadline_ms = clock.now_ms() + call_timeout_ms
  try_call(store.subject, call_timeout_ms, fn(reply) {
    Ping(reply:, deadline_ms:)
  })
}

fn handle(
  state: ActorState,
  message: Message,
) -> actor.Next(ActorState, Message) {
  let conn = case message {
    Accept(..) -> serve_accept_batch(state, message)
    _ -> handle_message(state.conn, message)
  }
  actor.continue(ActorState(..state, conn:))
}

/// 先頭の単発 accept に続く mailbox 内の連続 accept を最大 32 件まで
/// 非ブロッキングに取り込み、1 回の accept_many にまとめる。途中で別種の
/// メッセージに当たったら batch を commit した後にそのメッセージを処理して
/// 戻る(残りは actor loop が順に処理するので到着順を保つ)。
fn serve_accept_batch(state: ActorState, first: Message) -> sqlight.Connection {
  let #(batch, next) = drain_accept_messages(state.drain_selector, [first], 1)
  let conn = commit_accept_batch(state.conn, batch)
  case next {
    None -> conn
    Some(message) -> handle_message(conn, message)
  }
}

fn drain_accept_messages(
  selector: Selector(Message),
  batch: List(Message),
  count: Int,
) -> #(List(Message), Option(Message)) {
  case count >= max_coalesced_accepts {
    True -> #(list.reverse(batch), None)
    False ->
      case process.selector_receive(selector, 0) {
        Error(_) -> #(list.reverse(batch), None)
        Ok(message) ->
          case message {
            Accept(..) ->
              drain_accept_messages(selector, [message, ..batch], count + 1)
            _ -> #(list.reverse(batch), Some(message))
          }
      }
  }
}

type AcceptEntry {
  AcceptEntry(
    reply: Subject(Result(List(Delivery), sqlight.Error)),
    item: AcceptItem,
    deadline_ms: Int,
  )
}

fn commit_accept_batch(
  conn: sqlight.Connection,
  messages: List(Message),
) -> sqlight.Connection {
  let entries =
    list.map(messages, fn(message) {
      case message {
        Accept(
          reply:,
          event:,
          destinations:,
          payloads:,
          now_ms:,
          delivery_ids:,
          deadline_ms:,
        ) ->
          AcceptEntry(
            reply:,
            item: AcceptItem(
              event:,
              destinations:,
              payloads:,
              now_ms:,
              delivery_ids:,
            ),
            deadline_ms:,
          )
        _ -> panic as "non-accept message in accept batch"
      }
    })
  let now = clock.now_ms()
  // 期限切れ項目はトランザクション前に除外し、BusyTimeout を個別に返す。
  let #(expired, active) =
    list.fold(entries, #([], []), fn(acc, entry) {
      case entry.deadline_ms <= now {
        True -> #([entry, ..acc.0], acc.1)
        False -> #(acc.0, [entry, ..acc.1])
      }
    })
  let expired = list.reverse(expired)
  let active = list.reverse(active)
  list.each(expired, fn(entry) {
    process.send(entry.reply, Error(timeout_error()))
  })
  case active {
    [] -> conn
    _ -> {
      let items = list.map(active, fn(entry) { entry.item })
      let replies = list.map(active, fn(entry) { entry.reply })
      case accept_many(conn, items) {
        Ok(results) -> {
          reply_accept_results(replies, results)
          conn
        }
        Error(error) -> {
          list.each(replies, fn(reply) { process.send(reply, Error(error)) })
          conn
        }
      }
    }
  }
}

fn reply_accept_results(
  replies: List(Subject(Result(List(Delivery), sqlight.Error))),
  results: List(Result(List(Delivery), sqlight.Error)),
) -> Nil {
  case replies, results {
    [], _ -> Nil
    [reply, ..rest_replies], [result, ..rest_results] -> {
      process.send(reply, result)
      reply_accept_results(rest_replies, rest_results)
    }
    _, [] -> Nil
  }
}

fn timeout_error() -> sqlight.Error {
  sqlight.SqlightError(sqlight.BusyTimeout, "storage call timeout", -1)
}

fn is_expired(deadline_ms: Int) -> Bool {
  clock.now_ms() >= deadline_ms
}

fn serve_result(
  deadline_ms: Int,
  reply: Subject(Result(value, sqlight.Error)),
  run: fn() -> Result(value, sqlight.Error),
) -> Nil {
  case is_expired(deadline_ms) {
    True -> process.send(reply, Error(timeout_error()))
    False -> process.send(reply, run())
  }
}

fn serve_event_result(
  deadline_ms: Int,
  reply: Subject(Result(value, EventReadError)),
  run: fn() -> Result(value, EventReadError),
) -> Nil {
  case is_expired(deadline_ms) {
    True -> process.send(reply, Error(EventUnavailable(timeout_error())))
    False -> process.send(reply, run())
  }
}

fn handle_message(
  conn: sqlight.Connection,
  message: Message,
) -> sqlight.Connection {
  case message {
    Accept(
      reply:,
      event:,
      destinations:,
      payloads:,
      now_ms:,
      delivery_ids:,
      deadline_ms:,
    ) ->
      serve_result(deadline_ms, reply, fn() {
        accept_with_payloads(
          conn,
          event,
          destinations,
          payloads,
          now_ms,
          delivery_ids,
        )
      })
    AcceptMany(reply:, items:, deadline_ms:) ->
      serve_result(deadline_ms, reply, fn() { accept_many(conn, items) })
    GetEvent(reply:, id:, deadline_ms:) ->
      serve_event_result(deadline_ms, reply, fn() { get_event(conn, id) })
    GetEventBody(reply:, id:, deadline_ms:) ->
      serve_event_result(deadline_ms, reply, fn() { get_event_body(conn, id) })
    ClaimDue(
      reply:,
      now_ms:,
      limit:,
      deadlines:,
      fallback_deadline_ms:,
      deadline_ms:,
    ) ->
      serve_result(deadline_ms, reply, fn() {
        case fallback_deadline_ms {
          Some(fallback) ->
            claim_due_with_deadlines(conn, now_ms, limit, deadlines, fallback)
          None -> claim_due(conn, now_ms, limit)
        }
      })
    MarkSuccess(reply:, id:, attempts:, now_ms:, token:, deadline_ms:) ->
      serve_result(deadline_ms, reply, fn() {
        mark_success(conn, id, attempts, now_ms, token)
      })
    MarkRetry(
      reply:,
      id:,
      attempts:,
      next_attempt_at:,
      error:,
      now_ms:,
      token:,
      deadline_ms:,
    ) ->
      serve_result(deadline_ms, reply, fn() {
        mark_retry(conn, id, attempts, next_attempt_at, error, now_ms, token)
      })
    MarkDead(reply:, id:, attempts:, error:, now_ms:, token:, deadline_ms:) ->
      serve_result(deadline_ms, reply, fn() {
        mark_dead(conn, id, attempts, error, now_ms, token)
      })
    ReapStale(reply:, cutoff_ms:, now_ms:, deadline_ms:) ->
      serve_result(deadline_ms, reply, fn() {
        reap_stale_delivering(conn, cutoff_ms, now_ms)
      })
    ReapStaleWithThresholds(
      reply:,
      thresholds:,
      fallback_ms:,
      now_ms:,
      deadline_ms:,
    ) ->
      serve_result(deadline_ms, reply, fn() {
        reap_stale_delivering_with_thresholds(
          conn,
          thresholds,
          fallback_ms,
          now_ms,
        )
      })
    ListDead(reply:, deadline_ms:) ->
      serve_result(deadline_ms, reply, fn() { list_dead(conn) })
    RetryDead(reply:, id:, now_ms:, deadline_ms:) ->
      serve_result(deadline_ms, reply, fn() { retry_dead(conn, id, now_ms) })
    DeleteDead(reply:, id:, deadline_ms:) ->
      serve_result(deadline_ms, reply, fn() { delete_dead(conn, id) })
    Prune(reply:, now_ms:, retention:, deadline_ms:) ->
      serve_result(deadline_ms, reply, fn() { prune(conn, now_ms, retention) })
    PruneDryRun(reply:, now_ms:, retention:, deadline_ms:) ->
      serve_result(deadline_ms, reply, fn() {
        prune_dry_run(conn, now_ms, retention)
      })
    PruneBatch(reply:, now_ms:, retention:, limit:, deadline_ms:) ->
      serve_result(deadline_ms, reply, fn() {
        prune_batch(conn, now_ms, retention, limit)
      })
    PendingCount(reply:, deadline_ms:) ->
      serve_result(deadline_ms, reply, fn() { count_pending(conn) })
    Ping(reply:, deadline_ms:) ->
      serve_result(deadline_ms, reply, fn() { ping(conn) })
    ReadStatus(reply:, deadline_ms:) ->
      serve_result(deadline_ms, reply, fn() { status_snapshot(conn) })
    ListEvents(reply:, source:, event_type:, limit:, deadline_ms:) ->
      serve_result(deadline_ms, reply, fn() {
        list_events(conn, source, event_type, limit)
      })
    ListEventDeliveries(reply:, event_id:, deadline_ms:) ->
      serve_result(deadline_ms, reply, fn() {
        list_event_deliveries(conn, event_id)
      })
    ListDeliveries(reply:, status:, destination:, limit:, deadline_ms:) ->
      serve_result(deadline_ms, reply, fn() {
        list_deliveries(conn, status, destination, limit)
      })
    GetDelivery(reply:, id:, deadline_ms:) ->
      serve_result(deadline_ms, reply, fn() { get_delivery(conn, id) })
  }
  conn
}

fn metadata_json(metadata: Dict(String, String)) -> String {
  json.object(
    dict.to_list(metadata)
    |> list.map(fn(pair) { #(pair.0, json.string(pair.1)) }),
  )
  |> json.to_string
}

type RawEventRow {
  RawEventRow(
    id: String,
    source: String,
    event_type: String,
    timestamp: String,
    payload: String,
    metadata: String,
  )
}

fn raw_event_row_decoder() -> decode.Decoder(RawEventRow) {
  use id <- decode.field(0, decode.string)
  use source <- decode.field(1, decode.string)
  use event_type <- decode.field(2, decode.string)
  use timestamp <- decode.field(3, decode.string)
  use payload <- decode.field(4, decode.string)
  use metadata <- decode.field(5, decode.string)
  decode.success(RawEventRow(
    id:,
    source:,
    event_type:,
    timestamp:,
    payload:,
    metadata:,
  ))
}

/// 生の Event 列を Event に復号する。payload/metadata の破損を JSON parser の
/// Result から判定し、内容を漏らさない短い detail を返す。
fn parse_event_columns(
  id: String,
  source: String,
  event_type: String,
  timestamp: String,
  payload: String,
  metadata_raw: String,
) -> Result(Event, String) {
  case event.parse_json(payload) {
    Error(_) -> Error("event payload is not valid JSON")
    Ok(data) ->
      case json.parse(metadata_raw, decode.dict(decode.string, decode.string)) {
        Error(_) -> Error("event metadata is not a JSON object of strings")
        Ok(metadata) ->
          Ok(Event(id:, source:, event_type:, timestamp:, data:, metadata:))
      }
  }
}

fn event_row_decoder() -> decode.Decoder(Event) {
  use id <- decode.field(0, decode.string)
  use source <- decode.field(1, decode.string)
  use event_type <- decode.field(2, decode.string)
  use timestamp <- decode.field(3, decode.string)
  use payload <- decode.field(4, decode.string)
  use metadata_raw <- decode.field(5, decode.string)
  case
    parse_event_columns(
      id,
      source,
      event_type,
      timestamp,
      payload,
      metadata_raw,
    )
  {
    Ok(event) -> decode.success(event)
    Error(_) ->
      decode.failure(
        Event(
          id:,
          source:,
          event_type:,
          timestamp:,
          data: event.Null,
          metadata: dict.new(),
        ),
        expected: "valid event payload and metadata JSON",
      )
  }
}

fn delivery_decoder() -> decode.Decoder(Delivery) {
  use id <- decode.field(0, decode.string)
  use event_id <- decode.field(1, decode.string)
  use destination <- decode.field(2, decode.string)
  use status <- decode.field(3, delivery_status_decoder())
  use attempts <- decode.field(4, decode.int)
  use next_attempt_at <- decode.field(5, decode.int)
  use last_attempt_at <- decode.field(6, decode.optional(decode.int))
  use last_error <- decode.field(7, decode.optional(decode.string))
  use created_at <- decode.field(8, decode.int)
  use updated_at <- decode.field(9, decode.int)
  decode.success(Delivery(
    id:,
    event_id:,
    destination:,
    status:,
    attempts:,
    next_attempt_at:,
    last_attempt_at:,
    last_error:,
    created_at:,
    updated_at:,
    payload: None,
  ))
}

/// claim_due 用。dispatcher は payload 列も読む。
fn delivery_with_payload_decoder() -> decode.Decoder(Delivery) {
  use id <- decode.field(0, decode.string)
  use event_id <- decode.field(1, decode.string)
  use destination <- decode.field(2, decode.string)
  use status <- decode.field(3, delivery_status_decoder())
  use attempts <- decode.field(4, decode.int)
  use next_attempt_at <- decode.field(5, decode.int)
  use last_attempt_at <- decode.field(6, decode.optional(decode.int))
  use last_error <- decode.field(7, decode.optional(decode.string))
  use created_at <- decode.field(8, decode.int)
  use updated_at <- decode.field(9, decode.int)
  use payload <- decode.field(10, decode.optional(decode.string))
  decode.success(Delivery(
    id:,
    event_id:,
    destination:,
    status:,
    attempts:,
    next_attempt_at:,
    last_attempt_at:,
    last_error:,
    created_at:,
    updated_at:,
    payload:,
  ))
}

/// --- #31: read-only ops CLI 用クエリ（追加分のみ。参照で状態を変えない） ---
pub fn statuses() -> List(DeliveryStatus) {
  [Pending, Delivering, RetryScheduled, Succeeded, DeadLetter]
}

/// DeliveryStatus の DB 表記。読み出しフィルタと表示に使う。
pub fn status_name(status: DeliveryStatus) -> String {
  case status {
    Pending -> "pending"
    Delivering -> "delivering"
    RetryScheduled -> "retry_scheduled"
    Succeeded -> "succeeded"
    DeadLetter -> "dead_letter"
  }
}

/// DB 表記から DeliveryStatus へ戻す。未知の値は Error(破損行として報告)。
pub fn parse_status_name(raw: String) -> Result(DeliveryStatus, Nil) {
  list.find(statuses(), fn(status) { status_name(status) == raw })
}

fn delivery_status_decoder() -> decode.Decoder(DeliveryStatus) {
  use raw <- decode.then(decode.string)
  case parse_status_name(raw) {
    Ok(status) -> decode.success(status)
    Error(_) -> decode.failure(Pending, expected: "valid delivery status")
  }
}

pub type StatusSnapshot {
  StatusSnapshot(
    counts: List(#(DeliveryStatus, Int)),
    oldest_open_since_ms: Option(Int),
  )
}

/// `vectum status` 用の 1 回のスナップショット。
/// pending / retry_scheduled の中で updated_at が最も古い行の時刻も返す。
pub fn status_snapshot(
  conn: sqlight.Connection,
) -> Result(StatusSnapshot, sqlight.Error) {
  use counts <- result.try(counts_by_status(conn))
  use oldest <- result.try(oldest_open(conn))
  Ok(StatusSnapshot(counts:, oldest_open_since_ms: oldest))
}

pub fn counts_by_status(
  conn: sqlight.Connection,
) -> Result(List(#(DeliveryStatus, Int)), sqlight.Error) {
  sqlight.query(
    "select status, count(*) from deliveries group by status",
    on: conn,
    with: [],
    expecting: {
      use status <- decode.field(0, delivery_status_decoder())
      use count <- decode.field(1, decode.int)
      decode.success(#(status, count))
    },
  )
}

/// 存在しなければ None。min(updated_at) は idx_deliveries_due(status, ...) の
/// status プリフィックスで済むため安価。
pub fn oldest_open(
  conn: sqlight.Connection,
) -> Result(Option(Int), sqlight.Error) {
  use rows <- result.try(
    sqlight.query(
      "select min(updated_at) from deliveries
       where status in ('pending', 'retry_scheduled')",
      on: conn,
      with: [],
      expecting: {
        use ms <- decode.field(0, decode.optional(decode.int))
        decode.success(ms)
      },
    ),
  )
  case rows {
    [oldest] -> Ok(oldest)
    _ -> Ok(None)
  }
}

/// received_at の新しい順。指定されたフィルタだけを述語に含む SQL を組み立て、
/// 値はすべてプレースホルダにバインドする(索引を使える形にする)。
pub fn list_events(
  conn: sqlight.Connection,
  source: Option(String),
  event_type: Option(String),
  limit: Int,
) -> Result(List(Event), sqlight.Error) {
  let predicates = case source {
    Some(_) -> ["source = ?"]
    None -> []
  }
  let predicates = case event_type {
    Some(_) -> list.append(predicates, ["event_type = ?"])
    None -> predicates
  }
  let args = case source {
    Some(value) -> [sqlight.text(value)]
    None -> []
  }
  let args = case event_type {
    Some(value) -> list.append(args, [sqlight.text(value)])
    None -> args
  }
  let sql = "select id, source, event_type, timestamp, payload, metadata
     from events" <> where_clause(predicates) <> "
     order by received_at desc
     limit ?"
  sqlight.query(
    sql,
    on: conn,
    with: list.append(args, [sqlight.int(limit)]),
    expecting: event_row_decoder(),
  )
}

/// 1 Event に紐づく全 Delivery(updated_at の新しい順)。
/// (event_id, destination) の unique index で絞るため LIMIT 不要。
pub fn list_event_deliveries(
  conn: sqlight.Connection,
  event_id: String,
) -> Result(List(Delivery), sqlight.Error) {
  sqlight.query(
    "select id, event_id, destination, status, attempts, next_attempt_at,
            last_attempt_at, last_error, created_at, updated_at
     from deliveries
     where event_id = ?
     order by updated_at desc",
    on: conn,
    with: [sqlight.text(event_id)],
    expecting: delivery_decoder(),
  )
}

pub fn list_deliveries(
  conn: sqlight.Connection,
  status: Option(DeliveryStatus),
  destination: Option(String),
  limit: Int,
) -> Result(List(Delivery), sqlight.Error) {
  let predicates = case status {
    Some(_) -> ["status = ?"]
    None -> []
  }
  let predicates = case destination {
    Some(_) -> list.append(predicates, ["destination = ?"])
    None -> predicates
  }
  let args = case status {
    Some(value) -> [sqlight.text(status_name(value))]
    None -> []
  }
  let args = case destination {
    Some(value) -> list.append(args, [sqlight.text(value)])
    None -> args
  }
  let sql =
    "select id, event_id, destination, status, attempts, next_attempt_at,
            last_attempt_at, last_error, created_at, updated_at
     from deliveries" <> where_clause(predicates) <> "
     order by updated_at desc
     limit ?"
  sqlight.query(
    sql,
    on: conn,
    with: list.append(args, [sqlight.int(limit)]),
    expecting: delivery_decoder(),
  )
}

fn where_clause(predicates: List(String)) -> String {
  case predicates {
    [] -> ""
    _ -> " where " <> string.join(predicates, " and ")
  }
}

/// 存在しない ID は Notfound の Error(get_event と同じ流儀)。
pub fn get_delivery(
  conn: sqlight.Connection,
  id: String,
) -> Result(Delivery, sqlight.Error) {
  use rows <- result.try(sqlight.query(
    "select id, event_id, destination, status, attempts, next_attempt_at,
              last_attempt_at, last_error, created_at, updated_at
       from deliveries
       where id = ?",
    on: conn,
    with: [sqlight.text(id)],
    expecting: delivery_decoder(),
  ))
  case rows {
    [delivery] -> Ok(delivery)
    _ -> Error(sqlight.SqlightError(sqlight.Notfound, "delivery not found", -1))
  }
}

pub fn call_status_snapshot(
  store: Store,
) -> Result(StatusSnapshot, sqlight.Error) {
  let deadline_ms = clock.now_ms() + call_timeout_ms
  try_call(store.subject, call_timeout_ms, fn(reply) {
    ReadStatus(reply:, deadline_ms:)
  })
}

pub fn call_list_events(
  store: Store,
  source: Option(String),
  event_type: Option(String),
  limit: Int,
) -> Result(List(Event), sqlight.Error) {
  let deadline_ms = clock.now_ms() + call_timeout_ms
  try_call(store.subject, call_timeout_ms, fn(reply) {
    ListEvents(reply:, source:, event_type:, limit:, deadline_ms:)
  })
}

pub fn call_list_event_deliveries(
  store: Store,
  event_id: String,
) -> Result(List(Delivery), sqlight.Error) {
  let deadline_ms = clock.now_ms() + call_timeout_ms
  try_call(store.subject, call_timeout_ms, fn(reply) {
    ListEventDeliveries(reply:, event_id:, deadline_ms:)
  })
}

pub fn call_list_deliveries(
  store: Store,
  status: Option(DeliveryStatus),
  destination: Option(String),
  limit: Int,
) -> Result(List(Delivery), sqlight.Error) {
  let deadline_ms = clock.now_ms() + call_timeout_ms
  try_call(store.subject, call_timeout_ms, fn(reply) {
    ListDeliveries(reply:, status:, destination:, limit:, deadline_ms:)
  })
}

pub fn call_get_delivery(
  store: Store,
  id: String,
) -> Result(Delivery, sqlight.Error) {
  let deadline_ms = clock.now_ms() + call_timeout_ms
  try_call(store.subject, call_timeout_ms, fn(reply) {
    GetDelivery(reply:, id:, deadline_ms:)
  })
}
