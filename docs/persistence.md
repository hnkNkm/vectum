# 永続化

v0.1 の正本は SQLite。外部 DB は必須にしない。既定パスは `./router.db`。

## 保存対象

- 受信 Event
- Delivery 状態
- Retry 情報
- Dead Letter

## スキーマ

```sql
CREATE TABLE events (
  id TEXT PRIMARY KEY,
  source TEXT NOT NULL,
  event_type TEXT NOT NULL,
  timestamp TEXT NOT NULL,
  received_at INTEGER NOT NULL,
  payload TEXT NOT NULL,
  metadata TEXT NOT NULL
);

CREATE TABLE deliveries (
  id TEXT PRIMARY KEY,
  event_id TEXT NOT NULL REFERENCES events(id),
  destination TEXT NOT NULL,
  status TEXT NOT NULL,
  attempts INTEGER NOT NULL,
  next_attempt_at INTEGER NOT NULL,
  last_attempt_at INTEGER,
  last_error TEXT,
  created_at INTEGER NOT NULL,
  updated_at INTEGER NOT NULL,
  payload TEXT, -- #35: transform 済み outbound Envelope JSON(NULL は Event から生成)
  UNIQUE(event_id, destination)
);
```

`UNIQUE(event_id, destination)` により同一 Event × Destination の重複配送レコードを防ぐ。索引は migrate で `CREATE INDEX IF NOT EXISTS` により冪等に作成され、旧 DB にも起動時に追加される。

- claim / reaper / prune 用: `idx_deliveries_due(status, next_attempt_at)`、`idx_events_received_at(received_at)`、`idx_deliveries_status_updated_at(status, updated_at)`
- 運用 CLI の一覧クエリ用 (#101): `idx_events_source_received_at(source, received_at)`、`idx_events_type_received_at(event_type, received_at)`、`idx_deliveries_destination_updated_at(destination, updated_at)`、`idx_deliveries_updated_at(updated_at)`

`list_events` / `list_deliveries` は指定されたフィルタ条件だけを述語に含む動的 SQL を組み立て、値はすべてプレースホルダにバインドする(値を埋め込まない)。フィルタ付きクエリは対応する索引の `SEARCH ... USING INDEX` を使い、無フィルタでも `received_at` / `updated_at` 索引で並び順を賄う。`DESC` 順・`LIMIT`・デコード/エラー挙動は従来どおり。

`deliveries.payload` は Event Transformation(#35) の受理時 / replay 時に生成した送信 body の snapshot。元 Event は `events` に変換前のまま 1 行だけ保存し、配送先ごとに異なる変換結果を `deliveries.payload` に持たせる。NULL は transform なし(または移行前の既存行)を意味し、dispatcher が Event から Envelope を組み立てる。既存 DB には起動時の migrate が `ALTER TABLE deliveries ADD COLUMN payload TEXT` を 1 度だけ実行して後方互換で列を追加する。既存行の payload は NULL のままなので、従来どおり元 Event の Envelope が配送される。

## トランザクション

Event 受理と Delivery 作成は同一トランザクション。永続化完了後にのみ `202` を返す。SQLite 接続は Storage actor が直列化する。

SQLite は WAL モードかつ `synchronous = full` で運用する。各コミットはディスクへの fsync 完了後にのみ応答へ進むため、`202` を返した時点で受理は電源断に対しても耐久(コミット後の停電・プロセス死亡でも失われない)。`succeeded` / `retry_scheduled` / `dead_letter` への遷移(配送結果の確定)も同じコミット経路で fsync される。

Storage actor の初期化タイムアウトは 10 秒(大きな旧 DB の migrate / 索引作成向け)、呼び出しタイムアウトも 10 秒(`busy_timeout=5000ms` + 余裕)とする。書き込み・読み取り専用の両接続で `pragma busy_timeout = 5000` を設定する(#101)。

Read-only 運用 CLI (`status` / `events show|list` / `deliveries show|list`) は SQLite を URI の `mode=ro` で開き、migrate せず SELECT のみ行う。接続時にも `pragma busy_timeout = 5000` を設定し、一覧クエリは上記の索引付き動的 SQL を使う(#101)。これらの SELECT は `deliveries.payload` 列を参照しないため、payload 列追加前の DB でもそのまま参照できる。表示される Event は元 Event(変換前)、Delivery の列構成も従来どおり。

Basic Replay(#32) も Event 受理と同じトランザクション境界を使う。`vectum events replay` は新しい Event と現行ルートで選択された pending Delivery を 1 トランザクションで挿入し、元 Event / Delivery には触れない。Event metadata は `replayed_from` を含む JSON として保存される。#35 の transform も現行ルートで再評価し、新しい Delivery の `payload` に変換後 Envelope JSON を保存する。変換失敗・destination 衝突時は書き込み前にエラー終了する。write コマンドなので migrate 済みの書き込み可能な接続を使う(`mode=ro` 接続では実行できない)。

Event の読み出しは `storage.EventReadError` (`EventNotFound` / `EventCorrupt(detail)` / `EventUnavailable(error)`) の型付き境界を通る。保存 payload/metadata の JSON 破損は `EventCorrupt` で、detail は固定の非漏洩メッセージ(`event payload is not valid JSON` / `event metadata is not a JSON object of strings`)になる。SQLite/actor 呼び出し障害は `EventUnavailable` で、欠損・破損・障害を区別して扱う。`events replay` は破損・欠損・障害をそれぞれ検出して書き込み前にエラー終了し、dispatcher は corrupt/unavailable を成功扱いせず通常の retry/dead-letter ポリシーに従う(#98)。

起動時は `delivering` を `pending` に戻し、クラッシュ直後の未完了配送を再開する。この全件復旧はプロセス起動時に一度だけ行う。actor 再起動時には復旧せず、実行中の滞留は reaper が拾う(即時二重送信を避けるため)。

`deliveries.status` は `pending` / `delivering` / `retry_scheduled` / `succeeded` / `dead_letter` のみを有効とする。DB に未知・破損した status 値が混入している場合、読み出しは `pending` として扱わず storage の decode error として報告する(#96)。CLI の `status` / `deliveries` / `events show` など、Delivery 行を読む操作もエラー終了する。

## 保持期間

terminal 状態の行は `[retention]` 設定に従って自動 / 手動で削除できる(#30)。

- `deliveries.status = 'succeeded'` は `updated_at` が
  `succeeded_days` より古ければ削除
- `deliveries.status = 'dead_letter'` は `updated_at` が
  `dead_letter_days` より古ければ削除
- `events` は `received_at` が `events_days` より古く、参照する
  Delivery が 1 件も残っていない(孤児の)ものだけ削除

`pending` / `delivering` / `retry_scheduled` は削除しない。日数が未設定か
0 の区分は無期限保持(既定、v0.1 の挙動と同じ)。負数は設定エラー。

手動の `vectum prune` は 1 トランザクションで「Delivery → 孤児になった Event」の
順に実行する(外部キー制約を壊さない)。途中で失敗すると全体がロールバックされる。
`--dry-run` は `BEGIN DEFERRED` の読み取りトランザクションで `SELECT COUNT(*)` のみを
実行し、DELETE も rollback も write lock も取らない(#101)。protected status と
`events_days=0` の意味を含め live prune と同じ件数を返すが、読み取りスナップショット
時点の状態に基づくため並行書き込み中は live 実行時とずれ得る。
自動 prune は dispatcher が起動後の最初の tick で 1 回実行し、以降 1 時間に
最大 1 回、別プロセスから各区分最大 500 行の有界バッチに分割して同じ順序で
削除する(1 バッチ = 1 トランザクション)。これにより storage actor を長時間
占有せず、受付・claim がバッチ間に割り込める。自動 prune ワーカーは登録名で
単一実行に制限され、dispatcher が再起動しても実行中のワーカーと重複せず継続する。

自動 prune ワーカーは shutdown の drain 対象(`active_tasks`)に含まれ、shutdown
中は各バッチの境界で中断する。中断時は `retention_prune_interrupted` ログに部分
件数を出し、コミット済みバッチ分のメトリクスのみ計上する(実行中の 1 バッチは
トランザクションとして完了/ロールバックされる)。バッチが一時失敗した場合は
`retention_prune_failed` を出し、コミット済みの先行バッチ分をメトリクスに計上
したうえで、次の 1 時間周期を待たず 60 秒後に再試行する。

自動実行はログ `retention_pruned` / `retention_prune_failed` /
`retention_prune_interrupted` とメトリクス
`retention_deleted_deliveries_total` / `retention_deleted_events_total` で
観測できる。手動実行は `vectum prune [--dry-run]`(HMAC secret 不要、
`[storage] path` と `[retention]` だけ読む)。詳細は [cli.md](./cli.md) /
[operations.md](./operations.md)。
