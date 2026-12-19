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
  metadata TEXT NOT NULL,
  envelope TEXT -- #108: Envelope JSON snapshot(NULL は legacy 行、従来経路で再構成)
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
  claim_deadline_ms INTEGER, -- claim 時点の配送期限(NULL は legacy 行、reaper は旧閾値へフォールバック)
  UNIQUE(event_id, destination)
);
```

`UNIQUE(event_id, destination)` により同一 Event × Destination の重複配送レコードを防ぐ。索引は migrate で `CREATE INDEX IF NOT EXISTS` により冪等に作成され、旧 DB にも起動時に追加される。

- claim / reaper / prune 用: `idx_deliveries_due(status, next_attempt_at)`、`idx_events_received_at(received_at)`、`idx_deliveries_status_updated_at(status, updated_at)`
- 運用 CLI の一覧クエリ用 (#101): `idx_events_source_received_at(source, received_at)`、`idx_events_type_received_at(event_type, received_at)`、`idx_deliveries_destination_updated_at(destination, updated_at)`、`idx_deliveries_updated_at(updated_at)`

`list_events` / `list_deliveries` は指定されたフィルタ条件だけを述語に含む動的 SQL を組み立て、値はすべてプレースホルダにバインドする(値を埋め込まない)。フィルタ付きクエリは対応する索引の `SEARCH ... USING INDEX` を使い、無フィルタでも `received_at` / `updated_at` 索引で並び順を賄う。`DESC` 順・`LIMIT`・デコード/エラー挙動は従来どおり。

`deliveries.payload` は Event Transformation(#35) の受理時 / replay 時に生成した送信 body の snapshot。元 Event は `events` に変換前のまま 1 行だけ保存し、配送先ごとに異なる変換結果を `deliveries.payload` に持たせる。NULL は transform なし(または移行前の既存行)を意味し、dispatcher は新規 row では `events.envelope` の保存済み Envelope を読み、legacy row では元 Event から Envelope を組み立てる。既存 DB には起動時の migrate が共通の `storage.ensure_column`(`ensure_text_column` ラッパー)で `deliveries.payload` を後方互換で追加する(下記)。既存行の payload は NULL のままなので、従来どおり元 Event の Envelope が配送される。

`events.envelope` は Event ごとの Envelope JSON snapshot(#108)。nullable 列で、起動時の `migrate` が共通の `storage.ensure_column`(テキスト列用の薄いラッパー `ensure_text_column` を含む)を使って追加する(#111)。`deliveries.payload` / `events.envelope` / `deliveries.claim_deadline_ms` の追加はすべてこの共通ヘルパーが `pragma table_info` で列の有無を確認し、無ければ `ALTER TABLE` を実行する。別プロセスが同時に migrate して ALTER がエラーになった場合は `pragma table_info` を再確認し、対象列が存在すれば冪等成功、存在しなければ元の ALTER エラーを返す(再確認クエリ自体の失敗も元の ALTER エラーを返す)。判定は純関数 `ensure_column_after_alter_error` に分離し、エラーメッセージ文字列・ロケールに依存しない。table / column / alter SQL は内部の固定識別子のみを渡し、外部入力から SQL を組み立てない。既存行の `claim_deadline_ms` と `payload` / `envelope` は NULL のままバックフィルしない。新規受理(HTTP / NATS / MQTT / replay)は Event ごとに 1 回だけ Envelope JSON を保存し、`storage.get_event_body` は non-null の `envelope` をそのまま返す(payload/metadata を parse しない)。legacy row(`envelope IS NULL`)は従来どおり `get_event` + Envelope 再構成へフォールバックし、payload/metadata 破損は `EventCorrupt`、欠損は `EventNotFound`、障害は `EventUnavailable` になる。新規 row は保存済み snapshot が正で、payload/metadata が後から破損しても配送を継続する。Envelope 列は Event ごとに 1 つだけ保持し、retention prune で Event を削除すると解放される。ディスク使用量は増える(1KB Event のベンチマークで約 2.1x)。読み取り専用 CLI の SELECT は `envelope` 列を参照しないため、列追加前の DB でも動作する。

## トランザクション

Event 受理と Delivery 作成は同一トランザクション。永続化完了後にのみ `202` を返す。SQLite 接続は Storage actor が直列化する。

Storage には複数件をまとめて受理する `accept_many` / `call_accept_many` / `AcceptItem` / `AcceptMany` がある(#109)。空リストはトランザクションなしで `Ok([])`。destinations / payloads / delivery_ids の不整合は事前検証してその項目だけ item-level `Error(Misuse)` にし、正常項目は 1 つの `BEGIN IMMEDIATE..COMMIT` で Event / Delivery を挿入する(Envelope snapshot は Event ごとに 1 回だけ計算)。batch 実行が SQLite 制約エラー(unique / not null / foreign key など)になった場合は全体を rollback したうえで元の順序で 1 件ずつ再実行し、正常項目のみ commit する。制約以外のエラー(Busy / Io / Full / Interrupt / Misuse 等)は rollback して外側 `Error` を返し、その batch の commit は 0 件、接続は再利用可能な状態に戻る。

Storage actor は単発 `Accept` を受けたとき、追加タイマーなしで mailbox 内の連続 `Accept` を最大 32 件まで非ブロッキングに取り込み、1 回の `accept_many` で処理して各 caller に位置対応で reply する(#109)。非 `Accept` メッセージに当たった場合は batch commit 後にそのメッセージを処理するため到着順を保つ。単発 accept は 1 件 batch として従来どおり 1 transaction で、追加レイテンシはない。制約エラーは caller ごとの item-level 結果、非制約エラーは外側 Error として待機中 caller 全員に返る。

**Storage RPC の期限と遅延応答破棄**: Storage の各メッセージは `deadline_ms` を持ち、呼び出し側は `clock.now_ms() + call_timeout_ms`(10 秒)を設定する。`rpc.call` は使い捨てリレープロセスを介して応答を 1 回だけ転送し、タイムアウト時はリレーを kill して DOWN を確認してから専用 subject の遅延応答を破棄するため、呼び出し側のメールボックスに返信が残らない。callee の死亡は `CalleeExited`、owner 不在は `NoOwner`、未応答は `TimedOut`(`storage call timeout` / `EventUnavailable`)に写像する。Storage actor はキューから取り出した時点で期限切れの要求を実行せず、通常 RPC は `sqlight.BusyTimeout`(`storage call timeout`)、Event 読み出しは `EventUnavailable` を返し、DB を変更しない。coalesced `Accept` はバッチ内の期限切れ項目を分離して個別にタイムアウト返信し、有効項目だけを 1 トランザクションで commit する(全件期限切れならトランザクションを開かない)。ClaimDue / Mark* / ReapStale* / Prune* / 一覧・dead 系 RPC も同じ期限検査を通る。`metrics.snapshot` と `destination_manager.session_pids` / shutdown hook の RPC も同じリレーを使い、遅延応答を残さない。

**claim 期限と reaper**: `deliveries.claim_deadline_ms` は claim 時の配送期限。dispatcher は tick 冒頭の live config から宛先ごとの期限 `now_ms + max(実効 timeout, 0) + 2 * call_timeout_ms (10,000) + 1,000`(body 取得 + 送信 + mark の storage RPC 2 回分と余裕)を計算し、`claim_due_with_deadlines` が `CASE destination ... ELSE fallback END` で設定する。config に無い宛先向けの fallback は現行 config の最大実効 timeout を使った同じ予算の期限。reaper は `claim_deadline_ms IS NOT NULL` の行を `claim_deadline_ms <= now_ms` でだけ pending に戻し、legacy NULL 行だけ従来の宛先別閾値 `now - updated_at >= max(2 * 実効タイムアウト, 10_000)` / `stale_after_ms` fallback を使う。これにより健全な遅い worker や hot reload の timeout 短縮で live claim が早く reap されない。recover / mark_success / mark_retry / mark_dead / retry_dead / reaper は `claim_deadline_ms` を NULL に戻し、claim 時に再設定する。reap による pending 戻しは at-least-once の再送を起こし得る(重複は異常ではなく Consumer の Envelope ID 冪等処理で扱う)。

SQLite は WAL モードかつ `synchronous = full` で運用する。各コミットはディスクへの fsync 完了後にのみ応答へ進むため、`202` を返した時点で受理は電源断に対しても耐久(コミット後の停電・プロセス死亡でも失われない)。`succeeded` / `retry_scheduled` / `dead_letter` への遷移(配送結果の確定)も同じコミット経路で fsync される。

Storage actor の初期化タイムアウトは 10 秒(大きな旧 DB の migrate / 索引作成向け)、呼び出しタイムアウトも 10 秒(`busy_timeout=5000ms` + 余裕)とする。書き込み・読み取り専用の両接続で `pragma busy_timeout = 5000` を設定する(#101)。

Read-only 運用 CLI (`status` / `events show|list` / `deliveries show|list`) は読み取り専用接続 (`storage.start_readonly` / `connect_readonly`) で開き、migrate せず SELECT のみ行う。checkpoint 済みで非空の `-wal` / `-shm` / `-journal` が無い DB は `mode=ro&immutable=1` を使い sidecar を作成せず DB / ディレクトリを変更しない。非空の `-wal` がある(未 checkpoint の commit 済み内容がある)か非空の `-shm` / `-journal` がある場合は `mode=ro` で開き最新内容を読み、必要に応じ `-shm` を利用・作成する(読み取り専用ディレクトリで `mode=ro` が失敗した場合は非空 `-wal` / `-journal` が無ければ `immutable=1` にフォールバック)。`prune --dry-run` も同じ読み取り専用ストア (`storage.start_readonly`) を使い、migrate・WAL 設定・新規 DB 作成を行わない(DB が無ければ読み取り専用オープン失敗でエラー終了し、DB / WAL / SHM / journal を作成しない)。接続時にも `pragma busy_timeout = 5000` を設定し、一覧クエリは上記の索引付き動的 SQL を使う(#101)。これらの SELECT は `deliveries.payload` 列と `events.envelope` 列、`claim_deadline_ms` 列を参照しない(prune dry-run は削除対象判定に既存列のみを使う)ため、旧スキーマの DB でも列を追加せず参照できる。表示される Event は元 Event(変換前)、Delivery の列構成も従来どおり。live prune は migrate 済みの書き込み可能なストアを使う。

Basic Replay(#32) も Event 受理と同じトランザクション境界を使う。`vectum events replay` は新しい Event(および `events.envelope` snapshot)と現行ルートで選択された pending Delivery を 1 トランザクションで挿入し、元 Event / Delivery には触れない。Event metadata は `replayed_from` を含む JSON として保存される。#35 の transform も現行ルートで再評価し、新しい Delivery の `payload` に変換後 Envelope JSON を保存する。変換失敗・destination 衝突時は書き込み前にエラー終了する。write コマンドなので migrate 済みの書き込み可能な接続を使う(`mode=ro` 接続では実行できない)。

Event の読み出し (`storage.get_event` / `call_get_event` / `events show` / replay の元 Event 読み出し)は `storage.EventReadError` (`EventNotFound` / `EventCorrupt(detail)` / `EventUnavailable(error)`) の型付き境界を通る。保存 payload/metadata の JSON 破損は `EventCorrupt` で、detail は固定の非漏洩メッセージ(`event payload is not valid JSON` / `event metadata is not a JSON object of strings`)になる。SQLite/actor 呼び出し障害は `EventUnavailable` で、欠損・破損・障害を区別して扱う。`events replay` は破損・欠損・障害をそれぞれ検出して書き込み前にエラー終了し、dispatcher の payload なし配送は corrupt/unavailable を成功扱いせず通常の retry/dead-letter ポリシーに従う(#98)。payload あり配送と新規 row の payload なし配送は保存済み snapshot を正とする(#108)。

起動時は `delivering` を `pending` に戻し(`claim_deadline_ms` も NULL にする)、クラッシュ直後の未完了配送を再開する。この全件復旧はプロセス起動時に一度だけ行う。actor 再起動時には復旧せず、実行中の滞留は reaper が拾う(即時二重送信を避けるため)。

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

手動の `vectum prune` も自動 prune と同じ 500 行の有界バッチ
(`storage.prune_batch_size` / `storage.call_prune_batch`)を `more == false` まで
ループし、各バッチで「Delivery → 孤児になった Event」の順に独立した
トランザクションで削除する(#106)。外部キー制約を壊さない順序で、成功時の
CLI 出力は従来どおり。途中で storage エラーが発生した場合は先行バッチの削除が
コミット済みのまま残り、exit 1 とともに
`failed to prune (partially deleted X deliveries and Y events): ...` を表示する
(X は成功・dead_letter Delivery の合計、Y は Event。冪等なので再実行で残りを削除できる)。
`--dry-run` は読み取り専用ストア(`storage.start_readonly`、上記の checkpointed は `immutable=1` / 活動 WAL 等は `mode=ro`)で `BEGIN DEFERRED` の読み取りトランザクションにより
`SELECT COUNT(*)` のみを実行し(成功時は commit、エラー時のみ rollback)、migrate・WAL 設定・新規 DB 作成・DELETE・write lock のいずれも
行わない(#101)。checkpoint 済み DB では sidecar を作らず、DB が無ければファイルを作らずエラー終了する。protected status と
`events_days=0` の意味を含め live prune と同じ件数を返すが、読み取りスナップショット
時点の状態に基づくため並行書き込み中は live 実行時とずれ得る。
自動 prune は dispatcher が起動後の最初の tick で 1 回実行し、以降 1 時間に
最大 1 回、別プロセスから各区分最大 500 行の有界バッチに分割して同じ順序で
削除する(1 バッチ = 1 トランザクション)。これにより storage actor を長時間
占有せず、受付・claim がバッチ間に割り込める。自動 prune ワーカーは登録名で
単一実行に制限され、dispatcher が再起動しても実行中のワーカーと重複せず継続する。
各成功バッチの削除件数はコミット直後にメトリクスへ計上するため、後続バッチの
SQL エラー・shutdown 中断・panic が起きてもコミット済み分はちょうど 1 回だけ保持され、
失敗カウンタは 1 失敗 run につき 1 回だけ加算される。

自動 prune ワーカーは shutdown の drain 対象(`active_tasks`)に含まれ、shutdown
中は各バッチの境界で中断する。中断時は `retention_prune_interrupted` ログに部分
件数を出し、コミット済みバッチ分のメトリクスのみ計上する(実行中の 1 バッチは
トランザクションとして完了/ロールバックされる)。バッチが一時失敗した場合は
`retention_prune_failed` を出し、コミット済みの先行バッチ分をメトリクスに計上
したうえで、次の 1 時間周期を待たず 60 秒後に再試行する。

自動実行はログ `retention_pruned` / `retention_prune_failed` /
`retention_prune_interrupted` とメトリクス
`retention_deleted_deliveries_total` / `retention_deleted_events_total` で
観測できる。手動実行は `vectum prune [--dry-run] [--json] [--progress]`(HMAC secret 不要、
`[storage] path` と `[retention]` だけ読む)。詳細は [cli.md](./cli.md) /
[operations.md](./operations.md)。
