# CLI

コマンド名は `vectum`。仕様ドラフトのプレースホルダは `router` だった。

```bash
vectum run --config router.toml
vectum validate --config router.toml
vectum status --config router.toml
vectum events list --source github --limit 20 --config router.toml
vectum events show <event-id> --config router.toml
vectum events replay <event-id> --config router.toml
vectum deliveries list --status retry_scheduled --config router.toml
vectum deliveries show <delivery-id> --config router.toml
vectum dead list --config router.toml
vectum dead retry <delivery-id> --config router.toml
vectum dead delete <delivery-id> --config router.toml
vectum prune [--dry-run] [--json] [--progress] --config router.toml
```

開発中は `gleam run --` のあとに同じサブコマンドを渡せる。

| コマンド | 説明 |
| --- | --- |
| `run` | HTTP Ingress、dispatcher、NATS / MQTT Source Adapter(設定時)を起動する |
| `validate` | 設定を検証して終了する(filter path、明示的空 port、Unicode whitespace、MQTT 65535 bytes 長、timeout 上限を含む全設定と NATS / MQTT の broker / subject / topic / credentials env も検証) |
| `status` | storage path・Delivery の status 別件数・未完了合計・最古の pending/retry を表示する(読み取り専用) |
| `events list` | Event を受信の新しい順に一覧する(読み取り専用) |
| `events show` | 指定 Event と、それに紐づく Delivery 一覧を表示する(読み取り専用) |
| `events replay` | 保存済み Event を新しい Event ID で clone し、現行ルートで再評価して pending Delivery を作成する(書き込み) |
| `deliveries list` | Delivery を更新の新しい順に一覧する(読み取り専用) |
| `deliveries show` | 指定 Delivery の詳細を表示する(読み取り専用) |
| `dead list` | dead letter を一覧する |
| `dead retry` | 指定 Delivery を `pending` に戻し、`attempts` を 0 にする |
| `dead delete` | 指定 Delivery を削除する |
| `prune` | `[retention]` の保持日数を過ぎた succeeded / dead_letter の Delivery と孤児 Event を削除する。`--dry-run` は書き込みをせず件数だけ表示する(読み取り専用ストアを使い migrate / WAL 設定 / 新規 DB 作成も行わない。checkpoint 済み DB は `immutable=1` で sidecar を作成せず、活動 WAL は `mode=ro` で最新内容を読む)。`--json` は 1 行 JSON、`--progress` はライブ実行の累計を stderr に出力する(#111) |

`--config` を省略すると `VECTUM_CONFIG`、それが無ければ `router.toml`。

## NATS Adapter と CLI (#34)

- `validate` / `run` は `type = "nats"` の source / destination スキーマ、subject / broker / queue_group、`token_env` / `password_env` の環境変数解決まで検証する。`examples/nats.toml` は秘密情報なしで validate できる
- `run` は設定済み NATS source を NatsManager 配下で起動する。SIGHUP reload で source を追加・削除・変更すると、CLI から見える挙動は `config_reloaded` / `nats_worker_*` / `nats_connected` ログで確認できる
- `status` / `events` / `deliveries` / `dead` / `prune` / `events replay` は従来どおり NATS source/destination 名をそのまま扱う。read-only コマンドは従来どおり secret 不要(`[storage] path` と必要最小限の設定のみ読む)。`events replay` は NATS source/destination を含む設定でも動作し、新しい pending Delivery を dispatcher が NATS / HTTP Destination へ配送する
- NATS 接続の管理用 CLI サブコマンドは追加していない(状態は構造化ログと `/metrics` で観測)

## MQTT Adapter と CLI (#33)

- `validate` / `run` は `type = "mqtt"` の source / destination スキーマ、topic / qos / broker / keepalive / client_id、UTF-8 65535 bytes 長、timeout 上限、`password_env` の環境変数解決まで検証する。`examples/mqtt.toml` は秘密情報なしで validate できる
- `run` は設定済み MQTT source を MqttManager 配下で起動する。SIGHUP reload で source を追加・削除・変更すると、CLI から見える挙動は `config_reloaded` / `mqtt_worker_*` / `mqtt_connected` ログで確認できる
- `status` / `events` / `deliveries` / `dead` / `prune` / `events replay` は MQTT source / destination 名をそのまま扱う。`events replay` は MQTT source / destination を含む設定でも動作し、新しい pending Delivery を dispatcher が HTTP / NATS / MQTT Destination へ配送する
- MQTT 接続の管理用 CLI サブコマンドは追加していない(状態は構造化ログと `/metrics` で観測)

## 読み取り専用コマンド (#31)

`status` / `events` / `deliveries` は **状態を変更しない**。SQLite を読み取り専用接続
(`storage.start_readonly` / `connect_readonly`)で開き、migrate (WAL 設定や CREATE TABLE) を
実行せず SELECT だけを行う (#82)。接続先の状態に応じて次のようにオープンする:

- 非空の `-wal` / `-shm` / `-journal` が無い checkpoint 済み DB は
  `mode=ro&immutable=1` で開く。SQLite は `-wal` / `-shm` /
  `-journal` を作成せず、DB ファイルとディレクトリの状態を変えない。そのため停止後の
  読み取り専用 DB (444)・ディレクトリ (555) でも参照できる。
- 非空の `-wal` がある(未 checkpoint の commit 済みデータがある)、`-shm` が非空、
  または非空の `-journal` がある場合は `mode=ro` で開く。WAL に残る
  commit 済みデータを失わずに読むためで、SQLite は `-shm` を必要に応じて利用・作成する
  ことがある。そのためサーバー稼働中など WAL が活動中の DB は、sidecar を作成・更新
  できない読み取り専用ディレクトリでは `mode=ro` オープンが失敗し得る(非空の `-wal` /
  `-journal` が無い場合に限り `immutable=1` へフォールバックする)。

DB の状態を変える `dead retry` / `dead delete` は従来どおり書き込み可能な接続と migrate を
使う。

`prune --dry-run` も同じ読み取り専用ストア(`storage.start_readonly`)を使う。
migrate・`journal_mode` 設定・新規 DB 作成を行わないため、旧スキーマ DB でも列や
journal_mode を変更せずに件数を返し、DB ファイルが存在しない場合は読み取り専用
オープンのエラーで終了して DB / WAL / SHM / journal を作成しない。checkpoint 済みの DB では
`immutable=1` により sidecar も作成せず、DB/ディレクトリのファイル状態を変えない。
活動中の WAL/journal がある場合は `mode=ro` で最新の commit 済み内容を読み、必要なら既存の
`-wal` / `-shm` を利用する(SHM の作成が必要な環境では書き込み可能なディレクトリが要る)。
live prune は従来どおり migrate 済みの書き込み可能なストアを使う。

`--config` は `dead` 系と同じく位置を問わず使え、`--flag=value` 形式も受け付ける。

### status

storage path、status 別の Delivery 件数、未完了合計
(`pending` + `delivering` + `retry_scheduled`)、および
`pending` / `retry_scheduled` の中で最も長く滞留している行の時刻と経過秒
(該当行が無ければ最終 2 行は出ない)を表示する。

```text
$ vectum status --config router.toml
storage_path	./router.db
pending	1
delivering	0
retry_scheduled	1
succeeded	120
dead_letter	3
pending_total	2
oldest_open_since_ms	1770000000000
oldest_open_age_s	42
```

時刻は Unix epoch ミリ秒。経過秒はコマンド実行時点からの差分。

### events list

`--source S` / `--type T` で絞り込み、`received_at` の新しい順に表示する。

```text
$ vectum events list --source github --limit 5 --config router.toml
id	source	type	time	payload
evt-9	github	push	2026-01-01T00:00:00.000Z	{"ref":"main"}
evt-8	github	push	2026-01-01T00:00:00.000Z	{"ref":"dev"}
```

`--limit` は既定 50・最大 1000(超過は 1000 に丸める)。0 以下や非整数はエラー。
`time` は Event envelope の時刻、並び順は受信時刻。

### events show

Event 本体のあとに、その Event に紐づく Delivery を更新の新しい順に表示する。

```text
$ vectum events show evt-9 --config router.toml
event:
id	source	type	time	payload
evt-9	github	push	2026-01-01T00:00:00.000Z	{"ref":"main"}

deliveries:
id	event_id	destination	status	attempts	next_attempt_at	last_attempt_at	created_at	updated_at	last_error
d-9a	evt-9	ci	succeeded	1	1770000000000	1770000000000	1770000000000	1770000000000
```

存在しない Event ID はメッセージを出して終了コード 1 で終わる。保存 payload/metadata の JSON が破損している場合は `failed to load event <id>: corrupt event: <detail>`、storage 障害は `failed to load event <id>: <error>` で終了コード 1 になる。corrupt の detail は固定の非漏洩文言(`event payload is not valid JSON` / `event metadata is not a JSON object of strings`)。

### deliveries list

`--status pending|delivering|retry_scheduled|succeeded|dead_letter` と
`--destination D` で絞り込み、`updated_at` の新しい順に表示する。

```text
$ vectum deliveries list --status retry_scheduled --config router.toml
id	event_id	destination	status	attempts	next_attempt_at	last_attempt_at	created_at	updated_at	last_error
d-4	evt-3	audit	retry_scheduled	3	1770000100000	1770000090000	1770000000000	1770000090000	timeout
```

### deliveries show

```text
$ vectum deliveries show d-4 --config router.toml
id	event_id	destination	status	attempts	next_attempt_at	last_attempt_at	created_at	updated_at	last_error
d-4	evt-3	audit	retry_scheduled	3	1770000100000	1770000090000	1770000000000	1770000090000	timeout
```

存在しない Delivery ID はメッセージを出して終了コード 1 で終わる。

### 出力形式

出力はタブ区切り・1 行 1 レコードで、`id`/`event_id`/`destination`/`status`/
`attempts`/`last_error`/時刻列の意味は固定。行は将来の JSON 出力に備えて
コマンドごとに「列定義 + データ行」の構造で組み立てている
(`src/vectum/cli.gleam` の `format_*`)。

TSV の文字列フィールドは制御文字を可逆なバックスラッシュ表記へエスケープする:
`\` は `\\`、タブは `\t`、LF は `\n`、CR は `\r`、その他の C0(0x00–0x1F)・DEL(0x7F)・
C1(0x80–0x9F)は `\xNN`(16 進 2 桁、例 `\x1B`)。通常の印字可能文字はそのまま出力する。
対象は `events list` / `events show` の Event と Delivery 列、`deliveries list|show`、
`dead list` の `id` / `event_id` / `destination` / `last_error`、`events replay` の
`original_event_id` / `event_id` / `destination` / `delivery_id`。ヘッダ行、数値列、
status 名は対象外。

`events list` / `events show` の Delivery 一覧 / `deliveries list` は件数 0 のとき
それぞれ `no events` / `no deliveries` と表示する。`dead list` は
`no dead-letter deliveries` と表示する。

## Event Transformation と CLI (#35)

- `vectum validate` / `run` は `[routes.transform]` を厳密に検証する。未知キー・不正 path・衝突・型不正はエラー終了(exit 1)し、有効な transform は warning を出さない
- `events list` / `events show` が表示するのは SQLite に保存された元 Event(変換前の `data` / `type`)。変換後の payload は `deliveries.payload` に保存されるが、既存の読み取り専用 CLI の出力列・挙動は変えない
- `events replay` は現行 `[routes.transform]` も再評価し、新しい Delivery の payload snapshot を作る。変換失敗・destination 衝突時は何も書き込まず exit 1
- `deliveries show` / `dead` 系 / `prune` の出力形式は従来どおり。`dead retry` は保存済み payload snapshot をそのまま再送する
- read-only コマンドは `deliveries.payload` 列と `events.envelope` 列を SELECT しないため、payload / envelope 列追加前の DB でも migrate せず参照できる

## events replay (#32)

保存済み Event 1 件を新しい Event ID で clone し、現在の `[[routes]]` を
再評価して新しい pending Delivery を作成する書き込みコマンド。元の Event と
Delivery は変更しない。

```text
$ vectum events replay 0190f0e0-1111-7777-8888-aaaaaaaaaaaa --config router.toml
original_event_id	0190f0e0-1111-7777-8888-aaaaaaaaaaaa
event_id	0190f0e0-2222-7777-8888-bbbbbbbbbbbb
deliveries	2
destination	delivery_id
ci	0190f0e0-3333-7777-8888-cccccccccccc
audit	0190f0e0-4444-7777-8888-dddddddddddd
```

- clone は UUID v7 の新しい Event ID と replay 実行時刻の envelope `time`
  を持つ。`source` / `type` / `data` / `metadata` は保持し、metadata の
  `replayed_from` に元 Event ID を記録する(既存の `replayed_from` は上書き)。
- 元 Delivery をそのまま再作成するのではなく、clone した Event に対して
  現在の `[[routes]]`(フィルタ・condition 含む)を再評価する。
- 新しい Event と pending Delivery は受理時と同じ 1 トランザクションで
  永続化される。サーバー稼働中でも WAL 経由で追加でき、dispatcher が
  通常の pending Delivery として配送する。
- 元 Event が存在しない / 保存された payload・metadata の JSON を decode
  できない / 元 source が現在の設定に存在しない / 現行ルートで一致する
  destination が 0 件、の場合は書き込み前にエラー終了する(exit 1、部分書き込み
  なし)。
- HMAC / Bearer の secret は不要。`[storage] path`、source / destination 名、
  `[[routes]]` だけを読み、`hmac_secret_env` / `auth_bearer_env` の環境変数が
  未設定でも実行できる(`prune` / dead 系と同じ)。
- replay は冪等ではない。実行のたびに新しい Event ID と Delivery が作られる
  ため、同じ Event を複数回 replay すると重複配送が発生し得る(at-least-once)。
  Delivery の Envelope `id`(HTTP では `Idempotency-Key` / `X-Event-Id`)は
  新しい Event ID になるため、受信側で元 Event との対応を見るには envelope
  metadata の `replayed_from` を使う。
- `--dry-run` はない(即時に永続化・配送対象化する)。`--source` / `--since` /
  `--until` による範囲 replay は将来拡張。

## prune (#30)

`[retention]` の保持日数を過ぎた terminal な行を削除する。`--dry-run` を
付けると削除せずに削除対象の件数だけを表示する。`--dry-run` は読み取り専用
ストア(`storage.start_readonly`)を使い、migrate・WAL 設定・新規 DB 作成を行わない。
DB ファイルが存在しない場合は読み取り専用オープン失敗としてエラー終了し、
DB / WAL / SHM / journal を新規作成しない。checkpoint 済み DB は `mode=ro&immutable=1` で
開いて sidecar を作成せず、DB/ディレクトリのファイル状態も変えない。活動中の WAL/journal が
ある場合は `mode=ro` で最新の commit 済み内容を読み、必要に応じて既存の `-wal` / `-shm` を
利用する(SHM 作成が必要な書き込み不可ディレクトリでは失敗し得る)。旧スキーマ DB でも列や
`journal_mode` を変更せず、checkpoint 済みなら読み取り専用 DB (444)・ディレクトリ (555) でも
動作する。
件数取得は `BEGIN DEFERRED` の読み取りトランザクションで `SELECT COUNT(*)` のみを
実行し(成功時は commit、エラー時のみ rollback)、DELETE も write lock も取らない(#101)。そのためサーバー稼働中や別接続が
`BEGIN IMMEDIATE` を保持中でも、`busy_timeout` 内で待機して成功する
(取得できなければ BUSY)。件数は READ スナップショット時点のコミット済み状態に
基づき、protected status(`pending` / `delivering` / `retry_scheduled`)や
`events_days = 0` の扱いを含め live prune と同じ判定になるが、並行書き込み中は
実行時点が異なるため live prune の結果とずれ得る。`pending` / `delivering` /
`retry_scheduled` は決して削除しない。live prune は従来どおり書き込み可能な
ストアで、自動 prune と同じ 500 行の有界バッチ(`storage.prune_batch_size`)を
`more == false` までループし、各バッチで「Delivery → 孤児になった Event」の順に
独立したトランザクションで実行する(#106)。成功時の出力形式と件数は従来どおり。
途中で storage エラーが発生した場合は、先行バッチでコミット済みの削除が残り、
exit 1 とともに
`failed to prune (partially deleted X deliveries and Y events): ...`
(X は成功・dead_letter Delivery の合計、Y は Event)を表示する。冪等なので
再実行で残りを削除できる。

### 出力オプション (#111)

- `--json`: 結果を stdout に 1 行 JSON
  `{"dry_run":true|false,"succeeded":N,"dead_letter":N,"events":N}` で出力する
  (キー順・空白なし)。`--dry-run` でも同じ形で `dry_run` が `true` になる。
  retention が未設定でも 0 件の JSON を出力して終了コード 0 になる。
  エラー時は従来どおり stderr にメッセージを出して exit 1 になり、JSON は出力しない。
- `--progress`: live 実行中(非 dry-run)に、成功した各バッチ完了後の累計件数を
  stderr へ `prune progress: succeeded=N dead_letter=N events=N` で出力する。
  dry-run では何もしない。失敗したバッチでは progress を出さず、それまでの
  成功バッチ分は出力済みのまま残る。`--json --progress` 併用時は stdout が JSON のみ、
  進捗は stderr のみになる。
- `--json` / `--progress` は `prune` 専用。他のコマンドに付けると Usage エラー
  (exit 2)になる。デフォルトの人間向け出力(TSV + サマリ行)は変更しない。

HMAC secret は不要。`[storage] path` と `[retention]` だけを読み、
sources / destinations の検証エラーがあっても実行できる。
`[retention]` に 0 より大きい値が 1 つも無ければ、デフォルトではメッセージを表示して
何もせず終了コード 0 で終わる(`--json` では 0 件の JSON を出力)。

```text
$ vectum prune --dry-run --config router.toml
succeeded_deliveries	2
dead_letter_deliveries	1
events	3
would delete 3 deliveries and 3 events (dry-run; no changes made)
```

```text
$ vectum prune --config router.toml
succeeded_deliveries	2
dead_letter_deliveries	1
events	3
deleted 3 deliveries and 3 events
```

```text
$ vectum prune --dry-run --json --config router.toml
{"dry_run":true,"succeeded":2,"dead_letter":1,"events":3}

$ vectum prune --json --progress --config router.toml
{"dry_run":false,"succeeded":2,"dead_letter":1,"events":3}
# stderr (例: 2 バッチで完了した場合):
# prune progress: succeeded=2 dead_letter=0 events=1
# prune progress: succeeded=2 dead_letter=1 events=3
```

設定の意味論は [persistence.md](./persistence.md)、運用の手順は
[operations.md](./operations.md)、設定キーの一覧は [configuration.md](./configuration.md)。

### 使用上の注意

- `--status` / `--destination` / `--source` / `--type` / `--limit` は
  list 系コマンド専用。許可されていないコマンドに付けるとエラーになる。
- `help` / `-h` / `--help` もフラグ検証を行い、list / `prune` 専用フラグ
  (`--status` / `--destination` / `--source` / `--type` / `--limit` / `--json` /
  `--progress` / `--dry-run`)や未知の位置引数は Usage エラー (exit 2) になる。
  グローバルな `--config` / `--config=...` はヘルプでも受理する。
- `events replay` は書き込みコマンドで、`--dry-run` は受け付けない。
- `--dry-run` / `--json` / `--progress` は `prune` 専用。他のコマンドに付けると
  Usage エラー (exit 2) になる。
- 値が必要なフラグの値が省略された場合 (例:
  `events show --source --config router.toml`) は Usage エラー (exit 2) になる。
- 大量データでも全件読み込まないよう、list 系は必ず `LIMIT` 付きの
  parameterized query で読む。`events list` / `deliveries list` は指定フィルタだけを
  含む動的 SQL を組み立て、対応する索引(`idx_events_source_received_at` /
  `idx_events_type_received_at` / `idx_deliveries_destination_updated_at` /
  `idx_deliveries_updated_at`)で絞り込み・並び替えを行う(#101)。
- 出力の時刻は生の epoch ミリ秒。人間向け整形は将来の表示層の課題。

`dead retry` は `attempts` を 0 に戻す。再配送は `[delivery].max_attempts` 分の backoff を最初からやり直す。

`dead retry` と `events replay` の違い:

- `dead retry` は対象の `dead_letter` Delivery 1 件を同じ Event ID のまま
  `pending` に戻し、ルーティングは再評価しない。
- `events replay` は保存済み Event を新しい Event ID で clone し、現行ルートで
  新しい Delivery を作る。元の Delivery(dead_letter を含む)はそのまま残る。

`dead retry` / `dead delete` は該当 ID の `dead_letter` が存在しない場合エラー終了する(非 0 終了コード)。
