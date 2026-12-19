# 設定

設定は TOML。起動時に検証し、不正なら起動しない。実行中は SIGHUP で同じ設定ファイルを再読み込み（hot reload）できる。変更できない設定（`server.host` / `server.port` / `storage.path`）を変更した場合は reload を拒否して旧設定を維持するため、その場合のみプロセスを再起動する。

## ファイルの探し方

1. `--config <path>`
2. 環境変数 `VECTUM_CONFIG`
3. カレントディレクトリの `router.toml`

## Configuration Hot Reload (#40)

実行中のサーバーへ SIGHUP を送ると、起動時に解決した設定ファイル
(`--config` > `VECTUM_CONFIG` > `./router.toml` の順で決まったパス) を
読み直し、検証後に live 設定を atomic に差し替える。起動後に `VECTUM_CONFIG`
を変えても reload 先のパスは変わらない。

- 新しいファイルを完全に read / parse / validate してから切り替える。
  read 失敗・TOML 構文エラー・設定検証エラー・secret 環境変数の欠落・
  immutable 設定の変更はすべて失敗として扱い、旧設定を完全に維持したまま
  処理を継続する。
- 成功時は `config_reloaded`(新 `[log]` 適用後の `log.lifecycle_info` で level しきい値に関係なく info 出力)、失敗時は `config_reload_failed`
  (`reason` は `invalid_config` / `immutable_change` / `reloader_unavailable`)
  の構造化 JSON ログを出す。secret の値はログに出さない。失敗要求は
  `config_reload_failures_total` にも計上する(Metrics actor が無い場合は no-op、#111)。
- reloader は RootSupervisor 配下の supervised actor で、起動時に自身の
  subject/pid を persistent_term に登録する。kill や異常終了時は Supervisor が
  自動再起動し、再登録後に reload を継続できる。SIGHUP 経路は `request_reload_live`
  で生存確認し、`ReloadWithAck(reply)` を送って monitor 付きで最大 1000ms ack を待つ。
  reloader が未登録・死亡済み(登録が再起動ギャップ中の終了済み reloader を指す場合を含む)か、
  生存確認後に送信した reloader が ack 前に落ちた場合(DOWN 検出)は 50ms 待って現在登録されて
  いる reloader へ 1 回だけ再試行する。ack 待ちタイムアウト(最大 1000ms)は再試行せず直ちに
  失敗する。再試行も含め ack を得られない場合は `config_reload_failed` (`reason = "reloader_unavailable"`)
  を出して Error を返し、live snapshot は変更しない(プロセスは継続する)。
  `config_reload_failures_total` は最終的に失敗した要求ごとに 1 回だけ計上する。
  内部・テスト用の `request_reload` は従来どおり `Reload` を送るだけの API として残る。
  reloader を含む監視木の起動に失敗した場合はサーバーは起動エラーで exit 1 する。
- `hmac_secret_env` / `auth_bearer_env` は reload 時点の環境変数で解決する。
- HTTP リクエストは冒頭で 1 回、dispatcher は tick 冒頭で 1 回 live snapshot を
  読み、その処理内では同じ snapshot を使う。reload 中でも新旧が混ざった
  設定は見えない。

### reload 可能な設定

- `[[sources]]` 全体(名前、`type`、`path`、event type 抽出、HMAC / Bearer 認証、
  NATS の broker / subject / queue_group / credentials、MQTT の broker / topic /
  qos / client_id / keepalive / credentials)。
  HTTP source の `path` 変更は listener を張り直さず、次のリクエストから適用される。
  NATS / MQTT source の追加・削除・設定変更はそれぞれ NatsManager / MqttManager が
  live snapshot を定期照合(200ms 間隔)して worker を停止/再起動する。変更後は新しい
  broker / subject / topic で接続・再購読する。broker に接続できなくても reload 自体は
  成功し、worker が capped backoff で再接続を続ける。
- `[[destinations]]` 全体(HTTP の URL、NATS の broker / subject、MQTT の broker /
  topic / qos / retain / client_id / keepalive、`timeout_ms`、credentials、
  HMAC / Bearer)。NATS / MQTT Destination の永続 session は DestinationManager が
  200ms 間隔で照合し、subject / topic / QoS / retain / timeout の変更は再接続せず
  次の request から反映する。broker / auth / MQTT client_id / keepalive の変更は
  新しい session を起動して旧 session を retire する(#107)。
- `[[routes]]` 全体(filters / condition / `[routes.transform]` を含む)。
- `[delivery]` 全体(`max_attempts` / backoff / `timeout_ms` / `jitter` /
  `concurrency`)。
- `[retention]` 全体。
- `[log]` 全体(`level` / `async` / `queue_limit`)。成功時は publish → 新しい `[log]` 設定を `log.configure(next.log)` で適用 → `log.lifecycle_info` で `config_reloaded` (info) を記録する。`lifecycle_info` はレベルしきい値だけを迂回するため旧/新 level が `warn` / `error` でも出力され、新設定の sync/async・queue_limit・worker fallback・ドロップ会計・JSON 形式・FIFO を共有する(async queue 満杯時は通常ログ同様 drop-new 対象)。戻り時点で新 `[log]` は適用済み。失敗・immutable 拒否時は旧 log 設定を維持する(#110)。
- `[server].max_body_bytes`。
- 未知キーの warning(再計算される)。

### reload できない設定

次のキーを変更する新設定は、他の項目が正しくても reload 全体を拒否し、
旧設定を維持する。

| キー | 理由 |
| --- | --- |
| `[server].host`, `[server].port` | HTTP listener の bind を変更するため |
| `[storage].path` | SQLite の open / migrate / recovery が必要なため |

### 既存 Event / Delivery への反映

- 受理済み Event と永続化済み Delivery は reload で削除・書き換えしない。
  既存 Delivery の outbound payload snapshot(`deliveries.payload`)も維持され、
  route の transform を変更しても再送・`dead retry` は受理時の body を送る。
- route / source の変更は新しく受理する Event に適用する。既存の pending Delivery は
  受理時の destination 名を保持し、reload で再ルーティングしない。
- Destination 設定(HTTP の URL / NATS の broker・subject / MQTT の broker・topic・
  qos・retain / `timeout_ms` / credentials / HMAC / Bearer)は、reload 後の tick で
  新たに dispatch される試行から適用する。reload 時点で実行中の worker はその試行では
  同じ snapshot のまま完了する。NATS / MQTT destination も既存の pending/retry
  Delivery の payload snapshot は維持し、新しい接続先へ再送する。永続 session は
  接続 identity 単位で管理されるため、broker / credentials / client_id / keepalive が
  変わると新 session へ切り替わり、旧 session は in-flight の完了を deadline まで
  待って retire される(新規 request は retryable)。
- Destination を削除しても、それを参照する既存 Delivery は消えない。
  dispatcher は既存の内部エラーと同じく `unknown destination <name>` として
  retry ポリシー(`max_attempts` / backoff / jitter)を適用し、上限到達で
  dead-letter にする。destination を戻してから `dead retry` すれば再配送できる。
- `[delivery]` の変更は次の claim / 判定 / 新規 worker から適用する。
  `concurrency` は reload 後の空き枠計算に反映される(実行中 worker は完了を待つ)。
- `[retention]` の変更は次の prune schedule から適用する。実行中の prune は
  開始時の retention 設定を使う。
- claim 時の `claim_deadline_ms` は宛先の実効 timeout + Storage RPC 予算(2×10 秒)+ 余裕 1 秒で設定し、reaper は原則この期限到達で滞留行を pending に戻す。config に無い宛先の新規 claim は現行 config の最大実効 timeout を使った保守的な期限になる。reaper は期限を持たない legacy 行(`claim_deadline_ms IS NULL`)だけ従来の宛先別閾値 `max(2×実効 timeout, 10 秒)` / fallback `stale_after_ms(config)` を使う(#106)。timeout を縮める hot reload 後も既存 claim は旧期限まで reap されず、削除済み宛先の行は従来の fallback 閾値で判定される。
- `vectum events replay` は別プロセスで毎回設定ファイルを読むため、その時点の
  route / transform を使う(サーバーの live snapshot とは独立)。
- SIGHUP は supervised reloader で直列化される。shutdown 開始後の SIGHUP は無視される。

## 基本設定と既定値

| セクション | キー | 既定値 | 説明 |
| --- | --- | --- | --- |
| `[server]` | `host` | `"0.0.0.0"` | HTTP listen ホスト |
| `[server]` | `port` | `8080` | HTTP listen ポート(1〜65535) |
| `[server]` | `max_body_bytes` | `1048576` (1 MiB) | 受信 payload 上限(1 以上) |
| `[storage]` | `path` | `"./router.db"` | SQLite ファイルのパス |
| `[delivery]` | `max_attempts` | `8` | 最大試行回数 |
| `[delivery]` | `initial_backoff_ms` | `1000` | 初回 backoff |
| `[delivery]` | `max_backoff_ms` | `60000` | backoff 上限 |
| `[delivery]` | `timeout_ms` | `10000` | Destination の既定タイムアウト(1〜4,294,967,295) |
| `[delivery]` | `jitter` | `true` | equal jitter の有効化 |
| `[delivery]` | `concurrency` | `8` | 同時実行する配送ワーカー数の上限 |
| `[retention]` | `succeeded_days` / `dead_letter_days` / `events_days` | `0` | 保持日数(0 は無期限保持、上限 100,000,000) |
| `[log]` | `level` | `"info"` | ログレベル(`debug` / `info` / `warn` / `error`、小文字完全一致) |
| `[log]` | `async` | `false` | `true` で有界キュー + supervised logger worker による非同期出力 |
| `[log]` | `queue_limit` | `1024` | 非同期キューの上限(1〜65536) |

`delivery` の timeout / retry / concurrency は正の整数、`jitter` は bool で、
`initial_backoff_ms <= max_backoff_ms` を満たす必要がある。`[delivery].timeout_ms` と各 Destination の `timeout_ms` は 1〜4,294,967,295(OTP の receive timeout 上限)に制限する。
`[[sources]]` / `[[destinations]]` の `type` は省略時 `"http"`。HTTP Source の `path` は省略時
`/events/<name>`、`hmac_header` は Source が `X-Hub-Signature-256`、HTTP Destination が
`X-Vectum-Signature`。Destination の `timeout_ms` は省略時 `[delivery].timeout_ms`。
NATS / MQTT の既定値は各 Adapter の節を参照。

HTTP Destination は inets httpc の既定プロファイルで keep-alive を有効化する(#101)。初回のみ `{ipfamily, inet6fb4}` と `{max_sessions, 16}` を設定し、per-request の `socket_opts` は渡さない。サーバが `Connection: close` を返す場合はリクエストごとに新規接続になる。NATS / MQTT Source のバックプレッシャー watermark(high=128 / low=64)は固定値で設定キーではない。TCP/TLS の送信タイムアウトは Source 接続が既定 5000ms、Destination の永続 session publish/PING/PUBLISH 送信は `timeout_ms` の残り予算を socket `send_timeout` に都度使用し、成功時は通常 5000ms に戻す(#103)。IPv6 literal の broker host は `inet6` で接続し、session の receive timeout は 4,294,967,295ms に clamp する。Source batching(最大 32 件 / 4 MiB / 2 ms)、HTTP Storage actor coalescing(最大 32 件)、NATS / MQTT 永続 session の最大 pending 256・再接続 backoff 500ms〜5000ms・retire grace 上限 30 秒も固定値で設定キーはない(#107,#109)。Storage RPC は呼び出しごとに `deadline_ms`(`call_timeout_ms = 10 秒`)を持ち、キュー内で期限切れになった要求は状態を変更せず `storage call timeout` を返す。遅延応答は使い捨てリレー(`rpc.gleam`)経由で破棄され、呼出側メールボックスに残らない。

## 全体例

秘密を含まない最小例は `examples/minimal.toml`。HMAC 付きの例は `examples/router.toml`。

```toml
[server]
host = "0.0.0.0"
port = 8080
max_body_bytes = 1048576

[storage]
path = "./router.db"

[[sources]]
name = "github"
path = "/events/github"
type_from_header = "X-GitHub-Event"
hmac_secret_env = "GITHUB_WEBHOOK_SECRET"
hmac_header = "X-Hub-Signature-256"

[[destinations]]
name = "ci-webhook"
type = "http"
url = "https://ci.internal/hooks/github"
timeout_ms = 5000

[[routes]]
name = "github-to-ci"
source = "github"
event = "push"
destinations = ["ci-webhook"]

[delivery]
max_attempts = 8
initial_backoff_ms = 1000
max_backoff_ms = 60000
timeout_ms = 10000
jitter = true
concurrency = 8

[retention]
succeeded_days = 7
dead_letter_days = 90
events_days = 30
```

`[retention]` は完了済みデータの保持日数(整数・日、0〜100,000,000)を設定する(#30)。
未設定または 0 の区分は無期限保持(従来どおり)。負数または 100,000,000 超過は設定エラー。

- `succeeded_days`: `succeeded` の Delivery を `updated_at` から何日残すか
- `dead_letter_days`: `dead_letter` の Delivery を `updated_at` から何日残すか
- `events_days`: 参照する Delivery が残っていない Event(孤児)を
  `received_at` から何日残すか

0 より大きい値が 1 つでもあると、dispatcher が起動後の最初の tick で 1 回、
以降 1 時間に最大 1 回の頻度で有界バッチに分けて自動削除をおこなう。
手動実行は `vectum prune [--dry-run] [--json] [--progress]`。削除の意味論は
[persistence.md](./persistence.md)、運用は [operations.md](./operations.md)。

`[[routes]]` のフィルタ条件には、従来の AND 専用 `[[routes.filters]]` のほか、
AND / OR をネストできる `[routes.condition]` を 1 つ書ける。両方は併設できない。

```toml
[[routes]]
name = "critical-or-emergency"
source = "github"
event = "push"
destinations = ["pager"]

[routes.condition]
op = "any"
filters = [
  { op = "all", filters = [
    { path = "severity", op = "eq", value = "critical" },
    { path = "region", op = "eq", value = "jp" },
  ] },
  { path = "source", op = "eq", value = "emergency" },
]
```

group ノードは `op`(`all` / `any`)と `filters`(leaf または group の配列)を持つ。
構文・制約(ネスト最大 4 段、空 group 禁止など)の詳細は [routing.md](./routing.md)。

## ログ (#110)

```toml
[log]
level = "info"      # debug | info | warn | error(既定 info)
async = false       # 既定 false(同期出力)
queue_limit = 1024  # 1..65536(既定 1024)
```

ログは構造化 JSON 1 行を標準出力へ出す。`[log]` は省略可能で、既定は同期・`info`・
`queue_limit = 1024`。`level` は `debug` / `info` / `warn` / `error` の小文字完全一致のみ
(`DEBUG` などは設定エラー)。レベルフィルタは呼び出し側で時刻取得・JSON 生成より前に
適用する。同期モードの出力形式・キー順・時刻は従来どおり。

`async = true` では supervised logger worker へ送り、atomics の予約で `queue_limit` を
厳守する。満杯時はブロックせず drop-new とし、ドロップ件数は次のレコードまたは flush 時に
`log_dropped`(warn、`count`)として出力する。`emit_async` は予約前後・送信前に現在の
`[log].async` を再確認し、async→sync 切替後は予約を解放して同期出力へ倒す。logger が未登録・
死亡中の間は同期出力へフォールバックする。logger のクラッシュ時は旧メールボックス内のレコードが
失われ、新 worker 起動時にキュー/ドロップカウンタがリセットされる。`async = true`→`false` の hot reload / configure
では旧 async キューを最大 200ms 排水(Flush barrier と `queue_count()==0` のポーリング)してから
同期へ切り替え、worker が停止・suspend 中で 200ms 内に排水できない場合は、後続の同期書き出しが
同じ worker のキュー末尾へ同期レコードを積んで順序を保つ(worker 不在時は直接同期出力)。同期モードの
書き出しも旧予約が残る場合は最大 200ms 待ち、`flush` は worker を排水したうえで timeout まで
`queue_count()==0` をポーリングし、保留が無くなったときだけ True を返す。producer が `try_reserve` 後 `process.send(Record)` 前に死亡すると所有者不明の予約が logger worker 再起動まで残り得るが、sync/configure/flush は 200ms 上限でブロックせず `flush` は False を返す。shutdown は `shutdown_complete`
の後、残り猶予の範囲(`min(remaining_ms, 2000)`)で flush する。`[log]` は hot reload
可能で、部分ローダー(`load_replay` / `load_retention` / `load_storage_path`)は解釈しない。
詳細は [observability.md](./observability.md)。

## Event Transformation (`[routes.transform]`)

Route に宣言的な変換を 1 つ設定できる(#35)。完全な例は `examples/transform.toml`、
`examples/router.toml` にも例がある。

```toml
[[routes]]
name = "order-to-erp"
source = "shop"
event = "order.created"
destinations = ["erp"]

[routes.transform]
rename."orderNo" = "order_id"
map."customer.email" = "contact.email"
select = ["orderNo", "customer", "internal"]
drop = ["internal.debug"]
set."channel" = "erp"
set."flags.priority" = 1
type = "order.synced"
```

- `rename` / `map`: table。キーが source dotted path、値が target dotted path(文字列)。`rename` は移動、`map` はコピー
- `select` / `drop`: 文字列配列。dotted path を残す / 削除する
- `set`: table。キーが target dotted path、値は TOML の string / int / float / bool / array / inline table(JSON 互換値のみ。日時などは不可)
- `type`: 送信 Envelope `type` の差し替え(文字列・非空白・`*` 不可)
- 操作順、欠損/null/衝突/非 object の挙動、destination 衝突の扱いは [routing.md](./routing.md#event-transformation-35) と [event-model.md](./event-model.md) を参照
- 変換は Event `data` と Envelope `type` のみ対象。`metadata` や Envelope の `id` / `source` / `time` は変更しない

## NATS Source / Destination Adapter (#34)

`[[sources]]` と `[[destinations]]` の `type` で Adapter を選ぶ。未指定は従来どおり
`"http"`。指定できるのは `"http"`・`"nats"`・`"mqtt"` で、それ以外は unsupported
adapter type として設定エラーになる。NATS の例は `examples/nats.toml`、MQTT の例は
`examples/mqtt.toml`。

### NATS Source

```toml
[[sources]]
name = "nats-events"
type = "nats"
broker = "nats://127.0.0.1:4222"
subject = "events.>"
queue_group = "vectum-workers"
type_from_json = "type"
# 認証は環境変数参照を推奨
token_env = "NATS_TOKEN"
```

| フィールド | 説明 |
| --- | --- |
| `type` | `"nats"` |
| `broker` | `nats://host:port` または `tls://host:port`。port 省略時は 4222。ホスト必須(IPv6 literal は `[::1]` 形式で可、接続は `inet6`)。明示的な空 port(`host:` / `[::1]:` / `host:/`)は不可。path(`/` のみは許容)・query・fragment、URL 内の credentials (`user:pass@`) は不可。C0(<=0x1F)・DEL/C1(0x7F..0x9F)・Unicode White_Space を含む URL は不可 |
| `subject` | 購読 subject。`.` 区切り。wildcard は `*`(単一 token、全体が `*` の token)と `>`(最終 token)を許可。空 token・C0/DEL/C1/Unicode whitespace・混在 wildcard (`foo*`) は不可 |
| `queue_group` | 任意。空・C0/DEL/C1/Unicode whitespace・wildcard を含む値は不可 |
| `type_from_json` / `type_fixed` | どちらか必須(空・空白のみ不可)。`type_from_json` は有効な dotted path。HTTP の `type_from_header` は NATS source では不可 |
| `token` / `token_env` | NATS token 認証。inline と env 参照は併設不可、空・空白のみ不可、`*_env` の変数欠落はエラー。値はログ・エラーに出さない |
| `username` + `password` / `password_env` | User/Password 認証。username と password は両方必須。inline と env は併設不可、空・空白のみ不可。token とは併設不可 |

NATS source では HTTP 専用の `path` / `type_from_header` / `hmac_*` / `auth_bearer*` を
指定すると設定エラーになる(HMAC / Bearer は NATS source では使わない)。NATS 専用の
フィールドを `type = "http"` の source / destination に指定した場合もエラーになる。
未知キー warning の対象キーには NATS フィールドも含まれる。

### NATS Destination

```toml
[[destinations]]
name = "nats-out"
type = "nats"
broker = "nats://127.0.0.1:4222"
subject = "out.events"
timeout_ms = 5000
username = "vectum"
password_env = "NATS_PASSWORD"
```

| フィールド | 説明 |
| --- | --- |
| `type` | `"nats"` |
| `broker` | Source と同じ URL 規則(IPv6 literal、明示的空 port / Unicode whitespace 拒否を含む) |
| `subject` | publish 先。**concrete subject のみ**(`*` / `>` 禁止)。空 token・C0/DEL/C1/Unicode whitespace も不可 |
| `timeout_ms` | 任意(1〜4,294,967,295)。production の永続 session では各 publish の deadline(PONG 確認まで)かつ送信 deadline。未指定は `[delivery].timeout_ms` |
| credentials | Source と同じ `token` / `token_env` / `username` + `password` / `password_env` 規則。接続 identity の SHA-256 key に含まれ、値自体は key・ログに出ない(#107) |

NATS destination では HTTP 専用の `url` / `hmac_*` / `auth_bearer*` は設定エラーになる
(NATS へ HMAC / Bearer は付与しない。認証は NATS の CONNECT で行う)。TLS (`tls://`) は
システム CA ストアに対してサーバ証明書とホスト名を検証する。

## MQTT Source / Destination Adapter (#33)

MQTT Adapter は **MQTT 3.1.1** の QoS 0/1 を対象とし、外部 Broker (Mosquitto / EMQX 等)
へ接続する Adapter であり、Vectum 自体は Broker を実装しない。MQTT 5、QoS 2、
MQTT プロトコルとしての persistent session (clean session=false)、Will は対象外
(Vectum 側の宛先永続接続 session は #107 で実装済み)。例は `examples/mqtt.toml`。

### MQTT Source

```toml
[[sources]]
name = "mqtt-sensors"
type = "mqtt"
broker = "mqtt://127.0.0.1:1883"
topic = "sensors/+/telemetry"
qos = 1
client_id = "vectum-sensors"
keepalive = 60
type_from_json = "type"
# 認証は環境変数参照を推奨
username = "vectum"
password_env = "MQTT_PASSWORD"
```

| フィールド | 説明 |
| --- | --- |
| `type` | `"mqtt"` |
| `broker` | `mqtt://host:port` または `mqtts://host:port`。port 省略時はそれぞれ 1883 / 8883。ホスト必須(IPv6 literal は `[::1]` 形式で可、接続は `inet6`)。明示的な空 port(`host:` / `[::1]:` / `host:/`)は不可。path(`/` のみは許容)・query・fragment、URL 内の credentials (`user:pass@`) は不可。C0(<=0x1F)・DEL/C1(0x7F..0x9F)・Unicode White_Space を含む URL は不可 |
| `topic` | 購読 topic filter。wildcard は `+`(1 level 全体)と `#`(最終 level かつ level 全体)を許可。空・C0/DEL/C1/Unicode whitespace・混在 wildcard (`foo+` / `foo#`)・最終以外の `#` は不可。最大 65535 bytes |
| `qos` | 任意。`0`(既定)または `1`。`2` は明示的に設定エラー、その他も不可 |
| `client_id` | 任意。空・C0/DEL/C1/Unicode whitespace・65535 bytes 超は不可。未指定時は接続ごとに一意な `vectum-src-*` を生成する。明示値は正規化した同一 broker(scheme/host を小文字化、既定 port は mqtt 1883 / mqtts 8883 を補完、許容される末尾 `/` を無視、`mqtt` と `mqtts` は区別)上の他 MQTT source / destination と重複不可(client_id は大文字小文字区別、未指定同士は複数可)。clean session で接続する |
| `keepalive` | 任意。秒 (1〜65535、既定 60)。active では絶対 deadline で PINGREQ/PINGRESP を管理し、PINGRESP が返らなければ再接続する |
| `type_from_json` / `type_fixed` | どちらか必須(空・空白のみ不可)。`type_from_json` は有効な dotted path。HTTP の `type_from_header` は MQTT source では不可 |
| `username` + `password` / `password_env` | 任意の User/Password 認証。username と password は両方必須。inline と env は併設不可、空・空白のみ不可、`*_env` の変数欠落はエラー。それぞれ 65535 UTF-8 bytes 以下(超過は秘密値を文言に含めない設定/FFI エラー)。値はログ・エラーに出さない |

MQTT source では HTTP 専用の `path` / `type_from_header` / `hmac_*` / `auth_bearer*` と、
NATS 専用の `subject` / `queue_group` / `token` / `token_env`、destination 専用の `retain` を指定すると設定エラーになる。
MQTT 専用フィールドを `type = "http"` や `type = "nats"` の adapter に指定した場合も
設定エラーになる。購読後に QoS 2 / 予約 QoS 3 の PUBLISH を受信した場合や、上限を超える
remaining length の非 PUBLISH フレームを受信した場合はプロトコルエラーとして切断・再接続する。

### MQTT Destination

```toml
[[destinations]]
name = "mqtt-out"
type = "mqtt"
broker = "mqtt://127.0.0.1:1883"
topic = "vectum/events"
qos = 1
retain = false
timeout_ms = 5000
username = "vectum"
password_env = "MQTT_PASSWORD"
```

| フィールド | 説明 |
| --- | --- |
| `type` | `"mqtt"` |
| `broker` | Source と同じ URL 規則(IPv6 literal、明示的空 port / Unicode whitespace 拒否を含む)。`mqtts://` はシステム CA でサーバ証明書とホスト名を検証する |
| `topic` | publish 先。**concrete topic のみ**(`+` / `#` 禁止)。空・C0/DEL/C1/Unicode whitespace・混在 wildcard は不可。最大 65535 bytes |
| `qos` | 任意。`0`(既定)または `1`。`2` は設定エラー |
| `retain` | 任意 bool(既定 `false`)。PUBLISH の retain フラグへ反映。retained message の保存・配信は Broker の挙動に従う |
| `client_id` | 任意。空・C0/DEL/C1/Unicode whitespace・65535 bytes 超は不可。未指定時は永続 session ごとに 1 回一意な `vectum-dst-*` を生成し、再接続でも維持する。明示値は正規化した同一 broker(scheme/host を小文字化、既定 port は mqtt 1883 / mqtts 8883 を補完、許容される末尾 `/` を無視、`mqtt` と `mqtts` は区別)上の他 MQTT source / destination と重複不可(client_id は大文字小文字区別、未指定同士は複数可)。clean session(#107) |
| `keepalive` | 任意。秒 (1〜65535、既定 60)。CONNECT と keepalive PINGREQ に使う |
| `timeout_ms` | 任意(1〜4,294,967,295)。各 publish の deadline と socket 送信 deadline(PUBACK(QoS 1) / PINGRESP(QoS 0) 確認まで)。未指定は `[delivery].timeout_ms` |
| credentials | Source と同じ `username` + `password` / `password_env` 規則(各 65535 UTF-8 bytes 以下、秘密値はログ・エラーに出さない) |

MQTT destination では HTTP 専用の `url` / `hmac_*` / `auth_bearer*` と、NATS 専用の
`subject` / `token` / `token_env` は設定エラーになる(MQTT へ HMAC / Bearer は付与しない。
認証は MQTT の CONNECT で行う)。

## 認証（HMAC / Bearer Token）

Source / Destination には認証用の秘密を設定できる。検証規則はすべて同じ:

- `hmac_secret` / `hmac_secret_env` — HMAC 署名鍵（Source は受信検証、Destination は署名付与）
- `auth_bearer` / `auth_bearer_env` — Bearer Token。Source は受信時に `Authorization: Bearer <token>` を検証し、Destination は配送時に同ヘッダを付与する

インライン（`hmac_secret` / `auth_bearer`）と環境変数参照（`*_env`）は**併設できない**。値が空・空白のみの場合も設定エラー。`*_env` が指す環境変数が存在しない場合も起動時エラーになる。どちらも未設定なら検証・付与しない。

`auth_bearer` / `auth_bearer_env` の値は RFC 6750 の `b64token` として検証する。前後・内部の空白、タブ、CR/LF、制御文字を含む場合はインライン・環境変数とも設定エラーになり、エラー文言に値は含めない。`hmac_header` と Source の `type_from_header` は RFC 7230 の HTTP header field-name (`tchar`) のみ許可する。HMAC と Bearer の両方が有効な場合、`hmac_header = "Authorization"`（大小文字無視）は Authorization ヘッダが重複するため Source / Destination とも設定エラーになる。

HMAC と Bearer は同時に設定できる。Source は両方の検証に合格しないと受理しない（AND）。Destination は両方のヘッダを送る（ただし HMAC と Bearer の両方が有効なとき `hmac_header` は `Authorization` 以外）。片方のみ有効なら `hmac_header = "Authorization"` を許可する。

```toml
[[sources]]
name = "internal-api"
type_from_json = "type"
auth_bearer_env = "VECTUM_SOURCE_TOKEN"

[[destinations]]
name = "notify-api"
type = "http"
url = "https://example.invalid/events"
auth_bearer_env = "NOTIFY_API_TOKEN"
```

## 起動時検証

- Source / Destination / Route 名の重複・空名、Source 名の `/` 禁止、Source の受信パス重複・予約パス衝突
- HTTP Source に `type_from_header` / `type_from_json` / `type_fixed` のいずれかが設定されていること(空・空白のみの値は不可)
- `sources.path` が `/` で始まり `/` 単独でなく、`?` `#`・C0/DEL/C1/Unicode whitespace を含まないこと
- Route が未知の Source または Destination を参照していないこと
- `route.event` が空・空白のみでないこと(`*` は従来どおり許可)
- 未知のフィルタ演算子がないこと
- Filter path(legacy `[[routes.filters]]` / grouped condition leaf)が非空 dotted path で空 segment を含まず、`metadata.` プレフィックス時も remainder が同じ規則を満たすこと
- Route が `filters` と `condition` を併設していないこと
- condition の group `op` が `all` / `any` であること、group が空でないこと、
  ネストが 4 段以内であること、leaf の `value` が `exists` / `not_exists`
  以外では必須であること
- `[routes.transform]` が table であること、未知キーがないこと、各 operation の型が正しいこと
- transform の dotted path が空 segment を含まないこと、`select` / `drop` に重複がないこと、
  source/target の prefix 衝突や書き込み target 同士の重複・prefix 衝突がないこと、
  `type` が空・空白のみ・`*` でないこと、`set` の値が JSON 互換の TOML 値であること
- HTTP Destination URL が `http` / `https` で、ホストが非空、明示的な空 port(`host:` / `[::1]:` / `host:/`)は不可、ポートは未指定または 1〜65535 であること
- NATS `broker` が `nats://` / `tls://` で、ホスト・port が有効(IPv6 literal 可、明示的空 port 拒否)、URL 内に credentials や path/query/fragment がなく、C0/DEL/C1/Unicode whitespace を含まないこと
- NATS source の `subject` が wildcard 規則(`*` token、最終 `>` token)を満たし、NATS destination の `subject` が concrete であること。subject / `queue_group` は C0/DEL/C1/Unicode whitespace や wildcard の混在を含まないこと
- NATS source の `type_from_json` / `type_fixed` のいずれかが設定され(空・空白のみ不可)、`type_from_json` は有効な dotted path で、`queue_group` が有効であること
- MQTT `broker` が `mqtt://` / `mqtts://` で、ホスト・port が有効(IPv6 literal 可、明示的空 port 拒否)、URL 内に credentials や path/query/fragment がなく、C0/DEL/C1/Unicode whitespace を含まないこと
- NATS / MQTT の FFI も同じ broker URL 規則で解析し、直接呼び出した場合も credentials・query・fragment・`/` 以外の path を拒否する(末尾 `/` は許容)
- MQTT source の `topic` が wildcard 規則(`+` は level 全体、`#` は最終 level かつ level 全体)を満たし、MQTT destination の `topic` が concrete であること。topic は C0/DEL/C1/Unicode whitespace を含まず、65535 bytes 以下であること
- MQTT `qos` が `0` または `1` であること(QoS 2 は明示的にエラー)、`keepalive` が 1〜65535、`client_id` が非空・C0/DEL/C1/Unicode whitespace なし・65535 bytes 以下であること。明示された `client_id` は正規化した同一 broker(scheme/host 小文字化、既定 port mqtt 1883 / mqtts 8883 補完、許容される末尾 `/` 無視、`mqtt`/`mqtts` は区別)上の全 MQTT source / destination 間で一意であること(client_id は大文字小文字区別、未指定の自動生成は複数可)
- MQTT source の `type_from_json` / `type_fixed` のいずれかが設定され(空・空白のみ不可、`type_from_json` は有効な dotted path)、`retain` は destination 専用のため source では設定エラーであること
- Adapter とフィールドの組み合わせが正しいこと(HTTP / NATS / MQTT 専用フィールドの混在禁止、`type` は `http` / `nats` / `mqtt`)
- NATS / MQTT credentials の併設・欠落・空値がなく、`*_env` が指す環境変数が存在すること。MQTT の `username` / `password` は各 65535 UTF-8 bytes 以下で、超過・不正も秘密値をエラー文言に含めない
- `server.port` が 1〜65535、`server.max_body_bytes` が 1 以上、delivery の timeout / retry / concurrency が正の値で、`initial_backoff_ms <= max_backoff_ms` であること。`[delivery].timeout_ms` と各 Destination の `timeout_ms` は 1〜4,294,967,295 であること
- `[retention]` の値が 0 以上 100,000,000 以下の整数であること(負数・上限超過はエラー)
- `[log].level` が `debug` / `info` / `warn` / `error` の小文字完全一致、`[log].async` が bool、`[log].queue_limit` が 1〜65536 の整数であること(既定は `info` / `false` / `1024`)
- `hmac_secret` / `hmac_secret_env` の併設、空・空白のみの値、`hmac_secret_env` が指す環境変数の欠落は設定エラー（validate / run 時）
- `hmac_header` / `type_from_header` が RFC 7230 の HTTP header field-name (`tchar` のみ)であり、空・空白・colon・制御文字・非 ASCII を含まないこと（Source / Destination とも）
- `auth_bearer` / `auth_bearer_env` の併設、空・空白のみの値、`auth_bearer_env` が指す環境変数の欠落は設定エラー（`hmac_secret` と同じ規則）。値が RFC 6750 `b64token` に反する（空白・タブ・CR/LF・制御文字など）場合も設定エラー
- HMAC と Bearer Token の両方が有効な場合、`hmac_header = "Authorization"`（大小文字無視）は Source / Destination とも設定エラー（Authorization 重複防止）。片方のみ有効なら許可
- Destination / Source `type` が `http`・`nats`・`mqtt` のいずれかであること

`vectum events replay` はルーティング評価に必要な `[storage] path`・source / destination 名・`[[routes]]` だけを読み、HMAC / Bearer secret と env 参照は検証しない(prune / dead 系と同じ)。

検証に失敗すると起動しない。SIGHUP による hot reload でも同じ検証を実行し、
エラー時は旧設定を維持して `config_reload_failed` ログを出す。一方、未知のトップレベルセクション/キー
(例: `[servr]`) や既知セクション内の未知キーは、`warning:` として
stderr へ出力するだけで失敗させない (validate / run の続行)。
ただし `[routes.transform]` 内の未知キーは例外で、変換の誤設定を黙って無視しないよう
設定エラーとして扱う。
