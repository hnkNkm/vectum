# Destination と配送

## Destination

```toml
[[destinations]]
name = "ci"
type = "http"
url = "https://ci.internal/events"
timeout_ms = 5000
```

`type` は `http`(既定)、`nats` (#34)、`mqtt` (#33)。

### HTTP Destination

配送は `POST`。付与するヘッダ:

- `Content-Type: application/json`
- `User-Agent: vectum/0.1.0`
- `X-Event-Id`
- `Idempotency-Key`（Event ID と同じ値）
- Destination に HMAC がある場合は `hmac_header`（既定 `X-Vectum-Signature`）
- Destination に Bearer Token がある場合は `authorization: Bearer <token>`（RFC 6750、#38）

HTTP Destination の配送は inets httpc の既定プロファイル経由で、接続を keep-alive で再利用する(#101)。既定プロファイルには初回のみ `{ipfamily, inet6fb4}` と `{max_sessions, 16}` を設定し、per-request の `socket_opts` は渡さない(per-request `socket_opts` があると httpc が persistent connection を無効化して `Connection: close` を送るため)。`max_sessions=16` は dispatcher の既定並列度 8 を賄う。HTTP サーバが `Connection: close` を返す場合は従来どおりリクエストごとに新規接続になる。`autoretry=0`、`autoredirect=false`、タイムアウト、`Retry-After` パース、HTTPS の証明書/ホスト名検証は per-request のまま変更しない。接続の再利用は同一 HTTP/1.1 ホスト(スキーム・ホスト・ポート)単位で行われる。

### NATS Destination (#34)

```toml
[[destinations]]
name = "bus-out"
type = "nats"
broker = "nats://127.0.0.1:4222"
subject = "out.events"
timeout_ms = 5000
username = "vectum"
password_env = "NATS_PASSWORD"
```

1 回の配送試行ごとに接続 → `INFO` → `CONNECT` → `PUB <subject> <bytes>` →
`PING`/`PONG` 確認 → 切断を行う。送信 body は HTTP Destination と同じく
「transform 済み payload snapshot があればそれ、無ければ Event Envelope JSON」で、
subject は設定された concrete subject。HMAC / Bearer / HTTP ヘッダは付与しない
(NATS 認証は `TOKEN` / `USER`/`PASS` で CONNECT に載せる)。

- PONG 確認まで成功したら `Published`(配送成功扱い)。ただし Core NATS は
  subscriber が存在しなくても PUB を受理するため、「PONG が返った = 誰かが処理した」
  ではない。Vectum の配信保証は受理 Event の再試行までを含む at-least-once で、
  NATS 側の永続化・Ack はない
- 接続失敗・タイムアウト・プロトコルエラーは retry 対象(`[delivery]` の
  backoff / `max_attempts` に従う)
- server の `-ERR` が認証・権限違反の場合や、publish body が server の
  `max_payload` を超える場合は再試行しても回復しない permanent error として
  即 dead-letter にする
- timeout は Destination の `timeout_ms`、省略時は `[delivery].timeout_ms`。接続・
  各送信・受信をこの残り時間で統一下限し、送信は都度残り予算を `send_timeout` に
  再設定する(#103)
- 送信タイムアウトは型付き `Timeout` / `Retryable` として retry 対象になる。エラー
  終了時は `linger {true, 0}` + 短い `send_timeout` の abortive close で未送信バッファ
  待ちの close ハングを避ける(成功時は graceful close)
- retry / `dead retry` は保存済み payload snapshot をそのまま再 publish する。
  重複が起こり得るため Consumer は Envelope の `id` で冪等処理することを推奨
- JetStream (永続化 / Ack / consumer group) は対象外

### MQTT Destination (#33)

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

1 回の配送試行ごとに接続 → `CONNECT` → `CONNACK` → `PUBLISH` →
(QoS 1 は `PUBACK`、QoS 0 は `PINGREQ`/`PINGRESP`) 確認 → `DISCONNECT` → 切断を行う。
送信 body は HTTP / NATS Destination と同じく「transform 済み payload snapshot があれば
それ、無ければ Event Envelope JSON」。topic は設定された concrete topic、`retain`
設定は PUBLISH の retain フラグへ反映する。HMAC / Bearer / HTTP ヘッダは付与しない
(MQTT 認証は `username` + `password` / `password_env` を CONNECT に載せる)。

- QoS 1 は `PUBACK`(packet id 一致)確認まで成功扱いにしない。QoS 0 は `PINGRESP`
  確認後に成功扱い(`Published`)。ただし QoS 0 は broker 層で at-most-once であり、
  確認後の broker 内部処理や subscriber への到達を保証しない
- 接続失敗・タイムアウト・プロトコルエラーは retry 対象(`[delivery]` の backoff /
  `max_attempts` に従う)
- `CONNACK` の認証・権限エラー(return code 4 / 5)は permanent error として即
  dead-letter にする。return code 1〜3 や接続断は retry 対象
- timeout は Destination の `timeout_ms`、省略時は `[delivery].timeout_ms`。接続・
  各送信・受信をこの残り時間で統一下限し、送信は都度残り予算を `send_timeout` に
  再設定する(#103)
- 送信タイムアウトは型付き `Timeout` / `Retryable` として retry 対象になる。エラー
  終了時は `linger {true, 0}` + 短い `send_timeout` の abortive close で未送信バッファ
  待ちの close ハングを避ける(成功時は graceful close)
- retry / `dead retry` は保存済み payload snapshot をそのまま再 publish する。QoS 1 の
  timeout・接続断・再送は重複を起こし得る(at-least-once)。Consumer は Envelope の
  `id` で冪等処理することを推奨する
- `retain = true` の場合、Broker が retained message を保存・新規 subscriber へ配信する
  かは接続先 Broker の仕様に従う。Vectum は retain フラグを付けるだけで、retained
  message の削除・TTL・保持期間は管理しない(必要なら空 payload を retain で publish する
  等、Broker の規則に従う)
- MQTT 5、QoS 2、persistent session、Will は対象外

`timeout_ms` を省略すると `[delivery].timeout_ms`（既定 10000）を使う。

## Event Transformation と配送 (#35)

`[routes.transform]` がある Event は、受理時に変換済みの outbound Envelope JSON を生成し、Delivery ごとに `deliveries.payload` へ保存する。Dispatcher はその snapshot をそのまま送信 body として使う(HTTP は POST body、NATS / MQTT は publish payload)。

- `deliveries.payload` が NULL の Delivery(transform なし / 既存 DB の旧行)は、保存済み Event から Envelope を組み立てる
- 同じ Delivery の retry / `dead retry` は保存済み payload を再送する。受理後に設定を変更・再起動しても、pending の Delivery の body は変わらない(snapshot 固定)
- `X-Event-Id` / `Idempotency-Key` は元 Event の ID のまま。Destination HMAC は変換後の body に対して計算する
- Envelope の `type` は transform の `type` で差し替えられ得る。`id` / `source` / `time` / `metadata` は変わらない
- 元 Event は `events` に変換前のまま保存され、replay や監査に使える
- 変換失敗・同一 destination への異なる変換結果の衝突は配送失敗ではない。Event 受理前に `422` で拒否され、Event / Delivery は作られないため retry や dead letter にはならない。詳細は [routing.md](./routing.md#event-transformation-35)

## Delivery 意味論

- 保証は **at-least-once**。exactly-once は提供しない
- HTTP Destination は `X-Event-Id`、NATS / MQTT Destination は Envelope の `id` で
  Consumer が冪等に処理することを推奨する
- タイムアウトしたリクエスト / publish は成功扱いにしない
- HTTP は 2xx のみ成功。3xx はリダイレクトせず失敗
- 接続失敗、DNS 失敗、TLS 失敗は retry 対象
- Core NATS は broker 側の永続化や Ack を持たない。NATS publish のリトライ・
  timeout は重複を起こし得る(at-least-once)が、NATS 障害で失われたメッセージを
  broker が保持することはない

## Retry

```toml
[delivery]
max_attempts = 8
initial_backoff_ms = 1000
max_backoff_ms = 60000
timeout_ms = 10000
jitter = true
concurrency = 8
```

| 条件 | 扱い |
| --- | --- |
| HTTP 2xx | success |
| NATS PONG 確認 / MQTT PUBACK・PINGRESP 確認 (`Published`) | success |
| HTTP 408 / 429 / 5xx | retry |
| timeout / connection error | retry |
| NATS / MQTT timeout・接続失敗・protocol error | retry |
| その他 HTTP 4xx / 3xx | fail（dead letter へ） |
| NATS 認証・権限エラー (`-ERR` permanent) / NATS `max_payload` 超過 / MQTT CONNACK 4・5 | fail（即 dead letter へ） |

Backoff は exponential + equal jitter。上限は `max_backoff_ms`(既定 60s)。

### Retry-After(#37)

retry 対象 (408 / 429 / 5xx) の応答に有効な `Retry-After` ヘッダがある場合、次回試行は **backoff / jitter を使わずサーバ指定の時刻** (`next_attempt_at = 現在時刻 + Retry-After`、jitter なし) に予約する。サーバが指定した時刻より早く retry することはない。優先順位は `Retry-After` > exponential backoff で、`max_attempts` の数え方と dead letter への遷移は変わらない。

- `Retry-After: <delta-seconds>` と HTTP-date の両形式に対応。HTTP-date は RFC 9110 の形式 (例: `Sun, 06 Nov 1994 08:49:37 GMT`) を inets でパースし、現在時刻からの待ち ms に換算する。過去の日時は 0 ms(即時)として扱う
- obsolete な RFC 850 形式 (2 桁年、例: `Sunday, 06-Nov-94 08:49:37 GMT`) と asctime 形式も受け付ける。RFC 850 の 2 桁年が現在より 50 年を超えて未来に見える場合は、RFC 9110 5.6.7 に従い同じ下 2 桁の直近過去年として解釈する
- 上限は `retry_after_max_ms` = 86_400_000 ms (24 時間)。これを超える有効値は 24h にクランプされ、クランプの事実は `last_error` の説明文に残る
- ヘッダなし・空/空白のみ・不正・形式不明 (malformed) は従来どおり exponential backoff + equal jitter にフォールバックする (FFI はクラッシュせず `None` を返す)
- httpc の透過リトライ (autoretry) は無効のまま (F1)。Retry-After の再送判断はすべて vectum のポリシー層に一元化されている

並列数は `concurrency`(既定 8)。dispatcher の空き枠は `concurrency - (active_workers + pending_spawns)` で計算し(負なら 0)、実行中ワーカーと spawn 予約を合わせて上限を超えないよう、空き枠分だけ SQLite から due Delivery を claim する(Destination 単位の Supervisor ではなく共有 worker pool)。

## Dead Letter

最大 retry 後も成功しない Delivery は `dead_letter` に移す。CLI で一覧、再試行、削除できる。自動再配送はしない。`vectum dead retry` は `attempts` を 0 に戻し、backoff サイクルを最初からやり直す。

## 状態

```text
pending → delivering → succeeded
                   ├→ retry_scheduled → pending
                   └→ dead_letter
```

起動時は `delivering` を `pending` に戻す。加えて実行中も dispatcher が定期的に滞留 `delivering` を掃す(reaper)。`updated_at` が「実効タイムアウトの最大値 ×2(最低 10 秒)」より古い delivering は `pending` に戻り、自動的に再配送される。実効タイムアウトは HTTP / NATS / MQTT の全 Destination の `timeout_ms`(未指定は `[delivery].timeout_ms`)の最大値を使う。ワーカーのクラッシュ等で失われた配送の検出手段。再開された数は `deliveries_reaped_total` メトリクスと `delivery_reaped` ログで観測できる。shutdown 中は reaper を実行せず、新たな stale の再開を行わない(#102)。

HTTP と NATS と MQTT の Destination は同じ Route に混在させて fan-out できる。配送試行は
Destination 種別に応じて `delivery.send` が HTTP POST / NATS PUB / MQTT PUBLISH を選ぶ。
