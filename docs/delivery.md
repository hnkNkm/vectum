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

HTTP Destination の配送は inets httpc の既定プロファイル経由で、接続を keep-alive で再利用する(#101)。既定プロファイルには初回のみ `{ipfamily, inet6fb4}` と `{max_sessions, 16}` を設定し、per-request の `socket_opts` は渡さない(per-request `socket_opts` があると httpc が persistent connection を無効化して `Connection: close` を送るため)。`max_sessions=16` は dispatcher の既定並列度 8 を賄う。HTTP サーバが `Connection: close` を返す場合は従来どおりリクエストごとに新規接続になる。`autoretry=0`、`autoredirect=false`、タイムアウト、`Retry-After` パース、HTTPS の証明書/ホスト名検証は per-request のまま変更しない。接続の再利用は同一 HTTP/1.1 ホスト(スキーム・ホスト・ポート)単位で行われる。`public_key:cacerts_get()` は try/catch で保護し、OS CA ストアが欠落・取得不能な場合は空リスト `[]` にフォールバックして通常の `FailedToConnect`(retry 対象)にする。`verify_peer` とホスト名検証は有効のまま維持し、配送ワーカーを panic させない。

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

NATS Destination は永続接続 session で配送する(#107)。接続 identity は
`protocol + broker + credentials` を SHA-256 でハッシュ化した不透明 key で管理し、
subject / timeout は per-request として同じ session 上で多重化する。credentials は
key・ログ・診断に出力しない。送信 body は HTTP Destination と同じく
「transform 済み payload snapshot があればそれ、無ければ保存済み Envelope JSON」で、
subject は設定された concrete subject。HMAC / Bearer / HTTP ヘッダは付与しない
(NATS 認証は `TOKEN` / `USER`/`PASS` で CONNECT に載せる)。one-shot の
`delivery.send` API はテスト・互換用に残るが、production の Dispatcher は
`destination_connections.send` を使う。

- publish は `PUB <subject> <bytes>` の直後に `PING` を送り、FIFO の PONG と対応付ける。
  PONG 確認まで成功したら `Published`(配送成功扱い)。ただし Core NATS は
  subscriber が存在しなくても PUB を受理するため、「PONG が返った = 誰かが処理した」
  ではない。Vectum の配信保証は受理 Event の再試行までを含む at-least-once で、
  NATS 側の永続化・Ack はない
- session は最大 256 pending を多重化し、超過時は queue full として即 retryable。
  各 request は絶対 deadline を持ち、期限切れは `TimedOut` として扱う。deadline を
  超えた後に遅れて届く PONG を別 request へ誤対応付けせず、socket を閉じて再接続する
  (他の未確認 request は retryable)
- keepalive PING を 15 秒間隔で送り、PONG が 10 秒以内に返らなければ切断・再接続する。
  server からの PING には PONG を返す
- 接続失敗・タイムアウト・プロトコルエラー・session の再接続中(gap)は retry 対象
  (`[delivery]` の backoff / `max_attempts` に従う)。session は 500ms〜5000ms の
  capped backoff で再接続し、backoff 中の新規 request は即 retryable、ハンドシェイク
  中の request は deadline まで待機する
- server の `-ERR` は最古の未確認 publish へ帰属し、active 接続の retryable `-ERR` では切断により残りの pending も retryable になる。handshake の認証失敗は
  `failed_permanent` 状態になり、設定/key 変更または再作成まで新規 request を permanent
  として拒否する。接続確立後の subject-scoped publish permission `-ERR`(`permission` と
  `publish` を含む)は最古の未確認 publish だけを permanent error として即 dead-letter にし、
  session/socket は active のまま他 subject の publish を継続できる(該当 publish の
  inflight barrier は残し後続 publish の PONG と誤対応付けしない)。active 接続中の
  接続レベル認証エラーなどその他の `-ERR` は retryable として切断・backoff 再接続し、
  資格情報が拒否され続ければ次の handshake で failed_permanent になる。server が接続を
  閉じた場合は通常の backoff 再接続・retry。publish body が server の `max_payload` を
  超える場合は再試行しても回復しない permanent error として即 dead-letter にする
- broker URL の IPv6 literal host は `inet6` で接続する。server `-ERR` の不正 UTF-8 バイトは線形時間 sanitizer(valid run を slice、連続不正バイトをまとめて `?`、1 MiB line でも安全)で `?` に置換して分類しパーサを落とさない
- プロトコルの control line は 1,048,576 bytes(`MAX_LINE_BYTES`、CRLF を除く)以下。CRLF が既にバッファ
  済みでも分割受信でも同じ上限を適用し、ちょうど MAX の行は `\r` と `\n` が別到着して `\r` が
  MAX+1 byte 目で一時待機していても受理する。MAX を超える行は `protocol: control line too long` として
  該当 publish を retryable 失敗にし再接続する(one-shot publish も retryable エラー)
- timeout は Destination の `timeout_ms`、省略時は `[delivery].timeout_ms`(設定可能範囲 1..4,294,967,295)。接続確立・
  ハンドシェイクは session が背景で行い、各 publish は deadline までに PONG が確認
  できなければ `TimedOut` になる。publish と barrier の `PING` 送信はこの deadline の残り予算を socket `send_timeout` として都度使い(固定 5000ms にしない)、送信タイムアウト時は該当 publish を `Timeout`、部分フレームの可能性があるため abortive close し、残りの pending を `connect: timeout` の retryable にして backoff 再接続する。成功した送信は通常の 5000ms `send_timeout` に戻す。late reply は呼び出し元の alias 解除で破棄される。受信タイムアウトは OTP の最大 4,294,967,295ms に clamp する。エラー
  終了時は abortive close で未送信バッファ待ちの close ハングを避ける
- retry / `dead retry` は保存済み payload snapshot をそのまま再 publish する。
  PONG 未確認のまま切断・タイムアウトした publish は再送され得る(at-least-once)。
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

MQTT Destination は永続接続 session で配送する(#107)。接続 identity は
`protocol + broker + credentials + client_id 指定有無/値 + keepalive` を SHA-256 で
ハッシュ化した不透明 key で管理し、topic / QoS / retain / timeout は per-request として
同じ session 上で多重化する。credentials は key・ログ・診断に出力しない。送信 body は
HTTP / NATS Destination と同じく「transform 済み payload snapshot があればそれ、
無ければ保存済み Envelope JSON」。topic は設定された concrete topic、`retain` 設定は
PUBLISH の retain フラグへ反映する。HMAC / Bearer / HTTP ヘッダは付与しない
(MQTT 認証は `username` + `password` / `password_env` を CONNECT に載せる)。one-shot の
`delivery.send` API はテスト・互換用に残るが、production の Dispatcher は
`destination_connections.send` を使う。

- session は clean session の CONNECT で接続し、`client_id` は設定値を使う。未指定時は
  session ごとに 1 回 `vectum-dst-*` を生成し、再接続でも同じ ID を維持する
- `CONNACK` の認証・権限エラー(return code 4 / 5)は permanent error として即
  dead-letter にし、session は `failed_permanent` 状態になる。return code 1〜3 や接続断は
  retry 対象。その他の return code や malformed CONNACK も retry 対象
- QoS 1 は 1..65535 の一意 packet id を `PUBACK`(packet id 一致)まで保持し、確認まで
  成功扱いにしない。session は最大 256 pending を多重化し、超過時は queue full として
  即 retryable。切断時は未確認 request を retryable にする
- QoS 0 は `PUBLISH` の直後に `PINGREQ` を送り、`PINGRESP` を barrier として成功扱いに
  する(`Published`)。ただし QoS 0 は broker 層で at-most-once であり、確認後の broker
  内部処理や subscriber への到達を保証しない
- keepalive 間隔(既定 60 秒)で idle 時に `PINGREQ` を送り、`PINGRESP` が返らなければ
  再接続する(PONG timeout は `max(1 秒, keepalive 秒)`)。publish 送信でも idle timer は
  リセットされる
- 接続失敗・タイムアウト・プロトコルエラー・session の再接続中(gap)は retry 対象
  (`[delivery]` の backoff / `max_attempts` に従う)。session は 500ms〜5000ms の
  capped backoff で再接続し、backoff 中の新規 request は即 retryable、ハンドシェイク
  中の request は deadline まで待機する
- timeout は Destination の `timeout_ms`、省略時は `[delivery].timeout_ms`(設定可能範囲 1..4,294,967,295)。各 publish は
  deadline までに PUBACK / PINGRESP が確認できなければ `TimedOut` になり、期限切れ後に
  遅れて届いた確認を成功扱いにしない(接続を閉じて再接続し、他の未確認は retryable)。QoS 1 `PUBLISH` と QoS 0 の `PUBLISH` + `PINGREQ` 送信は per-request deadline の残り予算を socket `send_timeout` として都度使い(固定 5000ms にしない)、送信タイムアウト時は該当 publish を `Timeout`、abortive close で部分フレームを破棄し、残りの pending を `connect: timeout` の retryable にして backoff 再接続する。成功時は通常 5000ms `send_timeout` に戻す。受信タイムアウトは OTP 最大 4,294,967,295ms に clamp する
- MQTT の topic / client_id / username / password は UTF-8 で 65535 bytes 以下。超過は設定検証または FFI 送信前チェックで拒否し、秘密値はエラーに含めない。broker URL の IPv6 literal host は `inet6` で接続する
- retry / `dead retry` は保存済み payload snapshot をそのまま再 publish する。QoS 1 の
  timeout・接続断・再送は重複を起こし得る(at-least-once)。Consumer は Envelope の
  `id` で冪等処理することを推奨する
- `retain = true` の場合、Broker が retained message を保存・新規 subscriber へ配信する
  かは接続先 Broker の仕様に従う。Vectum は retain フラグを付けるだけで、retained
  message の削除・TTL・保持期間は管理しない(必要なら空 payload を retain で publish する
  等、Broker の規則に従う)
- QoS 2 は設定エラーかつ session へ投入せず permanent 拒否。MQTT 5 /
  MQTT プロトコルとしての persistent session (clean session=false) / Will は対象外

`timeout_ms` を省略すると `[delivery].timeout_ms`（既定 10000）を使う。

### 永続接続 session の管理 (#107)

- `DestinationManager` は RootSupervisor 配下で Dispatcher より先に起動する supervised actor。起動時に live config から NATS / MQTT destination の接続 identity ごとの desired session を起動し、`key -> Pid` の不変 map を persistent_term に公開してから返る。以降は 200ms 間隔で live config と照合する。
- 追加された identity は session を起動し、削除・identity 変更は active map から即除外して旧 session へ retire を送る。subject / topic / QoS / retain / timeout の変更は接続 key に含まれないため再接続しない。broker / auth / MQTT client_id / keepalive の変更は新しい session を起動して旧 session を retire する。
- retire された session は新規 request を retryable で拒否しつつ、受付済み・in-flight の完了を deadline まで待つ。retire grace は旧・新 config の実効タイムアウト最大値(最低 1ms、最大 30 秒)で、経過後は kill して socket を閉じる。manager が session を active map から外すため、新しい caller は retryable になる。
- session が死亡した場合、manager は map から外し、250ms〜5000ms の capped backoff で再起動する。gap 中の caller は即 retryable。session は manager の DOWN を監視し、owner DOWN で socket を閉じて終了する。manager が RootSupervisor により再起動された場合も新 manager が再照合し、旧 session は owner DOWN で終了する。
- shutdown 開始時(`shutdown_started`)は session を閉じない。drain 完了後の post-drain hook から manager へ残り猶予を渡して active + retiring の全 session を stop し、猶予超過分は kill する。session map は即時クリアされる。
- 観測用に `destination_session_started` / `destination_session_stopped` / `destination_session_exited` / `destination_session_restarting` / `destination_session_start_failed` ログを出す。フィールドは `protocol` / `broker` / `key` と理由・失敗回数・delay で、`key` は SHA-256 の不透明ハッシュ。credentials は含まれない。
- `DestinationManager` の `session_pids` と shutdown hook RPC は使い捨てリレー(`rpc.gleam`)経由で待ち、タイムアウト時の遅延応答を呼び出し側メールボックスに残さない。shutdown hook は残り猶予を渡して停止を待ち、失敗時は `destination_connections.shutdown_sessions(0)` にフォールバックする。

### MQTT Source の handshake / keepalive

MQTT Source の handshake(CONNECT / CONNACK / SUBSCRIBE)では SUBACK 前に届いた有効な PUBLISH を per-frame 64 KiB(`HANDSHAKE_FRAME_LIMIT`)に加え aggregate で PUBLISH body 合計 64 KiB・最大 1024 frame に制限して順にバッファし、SUBACK 後に元の順序で active parser へ 1 回の iolist 結合で replay する(MQTT 3.1.1 が許す retained / queued 配信)。aggregate 上限超過は `protocol: pre-SUBACK buffer too large`、不正な pre-SUBACK frame や per-frame 64 KiB 超 frame は handshake error(`protocol: frame too large` 等)として切断・再接続する。active / paused の keepalive は絶対 deadline で管理し、連続受信や queued ACK で `PINGREQ` 送信・PONG timeout が遅延しない。pause 中も `PINGREQ` を送り、resume 時に待機中 `PINGREQ` の基準時刻を現在時刻へリセットする。NATS Source も pause からの resume で待機中 PING の基準時刻を更新する。詳細は [ingress.md](./ingress.md)。

## Event Transformation と配送 (#35)

`[routes.transform]` がある Event は、受理時に変換済みの outbound Envelope JSON を生成し、Delivery ごとに `deliveries.payload` へ保存する。Dispatcher はその snapshot をそのまま送信 body として使う(HTTP は POST body、NATS / MQTT は publish payload)。

- `deliveries.payload` が NULL の Delivery(transform なし / 既存 DB の旧行)は、新規 row では保存済み `events.envelope` をそのまま使い、legacy row では保存済み Event から Envelope を組み立てる(`storage.get_event_body` / `call_get_event_body`、#108)
- `deliveries.payload` がある配送は自己完結した snapshot であり、Event row の読み出し・解析を一切行わず、Event row が欠損・破損していても配送を継続する
- 新規 row では `events.envelope` snapshot が配送の正となる。payload/metadata 列が後から破損しても保存済み Envelope で配送を継続する。保存済み Envelope が非 JSON の場合はその文字列をそのまま送り、列の型として decode できない場合は `EventUnavailable` として retry 対象にする。legacy row(`envelope IS NULL`)は従来どおり payload/metadata を parse し、破損時は `EventCorrupt` で retry/dead にする
- 同じ Delivery の retry / `dead retry` は保存済み payload を再送する。受理後に設定を変更・再起動しても、pending の Delivery の body は変わらない(snapshot 固定)
- `X-Event-Id` / `Idempotency-Key` は元 Event の ID のまま。Destination HMAC は変換後の body に対して計算する
- Envelope の `type` は transform の `type` で差し替えられ得る。`id` / `source` / `time` / `metadata` は変わらない
- 元 Event は `events` に変換前のまま保存され、replay や監査に使える
- 変換失敗・同一 destination への異なる変換結果の衝突は配送失敗ではない。Event 受理前に `422` で拒否され、Event / Delivery は作られないため retry や dead letter にはならない。詳細は [routing.md](./routing.md#event-transformation-35)

## Delivery 意味論

- 保証は **at-least-once**。exactly-once は提供しない。at-least-once は SQLite に永続化された受理済み Event / Delivery の配送に適用され、timeout・再送・reaper による pending 戻し等による重複は想定内(すべての重複がバグではない)
- MQTT Source は clean session のため、Stop / ManagerDown / hot reload / shutdown / storage 利用不可 / persist 失敗で ACK しなかった QoS 1 PUBLISH や pending batch は失われ得る(at-most-once 的な既知の制限)。MQTT プロトコルとしての persistent session (clean session=false) は対象外。受理後の配送は at-least-once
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
| NATS / MQTT timeout・接続失敗・protocol error・session 再接続中/gap・queue full・retire 中 | retry |
| NATS `-ERR` の恒久的でないエラー(active 接続の接続レベル認証エラー含む) / MQTT CONNACK 1〜3 | retry |
| その他 HTTP 4xx / 3xx | fail（dead letter へ） |
| NATS handshake 認証失敗 / subject-scoped publish permission `-ERR`(最古の未確認 publish のみ) / NATS `max_payload` 超過 / MQTT CONNACK 4・5 / MQTT QoS 2 | fail（即 dead letter へ） |

Backoff は exponential + equal jitter。上限は `max_backoff_ms`(既定 60s)。

### Retry-After(#37)

retry 対象 (408 / 429 / 5xx) の応答に有効な `Retry-After` ヘッダがある場合、次回試行は **backoff / jitter を使わずサーバ指定の時刻** (`next_attempt_at = 現在時刻 + Retry-After`、jitter なし) に予約する。サーバが指定した時刻より早く retry することはない。優先順位は `Retry-After` > exponential backoff で、`max_attempts` の数え方と dead letter への遷移は変わらない。

- `Retry-After: <delta-seconds>` と HTTP-date の両形式に対応。HTTP-date は RFC 9110 の形式 (例: `Sun, 06 Nov 1994 08:49:37 GMT`) を inets でパースし、現在時刻からの待ち ms に換算する。過去の日時は 0 ms(即時)として扱う
- obsolete な RFC 850 形式 (2 桁年、例: `Sunday, 06-Nov-94 08:49:37 GMT`) と asctime 形式も受け付ける。RFC 850 の 2 桁年が現在より 50 年を超えて未来に見える場合は、RFC 9110 5.6.7 に従い同じ下 2 桁の直近過去年として解釈する
- 上限は `retry_after_max_ms` = 86_400_000 ms (24 時間)。これを超える有効値は 24h にクランプされ、クランプの事実は `last_error` の説明文に残る
- ヘッダなし・空/空白のみ・不正・形式不明 (malformed) は従来どおり exponential backoff + equal jitter にフォールバックする (FFI はクラッシュせず `None` を返す)。HTTP レスポンスのヘッダ名照合は ASCII 大小文字非区別で、不正 UTF-8 / 不正名のヘッダは無視して `Retry-After` 走査を継続する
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

起動時は `delivering` を `pending` に戻す(`claim_deadline_ms` も NULL にする)。加えて実行中も dispatcher が定期的に滞留 `delivering` を掃す(reaper)。通常の claim は claim 時に宛先ごとの `claim_deadline_ms = now_ms + max(実効タイムアウト, 0) + 2 * storage.call_timeout_ms (10,000) + 1,000ms`(body 取得と mark の storage RPC 2 回分 + 余裕)を保存し、reaper は `claim_deadline_ms <= now_ms` の行を `pending` に戻して自動的に再配送する(#106)。これにより速い Destination の行が遅い Destination の timeout に引きずられず、健全な遅い worker や hot reload による timeout 短縮で live claim が早く reap されない。`claim_deadline_ms` が NULL の legacy 行(旧 DB / legacy claim API)だけ、自身の Destination の実効タイムアウトについて `now - updated_at >= max(2 * 実効タイムアウト, 10_000)` を満たすと `pending` に戻す。現在の config に存在しない Destination(hot reload で削除済み等)の新規 claim は現行 config の最大実効タイムアウトを使った保守的な期限を使い、legacy NULL 行のフォールバックは `stale_after_ms(config)`(全 Destination の実効タイムアウト最大値×2、最低 10 秒)を使う。recover / mark_success / mark_retry / mark_dead / `retry_dead` / reaper は `claim_deadline_ms` を NULL に戻す。config は tick ごとに live snapshot を読むため、timeout 変更は次の claim から、legacy 行の判定は次の reaper から反映される。ワーカーのクラッシュ等で失われた配送の検出手段。再開された数は `deliveries_reaped_total` メトリクスと `delivery_reaped` ログ(`count` / `cutoff_ms`、`cutoff_ms` はフォールバック閾値の cutoff)で観測できる。reaper 間隔(10 秒)、shutdown 中の抑止、claim token fencing は従来どおり(#102)。reap による再配送は at-least-once の重複を起こし得るが、Consumer が Envelope の `id` で冪等処理する前提。

HTTP と NATS と MQTT の Destination は同じ Route に混在させて fan-out できる。production の
配送試行は `destination_connections.send` が HTTP POST(既存 httpc keep-alive) / NATS PUB /
MQTT PUBLISH(永続 session)を選ぶ。`delivery.send` の one-shot NATS / MQTT API はテスト・
互換用に残る。
