# vectum

> A lightweight, reliable, self-hosted event router built with Gleam and BEAM, designed for cloud, on-premise, and edge environments.

Gleam / BEAM で構築された、クラウド・オンプレミス・エッジ環境向けの軽量 self-hosted Event Router です。

外部システムから HTTP、NATS (Core NATS)、MQTT (3.1.1、QoS 0/1) でイベントを受信し、共通 Envelope に正規化したうえで、TOML で宣言したルーティングルールに従って複数の HTTP / NATS / MQTT Destination へ配送します。外部データベースは不要で、SQLite のみで At-least-once delivery、retry、dead-letter を提供します。

Amazon EventBridge の完全互換実装ではありません。Kafka / RabbitMQ / Camel の代替でもありません。小さな Webhook 集約やオンプレ連携には過剰だが、大規模バスはまだ早い、という用途向けです。

詳細仕様は [docs/](./docs/README.md) を参照してください。v0.1 の充足状況は [docs/spec-compliance.md](./docs/spec-compliance.md) です。

## 特徴 (v0.1)

- HTTP Ingress (`POST /events/:source`、厳密な `Content-Length` フレーミング、HTTP/1・HTTP/2 の重複 framing header 拒否、HTTP/2 reset stream isolation・leading-colon pseudo-header 対応)
- HTTP Destination (POST)
- NATS Source / Destination Adapter (Core NATS、subject 購読 / publish、再接続・再購読、#34)
- MQTT Source / Destination Adapter (MQTT 3.1.1、QoS 0/1、topic 購読 / publish、retain、再接続・再購読、#33)
- NATS / MQTT Destination の永続接続セッション(接続 identity ごとの多重化、再接続、hot reload / shutdown 連携、#107)
- JSON Event と共通 Envelope
- 宣言的ルーティング / フィールドフィルタ / fan-out（`[[routes.filters]]` の AND に加え、`[routes.condition]` で OR / ネスト条件を表現。range 比較は Int/Float のみ exact、filter path は非空 dotted path 検証）
- 宣言的 Event Transformation（`[routes.transform]` で rename / map / select / drop / set / event type mapping。元 Event は保持し、変換後 payload を Delivery ごとに保存）
- Event Envelope snapshot の永続化と配送時再利用、accept / source batching group commit(#108,#109)
- Exponential backoff + jitter による retry（有効な `Retry-After` はサーバ指定時刻で上書き）
- Dead letter と CLI からの再配送
- Basic Replay(保存済み Event の clone / 現行ルート再評価、`vectum events replay`、#32)
- SQLite 永続化 (外部 DB 不要)
- HMAC / Bearer Token 認証（Source の受信検証 / Destination への付与。併用時は AND）
- 自動 retention / 手動 prune (`vectum prune`、#30。手動 prune も 500 行バッチ、`--dry-run` は読み取り専用ストアで migrate / WAL 設定 / 新規 DB 作成も行わず件数のみ確認、checkpoint 済み DB は immutable で sidecar を作成せず、#106。`--json` / `--progress` 出力に対応、#111)
- SIGHUP による設定 Hot Reload(#40、RootSupervisor 配下の supervised reloader、ack 待ち・未登録/死亡/ack 前死亡時の 1 回再試行)
- `[log]` によるログレベル設定と有界キュー非同期ロギング(#110、emit 時の async 再確認、async→sync 切替時の 200ms 排水・Flush/queue_count ポーリングと順序維持、`log.lifecycle_info` による level 非依存の `config_reloaded`)
- 厳格な設定検証(RFC 7230 HTTP ヘッダ名、HTTP Destination URL の host/port(明示的な空 port 拒否)、フィルタ dotted path、正規化 broker 同一性に基づく MQTT 明示 client_id と 65535 bytes 上限、Unicode whitespace/制御文字拒否、timeout 上限、retention 上限)
- Storage RPC の 10 秒期限・使い捨てリレーによる遅延応答破棄と、claim 期限ベースの reaper
- CLI TSV 出力の可逆制御文字エスケープ
- HTTP Destination の keep-alive 接続再利用と SQLite 運用クエリの索引化
- NATS / MQTT Source の送信側バックプレッシャー(high=128 / low=64)、active/paused keepalive の絶対 deadline、MQTT pre-SUBACK aggregate buffering(per-frame 64 KiB + 合計 64 KiB body / 1024 frames、超過は protocol error)、線形時間の不正 UTF-8 `-ERR` sanitizer、resume 時の基準リセット、IPv6 literal broker URL(`inet6`)、Destination session の per-request send deadline(送信 timeout 時の abortive close / retryable 再接続)、graceful shutdown での source worker drain(start は accept guard 内で shutdown を再確認し、worker より先に起動する tracker が active_tasks を所有)
- Prometheus 互換メトリクス(バックグラウンド失敗カウンタと `retention_prune_in_flight` gauge を含む、#111)
- TOML 設定と CLI
- オフライン / 閉域網で運用可能
- SIGTERM / SIGINT での graceful shutdown(自動 prune などの非同期タスク・live NATS/MQTT source worker(start guard と worker より先の tracker が active_tasks を所有、Stop/drop ログ/終了を待つ)・destination session・非同期ログも drain)。SIGQUIT の通常 halt と SIGUSR1 の crash dump 付き halt(OTP 標準挙動)も維持

## 必要環境

- Gleam 1.18+
- Erlang/OTP 27+
- SQLite (開発時は Nix flake が提供)
- `mist` 6.0.3 は `vendor/mist` に vendored された local path 依存です(Apache-2.0 `LICENSE`、出所・ローカルパッチは `vendor/mist/NOTICE`; Docker build は `vendor/` を同梱)。

Nix を使う場合:

```sh
direnv allow   # または nix develop
gleam test
```

## クイックスタート

秘密情報なしで設定検証だけする場合:

```sh
gleam run -- validate --config examples/minimal.toml
```

HMAC 付きの例は `examples/router.toml` です (`.env.example` を参照し、`GITHUB_WEBHOOK_SECRET` / `AUDIT_HMAC_SECRET` を設定して validate します)。NATS Source / Destination の例は `examples/nats.toml`、MQTT Source / Destination の例は `examples/mqtt.toml`、Event Transformation の例は `examples/transform.toml`、コンテナ既定設定は `examples/docker.toml` で、いずれも秘密情報なしで validate できます。

```sh
gleam run -- validate --config examples/nats.toml
gleam run -- validate --config examples/mqtt.toml
gleam run -- validate --config examples/transform.toml
gleam run -- validate --config examples/docker.toml
```

```sh
cp examples/minimal.toml router.toml
gleam run -- run --config router.toml
```

別ターミナルからイベントを投入します (`minimal.toml` の source `internal` 宛)。

```sh
curl -i -X POST http://127.0.0.1:8080/events/internal \
  -H 'Content-Type: application/json' \
  -d '{"type":"deploy","repository":{"name":"backend"},"ref":"refs/heads/main"}'
```

永続化完了後に `202 Accepted` が返ります。

## CLI

バイナリ名はプロジェクト名に合わせて `vectum` です (仕様上の仮称 `router` は使いません)。

```sh
vectum run --config router.toml
vectum validate --config router.toml
vectum dead list --config router.toml
vectum dead retry <delivery-id> --config router.toml
vectum dead delete <delivery-id> --config router.toml
vectum status --config router.toml
vectum events list [--source S] [--type T] [--limit N] --config router.toml
vectum events show <event-id> --config router.toml
vectum events replay <event-id> --config router.toml
vectum deliveries list [--status S] [--destination D] [--limit N] --config router.toml
vectum deliveries show <delivery-id> --config router.toml
vectum prune [--dry-run] [--json] [--progress] --config router.toml
```

`dead retry` は対象の `dead_letter` Delivery を同じ Event ID のまま再試行し、`events replay` は保存済み Event を新しい Event ID で clone して現行ルートで再配送します(`events replay` は元の Event / Delivery を変更しません)。`vectum prune` は `--json`(1 行 JSON 出力)と `--progress`(ライブ実行の累計を stderr へ)にも対応します。詳細は [docs/cli.md](./docs/cli.md)。`prune --dry-run` は読み取り専用接続のみを使い migrate / WAL 設定 / 新規 DB 作成も行いません。TSV 出力の文字列フィールドは制御文字を可逆エスケープします(`\`→`\\`, tab→`\t`, LF→`\n`, CR→`\r`, その他 C0/DEL/C1→`\xNN`)。

開発中は `gleam run --` の後に同じサブコマンドを渡せます。

```sh
gleam run -- validate --config examples/router.toml
```

## 設定

標準ファイル名は `router.toml` です。完全な例は [examples/router.toml](./examples/router.toml) を参照してください。

```toml
[server]
host = "0.0.0.0"
port = 8080

[storage]
path = "./router.db"

[[sources]]
name = "github"
path = "/events/github"
type_from_header = "X-GitHub-Event"

[[destinations]]
name = "audit"
type = "http"
url = "http://127.0.0.1:9090/events"

[[routes]]
name = "github-push"
source = "github"
event = "push"
destinations = ["audit"]

# Event Transformation(任意コードなし)。変換例は examples/transform.toml を参照
[routes.transform]
rename."repository.name" = "repo"
set."routed_by" = "vectum"

[delivery]
max_attempts = 8
timeout_ms = 10000
initial_backoff_ms = 1000
max_backoff_ms = 60000
jitter = true

# 完了済みデータの保持日数(未設定 / 0 は無期限保持)
[retention]
succeeded_days = 7
dead_letter_days = 90
events_days = 30

# ログ(省略時は info / 同期 / queue_limit 1024)
[log]
level = "info"      # debug | info | warn | error
async = false       # true で有界キュー + supervised logger worker
queue_limit = 1024  # 1..65536
```

起動時に設定全体を検証し、不正があればプロセスを終了します。`[log]` は省略可能で、既定は従来どおり同期出力・`info` です。`async = true` ではキュー満杯時に drop-new とし、`log_dropped` でドロップ件数を通知します。`emit_async` は予約前後・送信前に async 設定を再確認し、`async` から同期への変更時は旧非同期キューを最大 200ms 排水(Flush barrier と `queue_count()==0` ポーリング)して順序を保ちます(producer が最終確認後 200ms 超停止する場合の順序逆転は既知の残差。さらに `try_reserve` 後 `process.send(Record)` 前に死亡すると所有者不明の予約が logger worker 再起動まで残り得るが、sync/configure/flush は 200ms 上限でブロックせず `flush` は False を返します)。設定検証では `hmac_header` / `type_from_header` を RFC 7230 の HTTP ヘッダ名に限定し、HMAC と Bearer の両有効時に `hmac_header = Authorization` を Source / Destination とも拒否、HTTP Destination URL の非空 host と明示的空 port 拒否・port 1〜65535、正規化 broker(scheme/host 小文字化・既定 port 補完・末尾 `/` 無視、mqtt/mqtts 区別)上の MQTT 明示 `client_id` 一意性、source path / broker URL / NATS subject / queue_group / MQTT topic / client_id の Unicode whitespace・制御文字拒否、MQTT username/password の 65535 UTF-8 bytes 上限、filter path の非空 dotted path、`timeout_ms` の 1〜4,294,967,295 上限、`[retention]` の 0〜100,000,000 日を検査します。エラー文言に secret 値は含めません。詳細は [docs/configuration.md](./docs/configuration.md) / [docs/observability.md](./docs/observability.md) を参照してください。

サーバー稼働中は SIGHUP で起動時の設定ファイルを再読み込みできます(#40)。新しい設定を完全に検証してから atomic に切り替え、不正な設定や変更不可設定(`server.host` / `server.port` / `storage.path`)の変更では旧設定を維持します。SIGHUP の reload は最大 1000ms ack を待ち、reloader が未登録・死亡中か ack 前に落ちた場合は 50ms 後に 1 回だけ再試行します(ack タイムアウトは再試行しません)。`[log]` の変更も成功した reload から適用されます(#110)。`config_reloaded` は publish → 新しい `[log]` 設定適用後に `log.lifecycle_info` で記録するため、レベルしきい値の影響を受けず旧/新レベルが warn/error でも info で出力されます(新設定の async/queue_limit/worker fallback/ドロップ会計/FIFO を共有し、async キュー満杯時は通常ログ同様 drop-new 対象)。詳細は [docs/configuration.md](./docs/configuration.md) / [docs/operations.md](./docs/operations.md) を参照してください。

> Source の `path` で受信パスを指定できます(未指定時は `/events/<name>`)。

NATS Adapter は `type = "nats"` で設定します。source の subject は wildcard (`*` / 最終 `>`)、destination の subject は concrete のみです。認証は `token_env` または `username` + `password_env` を推奨し、broker URL への credentials 埋め込みは拒否されます。

```toml
[[sources]]
name = "nats-events"
type = "nats"
broker = "nats://127.0.0.1:4222"
subject = "events.>"
type_from_json = "type"

[[destinations]]
name = "nats-out"
type = "nats"
broker = "nats://127.0.0.1:4222"
subject = "out.events"
```

NATS Adapter は Core NATS (JetStream なし) を対象とし、切断時は自動再接続・再購読します。IPv6 literal broker URL は `inet6` で接続し、server `-ERR` の不正 UTF-8 は線形時間 sanitizer(valid run を slice、連続不正バイトをまとめて `?`)で置換して分類します(1 MiB line でも安全)。NATS Source は受信メッセージを最大 32 件 / 4 MiB / 2 ms の batch で永続化し、NATS Destination は接続 identity ごとの永続 session で多重化して配送します(#107,#109)。Destination session の publish/PING 送信は per-request 残り deadline を socket send_timeout に使い、送信 timeout 時は該当 publish を `Timeout`、abortive close 後の残り pending を `connect: timeout` の retryable として backoff 再接続します。NATS 接続や worker の障害は HTTP Ingress / Dispatcher / Storage を止めず、`NatsManager` / `DestinationManager` が隔離して再起動します。NATS Destination の接続確立後の subject-scoped publish permission エラーは最古の未確認 publish のみ失敗させ session は継続し、handshake 認証失敗は failed_permanent、active 接続の接続レベル認証エラーは再接続で再試行されます。詳細は [docs/configuration.md](./docs/configuration.md) / [docs/ingress.md](./docs/ingress.md) / [docs/delivery.md](./docs/delivery.md) を参照してください。

MQTT Adapter は `type = "mqtt"` で外部 Broker (Mosquitto / EMQX 等) に接続します (MQTT 3.1.1、QoS 0/1 のみ。QoS 2 / MQTT 5 / MQTT プロトコルとしての persistent session (clean session=false) / Will は対象外。Vectum 側の宛先永続接続セッションは実装済み)。Source の topic は wildcard (`+` / 最終 `#`)、destination の topic は concrete のみで、認証は `username` + `password_env` を推奨し、broker URL への credentials 埋め込みは拒否されます。

```toml
[[sources]]
name = "mqtt-sensors"
type = "mqtt"
broker = "mqtt://127.0.0.1:1883"
topic = "sensors/+/telemetry"
qos = 1
type_from_json = "type"

[[destinations]]
name = "mqtt-out"
type = "mqtt"
broker = "mqtt://127.0.0.1:1883"
topic = "vectum/events"
qos = 1
retain = false
```

MQTT Source は切断時に自動再接続・再購読し、handshake 中は SUBACK 前の有効 PUBLISH を per-frame 64 KiB に加え aggregate 64 KiB(PUBLISH body 合計)・最大 1024 frame に制限してバッファし、SUBACK 後に 1 回の iolist 結合で順に replay します(aggregate 超過は `protocol: pre-SUBACK buffer too large`)。keepalive は絶対 deadline で管理します。MQTT の topic / client_id / username / password は 65535 UTF-8 bytes 以下です。Source の永続化は Store のみ必須で、Metrics actor 不在時は計測だけ省略して永続化/QoS 1 ACK を続けます。QoS 1 の PUBACK は永続化 (または恒久的な拒否の確定) 後に返します。受信した QoS 2 / 予約 QoS 3 の PUBLISH や、上限を超える非 PUBLISH フレームはプロトコルエラーとして切断・再接続します。Source metadata には `mqtt.topic` / `mqtt.qos` / `mqtt.retain` が入ります。MQTT Source も source batch で永続化します(#109)。clean session のため、Stop / ManagerDown / hot reload / shutdown / storage 利用不可 / persist 失敗で ACK しなかった QoS 1 PUBLISH や pending batch は失われ得て、broker による再配信は保証されません(at-most-once 的な既知の制限。graceful shutdown では最大 2 ms 分の pending が破棄されます)。graceful shutdown では live source worker を `active_tasks` として drain し、manager の次 ≤200ms tick の Stop 後に guarded drop ログを出して終了してから `shutdown_complete` に進みます。MQTT プロトコルとしての persistent session (clean session=false) は対象外です。MQTT Destination は接続 identity ごとの永続 session で配送し、QoS 1 で PUBACK、QoS 0 で PINGREQ/PINGRESP 確認後に成功扱いとし、認証・権限エラーは即 dead-letter、それ以外の接続/timeout は retry ポリシーに従います(#107)。Destination session の publish/PUBLISH+PINGREQ 送信も per-request 残り deadline を socket send_timeout に使い、送信 timeout 時は該当 publish を `Timeout`、abortive close 後の残り pending を `connect: timeout` の retryable にして backoff 再接続します。IPv6 literal broker URL は `inet6` で接続します。MQTT 接続や worker の障害は HTTP Ingress / Dispatcher / Storage / NATS Adapter を止めず、`MqttManager` / `DestinationManager` が隔離して再起動します。詳細は [docs/configuration.md](./docs/configuration.md) / [docs/ingress.md](./docs/ingress.md) / [docs/delivery.md](./docs/delivery.md) を参照してください。

## HTTP API

| Method | Path | 説明 |
| --- | --- | --- |
| `POST` | `/events/:source` (既定) / Source の `path` | イベント受信。永続化後に `202` |
| `GET` | `/health` | プロセス生存のみ(config/store/metrics を解決せず常に 200) |
| `GET` | `/ready` | shutdown フラグと live SQLite 応答のみ(metrics/config 不在でも Store 生存なら 200) |
| `GET` | `/metrics` | Prometheus テキスト(store/metrics が必要) |

起動準備中や shutdown 中は受付が `503` を返します(`/health` は常に 200、`/ready` は shutdown 中または DB 無応答で 503)。

受信時の `4xx`:

- `404` Unknown Source
- `400` Invalid JSON / Missing Event Type / Invalid Content-Length / Invalid Transfer-Encoding / 読み取り不能な body
- `401` HMAC / Bearer 検証失敗
- `411` Length Required(`Content-Length` 欠落)
- `413` Payload Size Exceeded(上限超過 / `chunked` を含む `Transfer-Encoding`)
- `415` Invalid Content-Type
- `422` Event Transformation 失敗 / 同一 Destination への異なる変換結果の衝突

HTTP POST は `Content-Length` が必須です。空・非数値・負数・0・カンマ区切りの複数値は `400 invalid content-length`、欠落は `411 length required`、上限超過や `chunked` を含む単一の `Transfer-Encoding` は `413 payload size exceeded`、`chunked` を含まない単一の `Transfer-Encoding` は `400 invalid transfer-encoding`、宣言長と実際の body の不一致(既にバッファ済みの余剰バイトを含む)や切り詰めは `400` で、500 にはなりません。重複した `Content-Length` / `Transfer-Encoding` ヘッダは vendored Mist 6.0.3 が解析段階で拒否します(大文字小文字非区別・等値/衝突を問わず、HTTP/1 は `400` + `connection: close` + `content-length: 0` で body/handler 未処理、HTTP/2 は `RST_STREAM PROTOCOL_ERROR` で stream 未作成・handler 未実行)。HTTP/2 はローカルで `RST_STREAM` を送った直近最大 256 stream ID への後続 `DATA` / `WINDOW_UPDATE` / `HEADERS` を無視して接続を維持し(`HEADERS` は HPACK context を維持するため decode、無視した `DATA` は接続 receive window 更新と connection `WINDOW_UPDATE` を処理し、stream 未作成・handler 未実行)、未 reset の未知 stream への `DATA` / `WINDOW_UPDATE` は protocol error で接続を閉じます。256 件から追い出された ID は未知 stream 扱いです。leading-colon pseudo-header(`:method` / `:scheme` / `:path` / `:authority`)も受理します。フレーミング段階のエラー応答は `connection: close` を付け、未読 body や遅延・pipelined な次リクエストを処理しません。

Destination へは共通 Envelope(transform 設定時は変換後 Envelope)を POST し、次のヘッダを付与します。

```http
X-Event-Id: <event-id>
Idempotency-Key: <event-id>
Content-Type: application/json
User-Agent: vectum/0.1.0
```

配送保証は **at-least-once** です。HTTP Destination の Consumer は `X-Event-Id`、NATS / MQTT Destination の Consumer は Envelope の `id` で重複排除できます。NATS / MQTT Destination は接続 identity ごとの永続 session で多重化し、成功は NATS PING/PONG barrier、MQTT QoS 1 PUBACK / QoS 0 PINGREQ/PINGRESP barrier で確認します。publish と `PING` / `PUBLISH` + `PINGREQ` 送信は per-request 残り deadline を socket `send_timeout` に使い、送信 timeout 時は該当 publish を `Timeout`、abortive close 後の残り pending を `connect: timeout` の retryable にして backoff 再接続します。再接続中・timeout・protocol error は retry、handshake 認証エラーや server の `max_payload` 超過・MQTT CONNACK 4/5 は即 dead-letter です(NATS 接続確立後の subject-scoped publish permission `-ERR` は最古の未確認 publish のみ即 dead-letter、その他の active `-ERR` は retry)。Core NATS 自体は永続化・Ack を持たないため、NATS Destination の配送は Vectum の受理・再試行で保証し、retry や timeout により重複が起こり得ます。MQTT QoS 1 の retry も重複し得る at-least-once、QoS 0 は broker 層で at-most-once で、retained message の扱いは接続先 Broker に従います。at-least-once は SQLite に永続化された受理済み Event / Delivery の配送に適用され、timeout・再送・reaper による再配送の重複は想定内です(MQTT Source の clean-session 取り込み制限は上記のとおり)。Basic Replay は新しい Event ID を作る非冪等な操作で、実行のたびに追加の Delivery を作るため、繰り返すと重複配送になり得ます(replay 元は metadata の `replayed_from` で追跡できます)。

## 開発

```sh
gleam test                 # 全テスト
gleam test -- --target-logs  # (gleeunit)
gleam format --check src test   # src/test only; vendor/mist excluded
gleam build
```

コア (Event / Filter / Route / Config / HMAC / Retry / Storage) は HTTP や OTP に依存しない純関数・永続化層としてテストします。Ingress / Dispatcher はスタブ HTTP クライアントで検証し、NATS Adapter は `test/nats_ffi.erl` のローカル fake NATS server (ephemeral port)、MQTT Adapter は `test/mqtt_ffi.erl` のローカル fake MQTT 3.1.1 broker (ephemeral port、auth/timeout/no-PUBACK/断片化フレーム制御つき) とローカル HTTP sink で reconnect / resubscribe / publish / QoS / retain / 障害隔離までテストします(外部 broker 不要)。NATS `tls://` / MQTT `mqtts://` は `test/tls_proxy_ffi.erl` のテスト用 TLS 終端プロキシとテスト CA の一時注入により、信頼できない証明書の拒否・trusted CA の正常系・ホスト名不一致の拒否までテストします(本番の CA 検証設定は変更しません)。HTTP のフレーミングは HTTP/1 raw wire テストと HTTP/2 prior-knowledge raw wire テスト(`http_ffi:send_h2_request/3` と必須の空 client `SETTINGS` を preface 後に送る fixture)で重複 `Content-Length` / `Transfer-Encoding` の拒否を確認します。HTTP/2 はさらに `http_ffi:send_h2_reset_then_valid_request/5` で reset 済み stream の後続 `DATA` / `WINDOW_UPDATE` 無視と同一接続上の有効 POST(`DATA` body)受理を、`http_ffi:send_h2_data_on_stream/3` で未知 stream への `DATA` の接続エラーを検証し、HTTP/2 Stream body reader は `ingress.read_stream_body` seam の単体テストでも検証します。

## コンテナ

イメージ既定の設定は `examples/docker.toml` で、SQLite は `/data/router.db` に書きます。独自設定を載せる場合も `storage.path` を `/data` 配下にしてください。既定の Destination は動作確認用プレースホルダのため、上書きしない限り配送は失敗します。コンテナを公開する場合は Source への認証設定(HMAC または Bearer Token)が必須です。

```sh
docker build -t vectum:0.1.0 .
docker run --rm -p 8080:8080 \
  -v vectum-data:/data \
  vectum:0.1.0
```

イメージは非 root の uid 10001 (`vectum` ユーザー) で起動するため、ホストディレクトリの bind mount (`-v ./data:/data`) は所有権が合わず書き込みに失敗することがあります。`-v vectum-data:/data` のような名前付きボリュームを使うか、bind mount を使う場合は所有権を揃えてください(`chown 10001` するか `--user` で起動)。

設定を上書きする場合:

```sh
docker run --rm -p 8080:8080 \
  -e VECTUM_CONFIG=/config/router.toml \
  -v ./router.toml:/config/router.toml:ro \
  -v vectum-data:/data \
  vectum:0.1.0
```

## v0.1 での実装判断

名称、ライブラリ、Worker 粒度などの固定事項は [docs/decisions.md](./docs/decisions.md) にあります。

## ライセンス

Apache-2.0
