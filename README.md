# vectum

> A lightweight, reliable, self-hosted event router built with Gleam and BEAM, designed for cloud, on-premise, and edge environments.

Gleam / BEAM で構築された、クラウド・オンプレミス・エッジ環境向けの軽量 self-hosted Event Router です。

外部システムから HTTP、NATS (Core NATS)、MQTT (3.1.1、QoS 0/1) でイベントを受信し、共通 Envelope に正規化したうえで、TOML で宣言したルーティングルールに従って複数の HTTP / NATS / MQTT Destination へ配送します。外部データベースは不要で、SQLite のみで At-least-once delivery、retry、dead-letter を提供します。

Amazon EventBridge の完全互換実装ではありません。Kafka / RabbitMQ / Camel の代替でもありません。小さな Webhook 集約やオンプレ連携には過剰だが、大規模バスはまだ早い、という用途向けです。

詳細仕様は [docs/](./docs/README.md) を参照してください。v0.1 の充足状況は [docs/spec-compliance.md](./docs/spec-compliance.md) です。

## 特徴 (v0.1)

- HTTP Ingress (`POST /events/:source`)
- HTTP Destination (POST)
- NATS Source / Destination Adapter (Core NATS、subject 購読 / publish、再接続・再購読、#34)
- MQTT Source / Destination Adapter (MQTT 3.1.1、QoS 0/1、topic 購読 / publish、retain、再接続・再購読、#33)
- NATS / MQTT Destination の永続接続セッション(接続 identity ごとの多重化、再接続、hot reload / shutdown 連携、#107)
- JSON Event と共通 Envelope
- 宣言的ルーティング / フィールドフィルタ / fan-out（`[[routes.filters]]` の AND に加え、`[routes.condition]` で OR / ネスト条件を表現）
- 宣言的 Event Transformation（`[routes.transform]` で rename / map / select / drop / set / event type mapping。元 Event は保持し、変換後 payload を Delivery ごとに保存）
- Event Envelope snapshot の永続化と配送時再利用、accept / source batching group commit(#108,#109)
- Exponential backoff + jitter による retry（有効な `Retry-After` はサーバ指定時刻で上書き）
- Dead letter と CLI からの再配送
- Basic Replay(保存済み Event の clone / 現行ルート再評価、`vectum events replay`、#32)
- SQLite 永続化 (外部 DB 不要)
- HMAC / Bearer Token 認証（Source の受信検証 / Destination への付与。併用時は AND）
- 自動 retention / 手動 prune (`vectum prune`、#30。手動 prune も 500 行バッチ、`--dry-run` は書き込みロックを取らず件数のみ確認、#106。`--json` / `--progress` 出力に対応、#111)
- SIGHUP による設定 Hot Reload(#40、RootSupervisor 配下の supervised reloader)
- `[log]` によるログレベル設定と有界キュー非同期ロギング(#110)
- HTTP Destination の keep-alive 接続再利用と SQLite 運用クエリの索引化
- NATS / MQTT Source の送信側バックプレッシャー(high=128 / low=64)とソケット送信タイムアウト
- Prometheus 互換メトリクス(バックグラウンド失敗カウンタと `retention_prune_in_flight` gauge を含む、#111)
- TOML 設定と CLI
- オフライン / 閉域網で運用可能
- SIGTERM / SIGINT での graceful shutdown(自動 prune などの非同期タスク・destination session・非同期ログも drain)

## 必要環境

- Gleam 1.18+
- Erlang/OTP 27+
- SQLite (開発時は Nix flake が提供)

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

`dead retry` は対象の `dead_letter` Delivery を同じ Event ID のまま再試行し、`events replay` は保存済み Event を新しい Event ID で clone して現行ルートで再配送します(`events replay` は元の Event / Delivery を変更しません)。`vectum prune` は `--json`(1 行 JSON 出力)と `--progress`(ライブ実行の累計を stderr へ)にも対応します。詳細は [docs/cli.md](./docs/cli.md)。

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

起動時に設定全体を検証し、不正があればプロセスを終了します。`[log]` は省略可能で、既定は従来どおり同期出力・`info` です。`async = true` ではキュー満杯時に drop-new とし、`log_dropped` でドロップ件数を通知します。詳細は [docs/configuration.md](./docs/configuration.md) / [docs/observability.md](./docs/observability.md) を参照してください。

サーバー稼働中は SIGHUP で起動時の設定ファイルを再読み込みできます(#40)。新しい設定を完全に検証してから atomic に切り替え、不正な設定や変更不可設定(`server.host` / `server.port` / `storage.path`)の変更では旧設定を維持します。`[log]` の変更も成功した reload から適用されます(#110)。詳細は [docs/configuration.md](./docs/configuration.md) / [docs/operations.md](./docs/operations.md) を参照してください。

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

NATS Adapter は Core NATS (JetStream なし) を対象とし、切断時は自動再接続・再購読します。NATS Source は受信メッセージを最大 32 件 / 4 MiB / 2 ms の batch で永続化し、NATS Destination は接続 identity ごとの永続 session で多重化して配送します(#107,#109)。NATS 接続や worker の障害は HTTP Ingress / Dispatcher / Storage を止めず、`NatsManager` / `DestinationManager` が隔離して再起動します。詳細は [docs/configuration.md](./docs/configuration.md) / [docs/ingress.md](./docs/ingress.md) / [docs/delivery.md](./docs/delivery.md) を参照してください。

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

MQTT Source は切断時に自動再接続・再購読し、QoS 1 の PUBACK は永続化 (または恒久的な拒否の確定) 後に返します。受信した QoS 2 / 予約 QoS 3 の PUBLISH や、上限を超える非 PUBLISH フレームはプロトコルエラーとして切断・再接続します。Source metadata には `mqtt.topic` / `mqtt.qos` / `mqtt.retain` が入ります。MQTT Source も source batch で永続化します(#109)。MQTT Destination は接続 identity ごとの永続 session で配送し、QoS 1 で PUBACK、QoS 0 で PINGREQ/PINGRESP 確認後に成功扱いとし、認証・権限エラーは即 dead-letter、それ以外の接続/timeout は retry ポリシーに従います(#107)。MQTT 接続や worker の障害は HTTP Ingress / Dispatcher / Storage / NATS Adapter を止めず、`MqttManager` / `DestinationManager` が隔離して再起動します。詳細は [docs/configuration.md](./docs/configuration.md) / [docs/ingress.md](./docs/ingress.md) / [docs/delivery.md](./docs/delivery.md) を参照してください。

## HTTP API

| Method | Path | 説明 |
| --- | --- | --- |
| `POST` | `/events/:source` (既定) / Source の `path` | イベント受信。永続化後に `202` |
| `GET` | `/health` | プロセス生存 |
| `GET` | `/ready` | SQLite に到達できること |
| `GET` | `/metrics` | Prometheus テキスト |

起動準備中や shutdown 中は受付が `503` を返します。

受信時の `4xx`:

- `404` Unknown Source
- `400` Invalid JSON / Missing Event Type
- `401` HMAC / Bearer 検証失敗
- `413` Payload Size Exceeded
- `415` Invalid Content-Type
- `422` Event Transformation 失敗 / 同一 Destination への異なる変換結果の衝突

Destination へは共通 Envelope(transform 設定時は変換後 Envelope)を POST し、次のヘッダを付与します。

```http
X-Event-Id: <event-id>
Idempotency-Key: <event-id>
Content-Type: application/json
User-Agent: vectum/0.1.0
```

配送保証は **at-least-once** です。HTTP Destination の Consumer は `X-Event-Id`、NATS / MQTT Destination の Consumer は Envelope の `id` で重複排除できます。NATS / MQTT Destination は接続 identity ごとの永続 session で多重化し、成功は NATS PING/PONG barrier、MQTT QoS 1 PUBACK / QoS 0 PINGREQ/PINGRESP barrier で確認します。再接続中・timeout・protocol error は retry、認証・権限エラーや server の `max_payload` 超過・MQTT CONNACK 4/5 は即 dead-letter です。Core NATS 自体は永続化・Ack を持たないため、NATS Destination の配送は Vectum の受理・再試行で保証し、retry や timeout により重複が起こり得ます。MQTT QoS 1 の retry も重複し得る at-least-once、QoS 0 は broker 層で at-most-once で、retained message の扱いは接続先 Broker に従います。Basic Replay は新しい Event ID を作る非冪等な操作で、実行のたびに追加の Delivery を作るため、繰り返すと重複配送になり得ます(replay 元は metadata の `replayed_from` で追跡できます)。

## 開発

```sh
gleam test                 # 全テスト
gleam test -- --target-logs  # (gleeunit)
gleam format --check src test
gleam build
```

コア (Event / Filter / Route / Config / HMAC / Retry / Storage) は HTTP や OTP に依存しない純関数・永続化層としてテストします。Ingress / Dispatcher はスタブ HTTP クライアントで検証し、NATS Adapter は `test/nats_ffi.erl` のローカル fake NATS server (ephemeral port)、MQTT Adapter は `test/mqtt_ffi.erl` のローカル fake MQTT 3.1.1 broker (ephemeral port、auth/timeout/no-PUBACK/断片化フレーム制御つき) とローカル HTTP sink で reconnect / resubscribe / publish / QoS / retain / 障害隔離までテストします(外部 broker 不要)。NATS `tls://` / MQTT `mqtts://` は `test/tls_proxy_ffi.erl` のテスト用 TLS 終端プロキシとテスト CA の一時注入により、信頼できない証明書の拒否・trusted CA の正常系・ホスト名不一致の拒否までテストします(本番の CA 検証設定は変更しません)。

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
