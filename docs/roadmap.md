# ロードマップ

## v0.1（実装済みの範囲）

- HTTP Ingress
- Custom receive path via `sources.path`(#39)
- HTTP Destination
- Routing
- Filtering
- Grouped OR/AND routing condition(`[routes.condition]`、#36)
- Fan-out
- Retry
- Retry-After(#37)
- Dead Letter
- SQLite
- HMAC
- Bearer Token 認証（Source / Destination、#38）
- CLI
- Read-only 運用 CLI(`status` / `events list|show` / `deliveries list|show`、#31)
- Basic Replay(保存済み Event 1 件の clone / 現行ルート再評価、`vectum events replay`、#32)
- 自動 retention と `vectum prune`(`[retention]`、#30)
- 宣言的 Event Transformation(`[routes.transform]`: rename / map / select / drop / set / event type mapping、#35)
- Configuration Hot Reload(SIGHUP、#40)
- NATS Source / Destination Adapter(Core NATS、#34)
- MQTT Source / Destination Adapter(MQTT 3.1.1 QoS 0/1、#33)
- 永続 NATS / MQTT destination 接続セッション(接続 identity ごとの多重化、再接続、retire、hot reload/shutdown 連携、#107)
- Event Envelope snapshot の永続化と配送時再利用(`events.envelope`、#108)
- 手動 `vectum prune` の 500 行バッチ化と宛先別 reaper 閾値(#106)
- accept / source batching group commit(HTTP Storage actor coalescing、NATS / MQTT source batch、#109)
- ログレベル設定と非同期ロギング(`[log]`、bounded queue、logger worker、#110)
- バックグラウンド失敗メトリクスと `retention_prune_in_flight` gauge、`source_start` の型付きエラー境界、並行 migration 競合耐性、`vectum prune --json/--progress`(#111)
- Metrics

充足の細部は [spec-compliance.md](./spec-compliance.md)。

## v0.2 候補

- より詳しい CLI 参照
- MQTT Adapter の拡張候補(MQTT 5 / QoS 2 / MQTT プロトコルとしての persistent session (clean session=false) / Will)は未実装

## v0.3 候補

- SQS Adapter
- Kafka Adapter
- WebSocket / SSE Adapter
- PostgreSQL Optional Backend
- 範囲指定 Replay(`--source` / `--since` / `--until` 等、Basic Replay の拡張)
- HA Design Exploration

## Event Transformation (#35)

宣言的な Event Transformation は #35 で実装済み。任意コード実行や JavaScript / Lua runtime は導入せず、route ごとの `[routes.transform]` で次を設定できる:

- `rename`: dotted path の値を別 path へ移動
- `map`: dotted path の値を別 path へコピー
- `select` / `drop`: field の選択・削除
- `set`: 静的な値の追加・上書き
- `type`: 送信 Envelope の event type 差し替え

変換は Event `data` と Envelope `type` のみに適用し、元 Event は SQLite に保持する。変換後 body は Delivery ごとに `deliveries.payload` へ snapshot 保存する。変換失敗・同一 destination への異なる変換結果の衝突は受理時に `422` で拒否する。スキーマ・意味論は [configuration.md](./configuration.md) / [routing.md](./routing.md) / [event-model.md](./event-model.md) を参照。

## NATS Adapter (#34)

Core NATS Source / Destination Adapter を #34 で実装済み。NATS Server の代替ではなく、外部 NATS と Event Core を接続する Adapter。認証は token / user+password を環境変数参照で設定でき、TLS (`tls://`) はシステム CA で検証する(テスト用 TLS 終端プロキシ + テスト CA 一時注入による検証テストあり)。source は再接続・再購読・capped backoff、source batch 永続化(#109)、設定 hot reload による worker の再構成、RootSupervisor からの障害隔離に対応する。destination は接続 identity ごとの永続 session(#107)で多重化し、PUB+PING FIFO barrier、keepalive、500..5000ms capped backoff、retry / dead-letter は既存ポリシーを使う。one-shot API はテスト・互換用に残る。

対象は Core NATS のみで、JetStream(永続化 / Ack / consumer group)、NATS cluster failover、stream 範囲 replay は対象外。耐久性が必要な場合は外部 NATS 側の JetStream や別 Broker を組み合わせる。詳細は [configuration.md](./configuration.md) / [delivery.md](./delivery.md) / [ingress.md](./ingress.md) / [decisions.md](./decisions.md)。

## MQTT Adapter (#33)

MQTT 3.1.1 Source / Destination Adapter を #33 で実装済み。Vectum 自体は MQTT Broker を実装せず、Mosquitto / EMQX 等の外部 Broker へ接続する Adapter。Source は topic filter (`+` / 最終 `#`) を購読し、JSON payload を HTTP / NATS と同じ Event Core へ正規化する。metadata に `mqtt.topic` / `mqtt.qos` / `mqtt.retain` を記録し、QoS 0/1、再接続・再購読、keepalive、source batch 永続化(#109)、設定 hot reload による worker 再構成、RootSupervisor からの障害隔離に対応する。Destination は接続 identity ごとの永続 session(#107)で多重化し、clean session、QoS 1 は一意 packet id/PUBACK、QoS 0 は PINGREQ/PINGRESP barrier、keepalive、500..5000ms capped backoff、`retain` を反映する。one-shot API はテスト・互換用に残る。認証は `username` + `password` / `password_env`、`mqtt://` と `mqtts://`(システム CA 検証)に対応する。

対象は MQTT 3.1.1 の QoS 0/1 のみで、MQTT 5、QoS 2、MQTT プロトコルとしての persistent session (clean session=false)、Will、Broker 側の永続化・Ack 保証は対象外(Vectum 側の宛先永続接続 session は #107 で実装済み)。`mqtts://` はシステム CA 検証で、テスト用 TLS 終端プロキシとテスト CA 一時注入により信頼できない証明書拒否・trusted CA 正常系・ホスト名不一致拒否を自動テストしている(本番検証設定は変更なし)。耐久性が必要な場合は外部 Broker の永続化機能等を併用する。詳細は [configuration.md](./configuration.md) / [delivery.md](./delivery.md) / [ingress.md](./ingress.md) / [decisions.md](./decisions.md)。

## その他の将来候補（未実装）

- destination ごとに異なる transform の指定(`route.plan_deliveries` が destination 単位の結果を返す構造に済み)
- metadata の変換
- 複数 event type の mapping table
- Adapter Layer での外部 Event Format 正規化

## v0.1 対象外

- Web UI
- SQS / Kafka / WebSocket
- クラスタ
- exactly-once
- NATS JetStream
- MQTT 5 / QoS 2 / MQTT プロトコルとしての persistent session (clean session=false) / Will
