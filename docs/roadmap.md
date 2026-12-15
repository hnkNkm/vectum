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
- Metrics

充足の細部は [spec-compliance.md](./spec-compliance.md)。

## v0.2 候補

- MQTT Adapter(共通 transport 基盤は NATS Adapter で整備済み)
- より詳しい CLI 参照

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

Core NATS Source / Destination Adapter を #34 で実装済み。NATS Server の代替ではなく、外部 NATS と Event Core を接続する Adapter。認証は token / user+password を環境変数参照で設定でき、TLS (`tls://`) はシステム CA で検証する。source は再接続・再購読・capped backoff、設定 hot reload による worker の再構成、RootSupervisor からの障害隔離に対応する。destination は 1 試行ごとに connect → CONNECT → PUB → PING/PONG 確認で配送し、retry / dead-letter は既存ポリシーを使う。

対象は Core NATS のみで、JetStream(永続化 / Ack / consumer group)、NATS cluster failover、stream 範囲 replay は対象外。耐久性が必要な場合は外部 NATS 側の JetStream や別 Broker を組み合わせる。詳細は [configuration.md](./configuration.md) / [delivery.md](./delivery.md) / [ingress.md](./ingress.md) / [decisions.md](./decisions.md)。

将来的な候補(未実装):

- destination ごとに異なる transform の指定(`route.plan_deliveries` が destination 単位の結果を返す構造に済み)
- metadata の変換
- 複数 event type の mapping table
- Adapter Layer での外部 Event Format 正規化

## v0.1 対象外

- Web UI
- MQTT / SQS / Kafka / WebSocket(NATS は #34 で Core NATS として実装済み)
- クラスタ
- exactly-once
- NATS JetStream
