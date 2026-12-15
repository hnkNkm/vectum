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
- Metrics

充足の細部は [spec-compliance.md](./spec-compliance.md)。

## v0.2 候補

- MQTT Adapter
- NATS Adapter
- より詳しい CLI 参照
- Event transformation
- Configuration hot reload

## v0.3 候補

- SQS Adapter
- Kafka Adapter
- WebSocket / SSE Adapter
- PostgreSQL Optional Backend
- 範囲指定 Replay(`--source` / `--since` / `--until` 等、Basic Replay の拡張)
- HA Design Exploration

## Event Transformation

v0.1 では大規模な Transform Engine は実装しない。将来は外部 Event Format を共通 Event Model へ正規化する Adapter Layer を置く。任意スクリプトではなく、宣言的な field mapping を優先する。

```toml
[transform]
event_type_from = "event"
map."orderNo" = "order_id"
```

詳細は v0.2 以降で定義する。

## v0.1 対象外

- Web UI
- MQTT / NATS / SQS / Kafka / WebSocket
- クラスタ
- exactly-once
- ホットリロード
