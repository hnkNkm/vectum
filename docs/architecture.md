# アーキテクチャ

## 全体構成

```text
                ┌──────────────────┐
                │ Transport Adapter│
                │      HTTP        │
                └────────┬─────────┘
                         ▼
                ┌──────────────────┐
                │ Event Normalizer │
                └────────┬─────────┘
                         ▼
                ┌──────────────────┐
                │   Rule Engine    │
                └────────┬─────────┘
                         ▼
                ┌──────────────────┐
                │    Dispatcher    │
                └────────┬─────────┘
                         │
              ┌──────────┼──────────┐
              ▼          ▼          ▼
           HTTP A      HTTP B      HTTP C
```

Routing Core は Transport に依存しない。将来は Adapter を増やせる。

```text
HTTP ──────┐
MQTT ──────┤
NATS ──────┤
SQS ───────┼──▶ Event Core ───▶ HTTP
Kafka ─────┤                  ├▶ MQTT
WebSocket ─┘                  ├▶ NATS
                              └▶ SQS
```

v0.1 の Transport は HTTP Ingress と HTTP Destination のみ。

## v0.1 のプロセス構成

仕様は RootSupervisor 配下の粒度を性能試験後に決めてよいとしている。v0.1 実装は `gleam/otp` の static_supervisor で one_for_one 構成とする。

```text
vectum (main)
└── RootSupervisor (one_for_one, permanent)
     ├── Storage actor    … SQLite 接続を直列化。起動時に registry へ再登録
     ├── Metrics actor    … カウンタ。再起動でカウンタはリセット
     └── Dispatcher actor … 定期 tick で due Delivery を claim し worker を spawn
          └── Delivery worker × N
mist HTTP server … Ingress / health / metrics(独立)
```

Storage / Metrics / Dispatcher の参照は registry(persistent_term)経由で共有し、利用側は毎回読み出す。これにより子プロセスが再起動して Subject が変わっても、Ingress / Dispatcher は自動的に新しい参照を使う。

設定も `config_store` が live snapshot として persistent_term に丸ごと保持する。起動時に `config_store.publish` で初期設定を公開し、Ingress はリクエスト冒頭、Dispatcher は tick 冒頭でそれぞれ 1 回読む。SIGHUP は専用 reloader に直列化され、起動時に解決した設定パスを完全に read / parse / validate し、immutable 設定(`server.host` / `server.port` / `storage.path`)の差分がないことを確認したときだけ snapshot を atomic に差し替える。失敗時は旧設定を維持する(#40)。

Destination 単位の Supervisor ではなく、共有 worker pool + SQLite claim を採用している。詳細は [decisions.md](./decisions.md)。

ある worker のクラッシュは他 Destination の claim を止めない。Storage / Metrics / Dispatcher が落ちた場合は Supervisor が再起動する(既定の許容は 5 秒あたり 10 回)。超過すると Supervisor 自身が終了するためプロセス全体が停止する(単一ノード前提)。

プロセス起動時は `delivering` を `pending` に戻し、未完了配送を再開する。この全件復旧は起動時に一度だけ行う。Storage actor の再起動では復旧せず、滞留は reaper が拾う。

## 実装モジュール

過剰な階層は避け、`src/vectum/` 直下に置く。

| モジュール | 責務 |
| --- | --- |
| `event` / `id` / `clock` | Envelope、UUID v7、時刻 |
| `filter` / `route` | フィルタ AST、ルーティング、transform 込みの destination 計画 |
| `transform` | 宣言的な Event Transformation の検証・適用(純関数、#35) |
| `config` | TOML パースと検証 |
| `config_store` | live Config snapshot と SIGHUP hot reload の直列化(#40) |
| `hmac` / `retry` | 署名と backoff |
| `storage` | SQLite と Delivery 状態 |
| `replay` | 保存済み Event の clone と現行ルート再評価(#32) |
| `accept` | 正規化と受理判定 |
| `delivery` / `dispatcher` | HTTP 配送と claim loop |
| `ingress` | HTTP API |
| `metrics` / `log` | 観測 |
| `registry` / `supervisor` | actor 参照の共有と監視木 |
| `cli` / `app` | CLI と起動 |

Basic Replay は HTTP Ingress を経由せず、`storage` から保存済み Event を読み出して `route.plan_deliveries` で現行ルール(フィルタ・condition・transform)を再評価し、`storage.accept` と同じトランザクションで新しい Event と pending Delivery を書き込む。元の Event / Delivery は変更しない。

Event Transformation(#35) は `transform` の純関数と `route.plan_deliveries` で構成し、Transport Adapter に依存させない。受理時(HTTP Ingress なら `accept.normalize`)に route ごとの変換を適用して destination ごとの outbound Envelope JSON を作り、`storage.accept_with_payloads` が元 Event と一緒に `deliveries.payload` へ保存する。Dispatcher は保存済み payload(無ければ元 Event から構築)を HTTP 送信するだけで、変換ロジックを Transport 側に持たない。変換失敗や destination 衝突は受理前に `422` で拒否される。
