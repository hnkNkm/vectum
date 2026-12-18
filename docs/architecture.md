# アーキテクチャ

## 全体構成

```text
                ┌──────────────────┐
                │ Transport Adapter│
                │ HTTP / NATS /MQTT│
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
              ┌──────────┼──────────┬──────────┐
              ▼          ▼          ▼          ▼
           HTTP A      HTTP B      NATS       MQTT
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

実装済みの Transport は HTTP Ingress / HTTP Destination、NATS Source / Destination Adapter (#34)、MQTT Source / Destination Adapter (#33)。NATS Adapter は **Core NATS** を対象とし、JetStream (永続化 / Ack / consumer group) は対象外。MQTT Adapter は **MQTT 3.1.1** の QoS 0/1 を対象とし、MQTT 5 / QoS 2 / persistent session / Will は対象外。

## v0.1 のプロセス構成

仕様は RootSupervisor 配下の粒度を性能試験後に決めてよいとしている。v0.1 実装は `gleam/otp` の static_supervisor で one_for_one 構成とする。

```text
vectum (main)
└── RootSupervisor (one_for_one, permanent)
     ├── Storage actor       … SQLite 接続を直列化。起動時に registry へ再登録
     ├── Metrics actor       … カウンタ。再起動でカウンタはリセット
     ├── Dispatcher actor    … 定期 tick で due Delivery を claim し worker を spawn
     │    ├── Delivery worker × N
     │    └── Prune worker   … 自動 prune(単一実行、unlinked、active_tasks に計上)
     ├── Reloader actor      … SIGHUP の reload を直列実行(subject/pid を persistent_term に登録)
     ├── NatsManager actor   … live config の NATS source を照合 (#34)
     │    └── NATS source worker × M (unlinked)
     │         └── NATS connection process (gen_tcp/ssl)
     └── MqttManager actor   … live config の MQTT source を照合 (#33)
          └── MQTT source worker × M (unlinked)
               └── MQTT connection process (gen_tcp/ssl)
mist HTTP server … Ingress / health / metrics(独立)
```

Storage / Metrics / Dispatcher の参照は registry(persistent_term)経由で共有し、利用側は毎回読み出す。これにより子プロセスが再起動して Subject が変わっても、Ingress / Dispatcher は自動的に新しい参照を使う。

NATS / MQTT Adapter は RootSupervisor の restart intensity から隔離されている。supervised なのは `NatsManager` / `MqttManager` actor だけで、各 source worker と FFI 接続プロセスは manager が `spawn_unlinked` で起動・監視する。broker 障害・再接続・worker の kill は worker / manager 内で処理され、RootSupervisor を再起動ループさせない。worker が落ちた場合は manager が capped backoff (250ms〜5000ms) で再起動する。Source の追加・削除・設定変更は manager が live config snapshot を定期照合して行う。NATS / MQTT の manager と worker は共通の実行基盤 (`source_manager.gleam` / `source_worker.gleam`) を共有し、reconcile 間隔・capped backoff・shutdown 停止・共通ログ/メトリクスを揃える。`source_worker` は `source_start` の連続失敗にも 250ms〜5000ms の capped backoff を適用し(成功でリセット)、確立済み接続プロセスの終了検知は従来どおり即時再起動する。NATS / MQTT の Erlang FFI は broker URL 解析・TCP/TLS connect・socket/backoff・publish error 変換・source control を `src/vectum_transport_ffi.erl` に共有し、プロトコル解析と接続ループだけを各 FFI に残す。FFI から届く生イベントと worker コマンドは `source_event.gleam` で必須フィールドと型を厳密に検証してデコードし、不正なものはデフォルト補完せず破棄する。NATS と MQTT の manager は独立して共存し、互いの障害に影響しない。

設定も `config_store` が live snapshot として persistent_term に丸ごと保持する。起動時に `config_store.publish` で初期設定を公開し、Ingress はリクエスト冒頭、Dispatcher は tick 冒頭でそれぞれ 1 回読む。SIGHUP は RootSupervisor 配下の supervised reloader actor に直列化され、起動時に解決した設定パスを完全に read / parse / validate し、immutable 設定(`server.host` / `server.port` / `storage.path`)の差分がないことを確認したときだけ snapshot を atomic に差し替える。失敗時は旧設定を維持する(#40)。reloader は起動時に自身の subject/pid を persistent_term に登録し、SIGHUP ハンドラは `request_reload_live` で生存確認してから Reload メッセージを送る。reloader が死亡または未登録の場合は Supervisor が再起動して再登録するまで `config_reload_failed`(`reason = "reloader_unavailable"`) を出して要求を無視する。監視木の構築に失敗した場合はサーバーは起動エラーで exit 1 する。

Dispatcher の空き枠計算は実行中ワーカー数(`active_workers`)に加えて spawn 予約(`pending_spawns`)も差し引き、shutdown 中は reaper と新規 prune 開始を停止する。自動 prune は登録名で単一実行に制限された unlinked worker がバッチごとに実行し、`active_tasks` として shutdown の drain に含まれる。shutdown 中はバッチ境界で中断し、一時失敗時は 60 秒後に再試行する。

HTTP Destination の配送は `vectum_httpc_ffi` 経由の inets httpc で、既定プロファイルに初回のみ `{ipfamily, inet6fb4}` と `{max_sessions, 16}` を設定し、per-request の `socket_opts` を渡さないことで HTTP/1.1 keep-alive(接続再利用)を有効にする(#101)。dispatcher の既定並列度 8 を賄うため `max_sessions=16`(httpc 既定 2)とする。サーバが `Connection: close` を返す場合はリクエストごとに新規接続し、`autoretry=0` / `autoredirect=false` / タイムアウト / `Retry-After` / HTTPS の証明書・ホスト名検証は per-request のまま変えない。

`storage` は SQLite の直列化境界として、retention 用索引に加えて運用 CLI の一覧クエリ用索引(`idx_events_source_received_at` / `idx_events_type_received_at` / `idx_deliveries_destination_updated_at` / `idx_deliveries_updated_at`)を migrate で冪等に作成し、`list_events` / `list_deliveries` をフィルタ条件に応じた動的 SQL + プレースホルダバインドにする(#101)。`prune_dry_run` は `BEGIN DEFERRED` の読み取りスナップショットで `SELECT COUNT(*)` のみを行い、DELETE も write lock も取らない。Storage actor の初期化・呼び出しタイムアウトはともに 10 秒で、読み取り専用接続にも `busy_timeout=5000` を設定する。

NATS / MQTT Source の接続プロセスは owner worker のメールボックス長を監視し、high watermark (128) 以上で `{active, once}` の再設定を止めて受信を一時停止し、worker が各 Raw イベント処理後(厳密デコード破棄を含む)に `resume` を送り、low watermark (64) 以下で再開する(#103)。一時停止中もソケットバッファ/パーサ状態と FIFO 順序を保持し、stop / owner DOWN / `max_bytes` 変更 / MQTT `mqtt_ack` / keepalive は処理する。TCP/TLS 接続には `send_timeout`(Source 既定 5000ms)と `send_timeout_close` を設定し、宛先 publish は `timeout_ms` の残り予算を各送信に反映する。エラー終了時は `linger {true, 0}` + 短い `send_timeout` で abortive close する。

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
| `config_store` | live Config snapshot と supervised reloader による SIGHUP hot reload の直列化(#40) |
| `hmac` / `bearer` / `retry` | 署名、Bearer 検証、backoff |
| `storage` | SQLite と Delivery 状態 |
| `replay` | 保存済み Event の clone と現行ルート再評価(#32) |
| `accept` | 正規化と受理判定 (HTTP / NATS / MQTT 共通) |
| `ingest` | Transport 非依存の永続化・metrics・受理ログ |
| `delivery` / `dispatcher` | HTTP / NATS / MQTT 配送と claim loop |
| `ingress` | HTTP API |
| `nats_ffi` / `nats_source` / `nats_manager` | Core NATS クライアント FFI、source worker、source 管理 (#34) |
| `mqtt_ffi` / `mqtt_source` / `mqtt_manager` | MQTT 3.1.1 クライアント FFI、source worker、source 管理 (#33) |
| `source_manager` / `source_worker` / `source_event` | NATS / MQTT 共通の source 管理・worker 実行基盤と FFI イベント厳密デコーダ (#95) |
| `publish_error` | NATS / MQTT publish FFI の型付きエラー (`Timeout` / `Permanent` / `Retryable`) 境界 (#96) |
| `vectum_transport_ffi.erl` | NATS / MQTT FFI 共有の broker URL 解析・TCP/TLS connect・socket/backoff・publish error 変換・source control ヘルパー (#99) |
| `metrics` / `log` | 観測 |
| `registry` / `supervisor` | actor 参照の共有と監視木 |
| `cli` / `app` | CLI と起動 |

Basic Replay は HTTP Ingress を経由せず、`storage` から保存済み Event を読み出して `route.plan_deliveries` で現行ルール(フィルタ・condition・transform)を再評価し、`storage.accept_with_payloads` と同じトランザクションで新しい Event と pending Delivery を書き込む。元の Event / Delivery は変更しない。`storage.get_event` / `call_get_event` は型付きの `EventReadError` (`EventNotFound` / `EventCorrupt(detail)` / `EventUnavailable(error)`) を返し、`replay`・`dispatcher`・`events show` は SQLite のエラー文字列ではなくこの型で欠損/破損/障害を分岐する。`EventCorrupt.detail` は固定の非漏洩メッセージ(`event payload is not valid JSON` / `event metadata is not a JSON object of strings`)で、corrupt/unavailable は成功扱いにしない(#98)。

Event Transformation(#35) は `transform` の純関数と `route.plan_deliveries` で構成し、Transport Adapter に依存させない。受理時(HTTP Ingress なら `accept.normalize`、NATS Source なら `accept.normalize_nats`、MQTT Source なら `accept.normalize_mqtt`)に route ごとの変換を適用して destination ごとの outbound Envelope JSON を作り、`storage.accept_with_payloads` が元 Event と一緒に `deliveries.payload` へ保存する。Dispatcher は保存済み payload(無ければ元 Event から構築)を HTTP POST、NATS publish、または MQTT publish するだけで、変換ロジックを Transport 側に持たない。変換失敗や destination 衝突は受理前に `422` で拒否される。

## NATS Adapter (#34)

`src/vectum_nats_ffi.erl` は外部依存なしの最小 Core NATS クライアント(Erlang `gen_tcp`/`ssl` + OTP `json`)。NATS Source の接続プロセスは INFO → CONNECT → SUB → PING/PONG を処理し、部分/連結 TCP フレームをストリーム解析する。切断時は capped exponential backoff (500ms〜5000ms) で再接続して再 SUB する。受信 MSG は owner の Gleam worker へ渡され(FFI イベントは `source_event` で厳密にデコード)、`accept.normalize_nats` → `route.plan_deliveries` → `ingest.persist` を経て HTTP と同じ SQLite transaction・metrics・ログで永続化される。metadata には `nats.subject` / 任意で `nats.reply` / `nats.queue_group` が小文字キーで入る。broker URL の解析は config/MQTT と同じ規則(credentials・query・fragment・`/` 以外の path を拒否、末尾 `/` は許容)で、FFI を直接呼ぶ場合も同じ検証を通る(#99)。

NATS Destination は `delivery.NatsOutgoing` として配送され、Dispatcher worker が 1 回の試行ごとに接続 → INFO → CONNECT → PUB → PING/PONG 確認 → 切断を行う。成功は `Published`、timeout は `TimedOut`、接続/プロトコルエラーは retry 対象、認証・権限エラーや server の `max_payload` 超過は permanent failure として即 dead-letter になる。publish FFI の失敗は `publish_error.PublishError` (`Timeout` / `Permanent` / `Retryable`) として delivery へ渡され、既存の `last_error` / ログ文言を維持したまま分類される。Core NATS 自体は永続化も Ack も持たないため、Vectum の at-least-once 保証は「受理済み Event を dead-letter になるまで再試行する」ことで実現し、再送時の重複は Consumer が Envelope の `id` で冪等処理する前提。

NATS Source の接続プロセスも共通の owner-mailbox バックプレッシャー(high=128 / low=64)と socket 送信タイムアウト / abortive close を適用する(#103)。一時停止中も stop / owner DOWN / `max_bytes` / keepalive PING 送信を処理し、broker 切断や PONG 応答は低水位到達まで遅延し得る。

## MQTT Adapter (#33)

`src/vectum_mqtt_ffi.erl` は外部依存なしの最小 MQTT 3.1.1 クライアント(Erlang `gen_tcp`/`ssl`)。CONNECT / CONNACK / SUBSCRIBE / SUBACK / PUBLISH / PUBACK / PINGREQ / PINGRESP / DISCONNECT を扱い、部分・連結 TCP フレームをストリーム解析する。QoS 0/1 のみ対応し、QoS 2 は設定エラーかつ受信時はプロトコルエラーとして切断する。予約 QoS 3 の PUBLISH と上限超過の非 PUBLISH フレームもプロトコルエラーとして切断・再接続する。Source の接続プロセスは clean session で接続し、設定 QoS で購読して、切断時は capped backoff (500ms〜5000ms) で再接続・再購読する。keepalive 間隔で PINGREQ を送り、PINGRESP が返らなければ再接続する。接続プロセスの owner が死んだ場合はソケットを閉じて終了する。

受信 PUBLISH は owner の Gleam worker (`mqtt_source.gleam`) へ渡され、`accept.normalize_mqtt` → `route.plan_deliveries` → `ingest.persist` を経て HTTP / NATS と同じ SQLite transaction・metrics・ログで永続化される。metadata には `mqtt.topic` / `mqtt.qos` / `mqtt.retain` が小文字キーで入る。QoS 1 の PUBACK は永続化成功、または invalid JSON / missing type / no route / transform 失敗 / oversize などの恒久的な拒否が確定してから返す(拒否メッセージの無限再配信を防ぐ)。shutdown 中の破棄、storage 障害、panic 時は ack しない。payload 上限は `[server].max_body_bytes` で、上限超過の PUBLISH はペイロードをバッファせず読み捨てて拒否する(非 PUBLISH フレームの過大 remaining length はプロトコルエラーとして切断・再接続)。

MQTT Destination は `delivery.MqttOutgoing` として配送され、1 回の試行ごとに接続 → CONNECT → CONNACK → PUBLISH → (QoS 1 は PUBACK、QoS 0 は PINGREQ/PINGRESP) → DISCONNECT → 切断を行う。body は HTTP / NATS と同じく保存済み transform snapshot(無ければ Envelope)。`retain` 設定は PUBLISH の retain フラグへ反映する。publish FFI の失敗は NATS と共通の `publish_error.PublishError` (`Timeout` / `Permanent` / `Retryable`) で delivery へ渡される。成功は `Published`、timeout は `TimedOut`、接続/プロトコルエラーは retry 対象、CONNACK の認証・権限エラー(return code 4/5)は `PermanentFailure` として即 dead-letter になる。MQTT 3.1.1 は broker 側の永続化を前提にしないため、配信保証は Vectum の受理・再試行による at-least-once で、QoS 1 の retry による重複は Consumer が Envelope の `id` で冪等処理する前提。QoS 0 は broker 層で at-most-once、retained message の保存・配信は接続先 broker の挙動に従う。

MQTT Source は `MqttManager` 配下で source ごとに unlinked worker として起動され、live config の追加・削除・broker/topic/qos/credentials 変更を 200ms 間隔の照合で反映する。broker 障害・worker kill は HTTP Ingress / Dispatcher / Storage / NATS Adapter に影響せず、manager が capped backoff で worker を再起動する。`mqtts://` はシステム CA での `verify_peer` + ホスト名検証を行い、TLS 検証はテスト用 TLS 終端プロキシとテスト CA 注入で自動テストしている(詳細は [security.md](./security.md) / [decisions.md](./decisions.md))。MQTT Source も共通の owner-mailbox バックプレッシャー(high=128 / low=64)を適用し、一時停止中も stop / owner DOWN / `max_bytes` / `mqtt_ack` / keepalive を処理する。outstanding PINGREQ のタイムアウトは一時停止中は抑止する(#103)。
