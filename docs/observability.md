# 観測

## ログ

構造化 JSON 1 行を標準出力へ出す。

```json
{"level":"info","time":"2026-08-23T00:00:00Z","msg":"event_accepted","event_id":"...","source":"github","event_type":"push","deliveries":"1"}
```

時刻は `time` キーに RFC 3339 形式で出力する。フィールド値はすべて JSON 文字列として出力する。

### レベルと非同期ログ (#110)

`[log]` で `level`(`debug` / `info` / `warn` / `error`、既定 `info`)、`async`(既定
`false`)、`queue_limit`(1〜65536、既定 `1024`)を設定できる。レベルフィルタは呼び出し
側で時刻取得・JSON 生成より前に行う。同期モードの出力形式・キー順・時刻は従来どおり。

`async = true` では supervised logger worker(常時起動、RootSupervisor の最初の子)
へ送る。キューは atomics の CAS 予約で `queue_limit` を厳守し、満杯時は drop-new として
ドロップ数を加算する。ドロップは次のレコードまたは `Flush` 時に logger worker から
`log_dropped`(warn、`count`)として出力される。呼び出し時刻はレコードに保持される。

- logger が未登録・死亡中の間(再起動ギャップ)は呼び出し側が同期出力へフォールバックする
- logger のクラッシュ時は旧メールボックス内のバッファ済みレコードが失われ、新 worker
  起動時にキュー/ドロップカウンタはリセットされる
- `[log]` は hot reload 可能。成功時は publish 後に適用してから `config_reloaded` を記録し、
  失敗・immutable 拒否時は旧設定を維持する
- shutdown は drain 後に `shutdown_complete` を記録し、残り猶予の範囲
  (`min(remaining_ms, 2000)`)で `log.flush` してから halt する
- CLI の標準出力(コマンド結果)はログ設定の影響を受けない

主なメッセージ (いずれも `msg` フィールドの値):

- `listening` — HTTP の listen を開始
- `event_accepted` — イベント受理(永続化後)
- `event_rejected` — イベント拒否(受理前。status 422 の Event Transformation 失敗 / destination 衝突も含む)
- `persist_failed` — イベントの永続化失敗(`source`, `error`)。バッチ永続化(`ingest.persist_many`)でも項目ごとにちょうど 1 回出力される(#109)
- `delivery_worker_panic` — 配送ワーカーが panic(枠は解放される)
- `delivery_claim_failed` — claim_due の取得失敗
- `delivery_success` — 配送成功
- `delivery_retry` — retry スケジュール
- `delivery_failed` — 配送前の内部エラー(Event 取得失敗・未知 destination など)。payload snapshot がある配送は Event を読まないため Event 欠損・破損では失敗しない。payload が無い配送の Event 取得失敗には欠損・corrupt(`corrupt event: ...`)・unavailable(`event unavailable: ...`)を含み、retry ポリシーを適用して `delivery_retry` / `delivery_dead` へ進む(#108)
- `delivery_dead` — dead letter 移行
- `delivery_persist_failed` — 配送結果の永続化失敗
- `delivery_stale` — stale(古い)delivering 行を検知し mark を無視
- `delivery_reaped` — 滞留 delivering を pending に戻した(reaper。`count`、`cutoff_ms` はフォールバック閾値の cutoff。#106)
- `reap_failed` — reaper の再開処理が失敗
- `retention_pruned` — 自動 retention prune が完了(`succeeded` / `dead_letter` / `events` の削除件数)
- `retention_prune_failed` — retention prune が失敗(`error`)。先行バッチでコミット済みの削除があればメトリクスへ計上される
- `retention_prune_interrupted` — shutdown により自動 retention prune がバッチ境界で中断(`succeeded` / `dead_letter` / `events` はその時点でコミット済みの部分件数)。コミット済み分のみメトリクスへ計上される(#102)
- `invalid_shutdown_grace` — `VECTUM_SHUTDOWN_GRACE_MS` が不正
- `shutdown_started` — graceful shutdown 開始(`grace_ms` / `active_workers` / `pending_spawns` / `active_accepts` / `active_tasks`)。`active_tasks` は自動 prune などの非同期タスク数(#102)
- `shutdown_complete` — graceful shutdown 完了。この後に残り猶予の範囲で非同期ログを flush する(#107,#110)
- `log_dropped` — 非同期ログキューの満杯による drop 件数の通知(warn、`count`)。次のレコードまたは flush 時に出力され、レベル設定に関わらず warn で出す(#110)
- `destination_session_started` — NATS / MQTT 永続 destination session の起動(`protocol`, `broker`, `key`)
- `destination_session_stopped` — session の retire(`protocol`, `broker`, `key`, `reason`: `removed` / `config_changed`)
- `destination_session_exited` — session 死亡の検知(`protocol`, `broker`, `key`, `failures`)
- `destination_session_restarting` — session の capped backoff 再起動待ち(`protocol`, `broker`, `key`, `failures`, `delay_ms`)
- `destination_session_start_failed` — session 起動失敗(`protocol`, `broker`, `key`, `reason`)。`key` は SHA-256 の不透明ハッシュで credentials を含まない(#107)
- `config_reloaded` — 設定 hot reload 成功(`config`: 設定パス、`sources` / `destinations` / `routes` / `warnings` 件数)。secret 値は含まない(#40)
- `config_reload_failed` — 設定 hot reload 失敗(`config`: 設定パス、`reason`: `invalid_config` / `immutable_change`、`error`)。旧設定を維持し、secret 値は含まない(#40)。supervised reloader が未登録・死亡中の場合は `config` を含まず `reason = "reloader_unavailable"` / `error` で記録する(#102)
- `nats_worker_started` / `nats_worker_stopped` — NatsManager による source worker の起動(`source`, `broker`)・停止(`source`, `reason`)
- `nats_worker_exited` / `nats_worker_restarting` — source worker の異常終了検知(`source`)と backoff 再起動(`source`, `failures`, `delay_ms`)
- `nats_connecting` — source worker が FFI 接続プロセスを起動(`source`, `broker`)
- `nats_connected` — NATS 接続 + SUB + PONG に成功(`source`, `broker`)
- `nats_disconnected` — NATS 接続断・接続失敗(`source`, `broker`, `reason`)
- `nats_reconnecting` — capped backoff で再接続待ち(`source`, `broker`, `reason`, `backoff_ms`)
- `nats_error` — NATS 接続プロセスのエラー・処理 panic・`source_start` 失敗等(`source`, `broker`, `reason`)。`source_start` 連続失敗時は 250ms〜5000ms の capped backoff 後に再試行
- `nats_message_rejected` — NATS 受信メッセージ拒否(`source`, `subject`, `status`, `reason`。oversize は `size` も)。通常の受理前拒否では `event_rejected` も出て `events_rejected_total` は 1 回だけ加算される。永続化失敗時は `persist_failed` とこのログ、storage 利用不可時はこのログのみが出る(後者は `events_rejected_total` を加算しない)
- `nats_message_dropped` — shutdown 中などで NATS メッセージを受理せず破棄(`source`, `subject`, `reason`)。shutdown 時に未 flush の source batch を破棄した場合も項目ごとに記録する(#109)
- `nats_publish_failed` — NATS Destination の publish 失敗(`broker`, `subject`, `error`)。認証情報は含まない
- `mqtt_worker_started` / `mqtt_worker_stopped` — MqttManager による source worker の起動(`source`, `broker`)・停止(`source`, `reason`)
- `mqtt_worker_exited` / `mqtt_worker_restarting` — source worker の異常終了検知(`source`)と backoff 再起動(`source`, `failures`, `delay_ms`)
- `mqtt_connecting` — source worker が FFI 接続プロセスを起動(`source`, `broker`, `topic`)
- `mqtt_connected` — MQTT 接続 + SUBSCRIBE + SUBACK に成功(`source`, `broker`)
- `mqtt_disconnected` — MQTT 接続断・接続失敗(`source`, `broker`, `reason`)
- `mqtt_reconnecting` — capped backoff で再接続待ち(`source`, `broker`, `reason`, `backoff_ms`)。backoff は最大 5 秒のため障害中もログは約 5 秒間隔
- `mqtt_error` — MQTT 接続プロセスのエラー・処理 panic・`source_start` 失敗等(`source`, `broker`, `reason`)。`source_start` 連続失敗時は 250ms〜5000ms の capped backoff 後に再試行
- `mqtt_message_rejected` — MQTT 受信メッセージ拒否(`source`, `topic`, `status`, `reason`。oversize は `size` も)。通常の受理前拒否では `event_rejected` も出て `events_rejected_total` は 1 回だけ加算される。永続化失敗時は `persist_failed` とこのログ、storage 利用不可時はこのログのみが出る(後者は `events_rejected_total` を加算せず ack もしない)
- `mqtt_message_dropped` — shutdown 中などで MQTT メッセージを受理せず破棄(`source`, `topic`, `reason`)。shutdown 時に未 flush の source batch を破棄した場合も項目ごとに記録する(#109)
- `mqtt_publish_failed` — MQTT Destination の publish 失敗(`broker`, `topic`, `error`)。認証情報は含まない

設定 reload の成否は上記ログで観測する(専用メトリクスは追加していない)。NATS / MQTT Adapter も専用メトリクスは追加せず、`events_received_total` / `events_rejected_total` / 配送系カウンタを HTTP と同様に更新する。NATS / MQTT の credentials の値はどのログにも出力しない。

## メトリクス

`GET /metrics` で Prometheus テキスト形式を返す。カウンタはメモリ保持のため、Metrics actor の再起動(Supervisor による自動復旧を含む)で 0 に戻る。永続化は将来検討。

| 名前 | 型 | 説明 |
| --- | --- | --- |
| `events_received_total` | counter | 永続化後に受理した数 |
| `events_rejected_total` | counter | 受理前に拒否した数と永続化に失敗した数 |
| `deliveries_total` | counter | 配送試行数 |
| `deliveries_success_total` | counter | 配送成功数 |
| `deliveries_retry_total` | counter | retry した数 |
| `deliveries_dead_total` | counter | dead letter 移行数 |
| `deliveries_reaped_total` | counter | 滞留 delivering の再開数(reaper) |
| `retention_deleted_deliveries_total` | counter | 自動 retention prune で削除した terminal Delivery 数（`succeeded` + `dead_letter`） |
| `retention_deleted_events_total` | counter | 自動 retention prune で削除した孤児 Event 数 |
| `delivery_latency_milliseconds_sum` | counter | 成功配送のレイテンシ合計（ミリ秒） |
| `delivery_latency_milliseconds_count` | counter | 成功配送のレイテンシ件数 |
| `delivery_latency_seconds` | histogram | 成功配送のレイテンシ(秒)。`_bucket{le="…"}`(累積) / `_sum` / `_count`。境界はミリ秒で 5 / 10 / 25 / 50 / 100 / 250 / 500 / 1000 / 2500 / 5000 / 10000 + `+Inf`(#42) |
| `pending_deliveries` | gauge | 未完了 Delivery(`pending` + `delivering` + `retry_scheduled`) |

仕様ドラフトの候補名は `delivery_latency_seconds` ヒストグラムと `events_accepted_total` だった。`delivery_latency_seconds` ヒストグラムを実装し(#42)、ミリ秒の sum/count は後方互換のため残している。

prune のバッチ化・宛先別 reaper・永続 destination session・Event Envelope snapshot・accept/source batching・`[log]` 設定/非同期ログでは、専用の新規メトリクスは追加していない(既存の受理・配送・reaper・retention カウンタと上記ログで観測する)。

p95 は `histogram_quantile` で出せる:

```promql
histogram_quantile(0.95, sum(rate(delivery_latency_seconds_bucket[5m])) by (le))
```

## Health

| パス | 意味 |
| --- | --- |
| `GET /health` | プロセス生存 |
| `GET /ready` | SQLite に到達でき、受付可能。shutdown 中または失敗時は `503` |
