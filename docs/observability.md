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
- `emit_async` は worker 確認・スロット予約の前後と送信前に現在の `[log].async` を再確認し、
  async→sync 切替後は予約を解放して同期出力へ倒す。満杯時の drop も再確認し、非同期のままなら
  `record_drop`、同期へ切り替わっていれば同期出力する
- `async = true`→`false` の configure / hot reload は旧 async キューを最大 200ms 排水する
  (Flush barrier の後も `queue_count()==0` をタイムアウトまでポーリング)。worker が停止・
  suspend 中で 200ms 内に排水できない場合、後続の同期書き出しは旧予約を含む queue が空になるのを
  最大 200ms 待ち、空なら直接出力、残っていれば live worker の同じキュー末尾へ同期レコードを
  積んで順序を保つ(worker 不在時は直接同期出力)
- 同期モードの書き出しの drain も最大 200ms で、200ms を超えて予約だけが残る場合は live worker の
  同じ queue に積んで直列化する(worker 不在時は直接出力)。同期モードの `flush` は live worker を
  Flush barrier で排水したうえで timeout まで `queue_count()==0` をポーリングし、保留が無くなった
  ときだけ True を返す(タイムアウト・worker 死亡時は未出力ドロップ集計を処理して False)
- 残存制約: producer が最終 async 確認後 `try_reserve` して `process.send(Record)` 前に 200ms を
  超えて停止した場合、旧予約が残ったまま configure/同期書き出しが上限時間で進み、後から届く
  旧レコードが後続の同期レコードの後になる順序逆転があり得る(`flush` は予約が残る間 False を
  返し、予約解消後の後続 flush で書き出される)。さらに producer が `try_reserve` 後
  `process.send(Record)` 前に死亡すると所有者情報が無く予約が解放されないため、`queue_count()` は
  logger worker 再起動まで正のまま残り得る(sync/configure/flush は 200ms 上限でブロックせず、
  この間 `flush` は False を返す)
- `[log]` は hot reload 可能。成功時は publish → 新しい `[log]` 設定を `log.configure(next.log)` で適用 → `log.lifecycle_info` で `config_reloaded` (info) を記録する。`lifecycle_info` はレベルしきい値だけを迂回するため旧/新 level が `warn` / `error` でも出力され、新設定の sync/async・queue_limit・worker fallback・ドロップ会計・JSON 形式・FIFO を共有する(async queue 満杯時は通常ログ同様 drop-new 対象)。失敗・immutable 拒否時は旧設定を維持する
- shutdown は配送ワーカー・spawn 予約・active_tasks(prune と live source worker の Stop / drop ログ / 終了を含む)の drain 後に `shutdown_complete` を記録し、残り猶予の範囲
  (`min(remaining_ms, 2000)`)で `log.flush` してから halt する
- CLI の標準出力(コマンド結果)はログ設定の影響を受けない

主なメッセージ (いずれも `msg` フィールドの値):

- `listening` — HTTP の listen を開始
- `event_accepted` — イベント受理(永続化後)
- `event_rejected` — イベント拒否(受理前。status 422 の Event Transformation 失敗 / destination 衝突も含む)
- `persist_failed` — イベントの永続化失敗(`source`, `error`)。バッチ永続化(`ingest.persist_many`)でも項目ごとにちょうど 1 回出力される(#109)
- `delivery_worker_panic` — 配送ワーカーが panic(枠は解放される)
- `delivery_claim_failed` — claim_due の取得失敗(`delivery_claim_failures_total` を +1)
- `delivery_success` — 配送成功
- `delivery_retry` — retry スケジュール
- `delivery_failed` — 配送前の内部エラー(Event 取得失敗・未知 destination など)。payload snapshot がある配送は Event を読まないため Event 欠損・破損では失敗しない。payload が無い配送の Event 取得失敗には欠損・corrupt(`corrupt event: ...`)・unavailable(`event unavailable: ...`)を含み、retry ポリシーを適用して `delivery_retry` / `delivery_dead` へ進む(#108)
- `delivery_dead` — dead letter 移行
- `delivery_persist_failed` — 配送結果の永続化失敗
- `delivery_stale` — stale(古い)delivering 行を検知し mark を無視
- `delivery_reaped` — 滞留 delivering を pending に戻した(reaper。`count`、`cutoff_ms` は legacy NULL 行/フォールバック閾値の cutoff。#106)。通常は claim 時に設定した `claim_deadline_ms <= now` で判定し、`claim_deadline_ms` が NULL の legacy 行だけ宛先別閾値で判定する
- `reap_failed` — reaper の再開処理が失敗(`delivery_reap_failures_total` を +1)
- `retention_pruned` — 自動 retention prune が完了(`succeeded` / `dead_letter` / `events` の削除件数)
- `retention_prune_failed` — retention prune が失敗(`error`。storage エラーまたは prune worker の panic)。各成功バッチの削除件数はコミット直後にメトリクスへ計上されるため、先行バッチ分は後続の失敗・panic でもちょうど 1 回だけ保持され、`retention_prune_failures_total` を 1 回の失敗 run につき 1 回 +1 する(#111)
- `retention_prune_interrupted` — shutdown により自動 retention prune がバッチ境界で中断(`succeeded` / `dead_letter` / `events` はその時点でコミット済みの部分件数)。コミット済み分のみメトリクスへ計上され、失敗カウンタには含めない(#102,#111)
- `invalid_shutdown_grace` — `VECTUM_SHUTDOWN_GRACE_MS` が不正
- `shutdown_started` — graceful shutdown 開始(`grace_ms` / `active_workers` / `pending_spawns` / `active_accepts` / `active_tasks`)。`active_tasks` は自動 prune などの非同期タスクと live NATS/MQTT source worker 数(worker より先に起動する tracker が `task_started` で所有し guarded after で解放、起動は `with_accept_guard` 内で shutdown 再確認)#102
- `shutdown_complete` — graceful shutdown 完了。この後に残り猶予の範囲で非同期ログを flush する(#107,#110)
- `log_dropped` — 非同期ログキューの満杯による drop 件数の通知(warn、`count`)。次のレコードまたは flush 時に出力され、レベル設定に関わらず warn で出す(#110)
- `destination_session_started` — NATS / MQTT 永続 destination session の起動(`protocol`, `broker`, `key`)
- `destination_session_stopped` — session の retire(`protocol`, `broker`, `key`, `reason`: `removed` / `config_changed`)
- `destination_session_exited` — session 死亡の検知(`protocol`, `broker`, `key`, `failures`)
- `destination_session_restarting` — session の capped backoff 再起動待ち(`protocol`, `broker`, `key`, `failures`, `delay_ms`)
- `destination_session_start_failed` — session 起動失敗(`protocol`, `broker`, `key`, `reason`)。`key` は SHA-256 の不透明ハッシュで credentials を含まない(#107)
- `config_reloaded` — 設定 hot reload 成功(`config`: 設定パス、`sources` / `destinations` / `routes` / `warnings` 件数)。secret 値は含まない(#40)。publish → 新 `[log]` 設定適用後に `log.lifecycle_info` で記録する(info 固定・レベルしきい値対象外なので旧/新レベルが `warn` / `error` でも出力される)。新設定の sync/async・queue_limit・worker fallback・ドロップ会計・JSON 形式・FIFO を共有し、async キュー満杯時は通常ログ同様 drop-new 対象
- `config_reload_failed` — 設定 hot reload 失敗(`config`: 設定パス、`reason`: `invalid_config` / `immutable_change`、`error`)。旧設定を維持し、secret 値は含まない(#40)。supervised reloader が未登録・死亡中、または生存確認後に ack 前に落ちた場合は 50ms 後に 1 回再試行し、再試行でも ack を得られない場合(および ack 待ち最大 1000ms タイムアウトの場合)は `config` を含まず `reason = "reloader_unavailable"` / `error` で記録する(#102)。失敗要求ごとに `config_reload_failures_total` を +1 する(Metrics actor が無い場合は no-op)#111
- `nats_worker_started` / `nats_worker_stopped` — NatsManager による source worker の起動(`source`, `broker`)・停止(`source`, `reason`)
- `nats_worker_exited` / `nats_worker_restarting` — source worker の異常終了検知(`source`)と backoff 再起動(`source`, `failures`, `delay_ms`)
- `nats_connecting` — source worker が FFI 接続プロセスを起動(`source`, `broker`)
- `nats_connected` — NATS 接続 + SUB + PONG に成功(`source`, `broker`)
- `nats_disconnected` — NATS 接続断・接続失敗(`source`, `broker`, `reason`)
- `nats_reconnecting` — capped backoff で再接続待ち(`source`, `broker`, `reason`, `backoff_ms`)
- `nats_error` — NATS 接続プロセスのエラー・処理 panic・`source_start` 失敗等(`source`, `broker`, `reason`)。`source_start` 失敗は型付き `source_error.SourceError` を `source_error.message` で既存文言に戻して記録し(#111)、連続失敗時は 250ms〜5000ms の capped backoff 後に再試行。確立済み接続プロセスの異常終了(`connection process exited`)も同じ 250ms〜5000ms の capped backoff で再起動し、10,000ms 以上の生存後は連続失敗を 1 に戻す。server `-ERR` の不正 UTF-8 は線形時間 sanitizer(valid run を slice、連続不正バイトをまとめて `?`、1 MiB line でも安全)で `?` に置換して分類する
- `nats_message_rejected` — NATS 受信メッセージ拒否(`source`, `subject`, `status`, `reason`。oversize は `size` も)。通常の受理前拒否では `event_rejected` も出て `events_rejected_total` は 1 回だけ加算される。永続化失敗時は `persist_failed` とこのログ、storage 利用不可時はこのログのみが出る(後者は `events_rejected_total` を加算しない)
- `nats_message_dropped` — shutdown 中などで NATS メッセージを受理せず破棄(`source`, `subject`, `reason`)。shutdown 時に未 flush の source batch を破棄した場合と shutdown 中の Stop / ManagerDown で pending を破棄した場合に元の受信順で項目ごとに記録する(shutdown 外の hot reload / plain stop は記録しない、#109)。graceful shutdown では manager の次 ≤200ms reconcile tick の Stop 後、worker の guarded `with_accept_guard` drop として出力され、worker 終了とともに `shutdown_complete` 前に完了する
- `nats_publish_failed` — NATS Destination の publish 失敗(`broker`, `subject`, `error`)。認証情報は含まない。接続確立後の subject-scoped publish permission `-ERR` は最古の未確認 publish のみを permanent 失敗にし、session は active のまま他 subject を継続する。active 接続中の接続レベル認証エラーなどその他の active `-ERR` は retryable として再接続する
- `mqtt_worker_started` / `mqtt_worker_stopped` — MqttManager による source worker の起動(`source`, `broker`)・停止(`source`, `reason`)
- `mqtt_worker_exited` / `mqtt_worker_restarting` — source worker の異常終了検知(`source`)と backoff 再起動(`source`, `failures`, `delay_ms`)
- `mqtt_connecting` — source worker が FFI 接続プロセスを起動(`source`, `broker`, `topic`)
- `mqtt_connected` — MQTT 接続 + SUBSCRIBE + SUBACK に成功(`source`, `broker`)
- `mqtt_disconnected` — MQTT 接続断・接続失敗(`source`, `broker`, `reason`)
- `mqtt_reconnecting` — capped backoff で再接続待ち(`source`, `broker`, `reason`, `backoff_ms`)。backoff は最大 5 秒のため障害中もログは約 5 秒間隔
- `mqtt_error` — MQTT 接続プロセスのエラー・処理 panic・`source_start` 失敗等(`source`, `broker`, `reason`)。`source_start` 失敗は型付き `source_error.SourceError` を `source_error.message` で既存文言に戻して記録し(#111)、連続失敗時は 250ms〜5000ms の capped backoff 後に再試行。確立済み接続プロセスの異常終了も同じ 250ms〜5000ms の capped backoff で再起動し、10,000ms 以上の生存後は連続失敗を 1 に戻す。active/paused keepalive は絶対 deadline で管理する
- `mqtt_message_rejected` — MQTT 受信メッセージ拒否(`source`, `topic`, `status`, `reason`。oversize は `size` も)。通常の受理前拒否では `event_rejected` も出て `events_rejected_total` は 1 回だけ加算される。永続化失敗時は `persist_failed` とこのログ、storage 利用不可時はこのログのみが出る(後者は `events_rejected_total` を加算せず ack もしない)
- `mqtt_message_dropped` — shutdown 中などで MQTT メッセージを受理せず破棄(`source`, `topic`, `reason`)。shutdown 時に未 flush の source batch を破棄した場合と shutdown 中の Stop / ManagerDown で pending を破棄した場合に元の受信順で項目ごとに記録する(shutdown 外の hot reload / plain stop は記録しない、#109)。graceful shutdown では manager の次 ≤200ms reconcile tick の Stop 後、worker の guarded `with_accept_guard` drop として出力され、worker 終了とともに `shutdown_complete` 前に完了する
- `mqtt_publish_failed` — MQTT Destination の publish 失敗(`broker`, `topic`, `error`)。認証情報は含まない

round-2 と follow-up の transport / source 修正(session 送信 deadline、MQTT pre-SUBACK aggregate buffering(64 KiB body / 1024 frames、超過は `protocol: pre-SUBACK buffer too large`)、絶対 keepalive、不正 UTF-8 `-ERR` の線形時間 sanitizer と `?` 置換、不正名 HTTP ヘッダの無視、IPv6 literal、source socket exit backoff、Metrics actor 不在時の計測省略、shutdown source worker drain)は新しいログメッセージ名を追加せず、既存のログ契機・フィールドを維持する。

設定 reload の失敗回数は上記 `config_reload_failed` ログに加えて `config_reload_failures_total` でも観測できる(#111。Metrics actor が無い環境では no-op)。NATS / MQTT Adapter は専用メトリクスを追加せず、`events_received_total` / `events_rejected_total` / 配送系カウンタを HTTP と同様に更新する。NATS / MQTT の credentials の値はどのログにも出力しない。NATS / MQTT Source の永続化は Store のみ必須で、Metrics actor が不在・再起動中でも metrics 計測だけ省略して永続化と QoS 1 ACK を継続する(拒否ログは維持、Store 障害時は従来どおり storage unavailable / no-ACK)。

## メトリクス

`GET /metrics` で Prometheus テキスト形式を返す。`metrics.snapshot` は 1000ms タイムアウトの使い捨てリレー(`rpc.gleam`)経由で取得し、`storage.call_pending_count` も通常の Storage RPC 期限検査を通る。いずれかが失敗すると 503 を返し、遅延応答は呼び出し側メールボックスに残らない。カウンタはメモリ保持のため、Metrics actor の再起動(Supervisor による自動復旧を含む)で 0 に戻る(#111 の失敗カウンタも同様)。`retention_prune_in_flight` gauge も Metrics actor の再起動で 0 に戻る。永続化は将来検討。

| 名前 | 型 | 説明 |
| --- | --- | --- |
| `events_received_total` | counter | 永続化後に受理した数 |
| `events_rejected_total` | counter | 受理前に拒否した数と永続化に失敗した数 |
| `deliveries_total` | counter | 配送試行数 |
| `deliveries_success_total` | counter | 配送成功数 |
| `deliveries_retry_total` | counter | retry した数 |
| `deliveries_dead_total` | counter | dead letter 移行数 |
| `deliveries_reaped_total` | counter | 滞留 delivering の再開数(reaper。`claim_deadline_ms <= now` または legacy NULL 行の閾値判定) |
| `retention_deleted_deliveries_total` | counter | 自動 retention prune で削除した terminal Delivery 数（`succeeded` + `dead_letter`） |
| `retention_deleted_events_total` | counter | 自動 retention prune で削除した孤児 Event 数 |
| `delivery_claim_failures_total` | counter | dispatcher の claim tick が Error を返した回数(`delivery_claim_failed` と同じ契機)#111 |
| `delivery_reap_failures_total` | counter | reaper の stale 再キュー試行が storage エラーになった回数(`reap_failed` と同じ契機)#111 |
| `retention_prune_failures_total` | counter | retention prune の失敗回数(storage エラーまたは worker panic を 1 回の失敗 run につき 1 回計上。shutdown による中断は含めない)。成功バッチの削除件数はコミット直後に `retention_deleted_*` へ計上し、後続失敗・panic でも保持する#111 |
| `config_reload_failures_total` | counter | 失敗した設定 reload 要求の回数(`invalid_config` / `immutable_change` / `reloader_unavailable`)。Metrics actor が無い環境では no-op#111 |
| `delivery_latency_milliseconds_sum` | counter | 成功配送のレイテンシ合計（ミリ秒） |
| `delivery_latency_milliseconds_count` | counter | 成功配送のレイテンシ件数 |
| `delivery_latency_seconds` | histogram | 成功配送のレイテンシ(秒)。`_bucket{le="…"}`(累積) / `_sum` / `_count`。境界はミリ秒で 5 / 10 / 25 / 50 / 100 / 250 / 500 / 1000 / 2500 / 5000 / 10000 + `+Inf`(#42) |
| `pending_deliveries` | gauge | 未完了 Delivery(`pending` + `delivering` + `retry_scheduled`) |
| `retention_prune_in_flight` | gauge | retention prune worker 実行中 `1` / 待機中 `0`。登録成功時に `1`、guarded 実行の完了・panic 後(`after`)に `0`。既存 worker 実行中の `PruneSkipped` では変更せず、dispatcher 再起動をまたいで旧 worker が生きている間は `1` のまま#111 |

- `delivery_claim_failures_total` / `delivery_reap_failures_total` / `retention_prune_failures_total` / `config_reload_failures_total` の HELP はそれぞれ `Failed delivery claim ticks` / `Failed stale-delivery reap attempts` / `Failed retention prune runs` / `Failed configuration reload requests`、`retention_prune_in_flight` は `Retention prune currently in flight (1) or idle (0)`。
- `retention_prune_failures_total` は `PruneInterrupted`(shutdown によるバッチ境界中断)や `PruneSkipped` では増えない。`PruneSkipped` は既存 worker が生きているため gauge も変更しない。
- 任意項目の `active_background_tasks` gauge は追加していない(shutdown drain 用の `active_tasks` は内部カウンタとログのみ)。
- 仕様ドラフトの候補名は `delivery_latency_seconds` ヒストグラムと `events_accepted_total` だった。`delivery_latency_seconds` ヒストグラムを実装し(#42)、ミリ秒の sum/count は後方互換のため残している。
- #106–#110 の prune バッチ化・宛先別 reaper・永続 destination session・Event Envelope snapshot・accept/source batching・`[log]` 設定/非同期ログでは専用の新規メトリクスを追加しておらず、#111 で上記の背景失敗カウンタと prune in-flight gauge を追加した。監査修正(HTTP framing、設定検証、prune dry-run の読み取り専用化、TSV エスケープ、reload ack、Storage RPC 期限、claim 期限、prune メトリクス保持、NATS/MQTT/log/TLS 修正)とフォローアップ修正でも新規メトリクス名は追加していない。round-2 修正(session send deadline、MQTT pre-SUBACK / 絶対 keepalive、invalid UTF-8 / Retry-After header、IPv6、source socket-exit backoff、metrics outage optional persistence、health/ready、signals、filter exact / path、config validation、CLI help、reload log order)でも新規メトリクス名は追加していない。

p95 は `histogram_quantile` で出せる:

```promql
histogram_quantile(0.95, sum(rate(delivery_latency_seconds_bucket[5m])) by (le))
```

## Health

| パス | 意味 |
| --- | --- |
| `GET /health` | プロセス生存のみ(config/store/metrics を解決せず常に 200) |
| `GET /ready` | shutdown フラグと live Store への ping のみで判定(metrics/config snapshot 不在でも Store 生存なら 200)。shutdown 中・Store 不在/無応答は `503` |
| `GET /metrics` | store/metrics が必要。失敗・不在時は `503` |
