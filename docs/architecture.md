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

実装済みの Transport は HTTP Ingress / HTTP Destination、NATS Source / Destination Adapter (#34)、MQTT Source / Destination Adapter (#33)。NATS Adapter は **Core NATS** を対象とし、JetStream (永続化 / Ack / consumer group) は対象外。MQTT Adapter は **MQTT 3.1.1** の QoS 0/1 を対象とし、MQTT 5 / QoS 2 / Will / MQTT プロトコルとしての persistent session (clean session=false) は対象外(Vectum 側の宛先接続セッションは別物)。

## v0.1 のプロセス構成

仕様は RootSupervisor 配下の粒度を性能試験後に決めてよいとしている。v0.1 実装は `gleam/otp` の static_supervisor で one_for_one 構成とする。

```text
vectum (main)
└── RootSupervisor (one_for_one, permanent)
     ├── Logger actor        … 常時起動の logger worker。非同期ログの出力・flush (#110)
     ├── Metrics actor       … カウンタ / gauge。再起動でリセット
     ├── Storage actor       … SQLite 接続を直列化。起動時に registry へ再登録
     ├── DestinationManager actor … NATS/MQTT 永続接続 session の照合・管理 (#107)
     │    └── Destination session × N (unlinked)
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

HTTP サーバの [mist](https://hex.pm/packages/mist) 6.0.3 は `vendor/mist` に vendored し、`gleam.toml` / `manifest.toml` の `source = local` path 依存としてビルドする。同梱物は最小ソース(Gleam sources、`mist_ffi.erl`、Apache-2.0 `LICENSE`、upstream `README.md` / `gleam.toml`、出所とローカルパッチを記す `NOTICE`)で、生成 Hex artifacts は含めない。上流 Hex ソースは `vendor/mist/src/mist/internal/http.gleam`・`http/handler.gleam`・`http2/handler.gleam`・`http2/stream.gleam` の Vectum ローカルパッチ以外 byte-identical である。ローカルパッチは重複 framing header 拒否、HTTP/2 の直近最大 256 reset stream 追跡と後続 in-flight frame 無視、および `http2/stream.gleam` での leading-colon pseudo-header(`:method` / `:scheme` / `:path` / `:authority`)受理を含む。Dockerfile は `vendor/` を COPY し、Nix build は committed tree の local path を解決する。将来の Mist 更新時はこれらのローカルパッチを必ずマージする。`vendor/mist/src/mist/internal/http2/frame.gleam` は上流の未整形状態のままで、リポジトリの `gleam format --check src test` は vendor を対象外とする。HTTP/1 と HTTP/2 の framing・reset stream isolation・pseudo-header パッチ詳細は [security.md](./security.md) / [ingress.md](./ingress.md) を参照。

Logger / Storage / Metrics / Dispatcher の参照は registry(persistent_term)経由で共有し、利用側は毎回読み出す。これにより子プロセスが再起動して Subject が変わっても、Ingress / Dispatcher は自動的に新しい参照を使う。Logger worker は同期モードでも常に起動し、自身の Subject/Pid を persistent_term へ登録する。非同期モードでは producer が原子的に予約した有界キュー(`queue_limit`)へレコードを送り、満杯時は drop-new + `log_dropped` 集計とし、worker が死亡・未登録の間は呼出側が同期出力へフォールバックする(#110)。`emit_async` は予約前後・送信前に async 設定を再確認し、async→sync 切替後は予約を解放して同期出力へ倒す。async→sync の configure / hot reload は旧 async キューを最大 200ms 排水(Flush barrier + `queue_count()==0` ポーリング)し、worker が停止・suspend 中なら後続の同期書き出しを同じ worker のキュー末尾へ直列化する(予約が 200ms 超残る場合の順序逆転に加え、`try_reserve` 後 `process.send(Record)` 前に producer が死亡すると所有者不明の予約が logger worker 再起動まで残り得るが、sync/configure/flush は 200ms 上限でブロックせず `flush` は False を返す)。同期 `flush` は live worker を排水して timeout まで `queue_count()==0` をポーリングし、関連する保留が無いときだけ True を返す。`log.lifecycle_info` はレベルしきい値だけを迂回する info 経路で、sync/async・queue_limit・worker fallback・ドロップ会計・JSON 形式・FIFO を通常ログと共有する。

NATS / MQTT Adapter は RootSupervisor の restart intensity から隔離されている。supervised なのは `NatsManager` / `MqttManager` actor(および destination session 用の `DestinationManager`)で、manager は source ごとに unlinked tracker を起動し、tracker が source worker を `spawn_unlinked` で起動・監視する(FFI 接続プロセスは worker が起動)。NATS / MQTT の Destination も、`DestinationManager` が接続 identity ごとに unlinked な永続 session を起動・監視し、active な `key -> Pid` map を不変値として persistent_term に公開する。session は manager の DOWN を監視して socket を閉じて終了し、死亡時は manager が 250ms〜5000ms の capped backoff で再起動する。broker 障害・再接続・worker の kill は worker / manager 内で処理され、RootSupervisor を再起動ループさせない。worker が落ちた場合は manager が capped backoff (250ms〜5000ms) で再起動する。Source の追加・削除・設定変更は manager が live config snapshot を定期照合して行う。NATS / MQTT の manager と worker は共通の実行基盤 (`source_manager.gleam` / `source_worker.gleam`) を共有し、reconcile 間隔・capped backoff・shutdown 停止・共通ログ/メトリクスを揃える。`source_worker` は `source_start` の連続失敗と異常終了した確立済み接続プロセスの再起動に 250ms〜5000ms の capped backoff を適用する(`source_start` 失敗は成功でリセット、接続プロセス異常終了は 10,000ms 以上の健全稼働後に連続失敗を 1 に戻す)。`source_start` 失敗は `source_error.SourceError`(`InvalidArguments` / `InvalidBrokerUrl` / `InvalidBrokerPort` / `UnsupportedBrokerScheme` / `Other(String)`)として型付きで扱い、`nats_ffi` / `mqtt_ffi` の薄いラッパーが FFI の理由バイナリをデコードする(#111)。`source_worker.SocketFailed` も `SourceError` を持ち、`*_error` ログの `reason` 文言は `source_error.message` で既存文言を完全維持する。FFI の直接返却形、`session_start`、one-shot `publish` は不変。NATS / MQTT Source の永続化は live Store のみ必須で、Metrics actor 不在時は計測だけ省略して継続する。NATS / MQTT の Erlang FFI は broker URL 解析・TCP/TLS connect・socket/backoff・publish error 変換・source control を `src/vectum_transport_ffi.erl` に共有し、プロトコル解析と接続ループだけを各 FFI に残す。FFI から届く生イベントと worker コマンドは `source_event.gleam` で必須フィールドと型を厳密に検証してデコードし、不正なものはデフォルト補完せず破棄する。source_manager は worker 起動全体を `shutdown.with_accept_guard` 内で shutdown フラグ再確認してから許可し、起動を許可した場合は worker より先に unlinked tracker を起動する。tracker が `task_started` で `active_tasks` 枠を確保してから worker を spawn・worker と manager を監視し、manager の accept guard は tracker の枠確保応答まで保持される。tracker は spawn 失敗時は worker を残さず、monitor 失敗や manager 死亡時は worker を停止・必要なら kill し、`run_guarded_value` の after で枠をちょうど 1 回解放する。graceful shutdown では manager が次の ≤200ms reconcile tick で shutdown を検知して worker に Stop を送り、worker は `with_accept_guard` 付きで元順の drop ログを出して終了し、`wait_for_drain` がその完了を待ってから `shutdown_complete` に進む。NATS と MQTT の manager は独立して共存し、互いの障害に影響しない。

設定も `config_store` が live snapshot として persistent_term に丸ごと保持する。起動時に `[log]` 設定を適用して `config_store.publish` で初期設定を公開し、Ingress はリクエスト冒頭、Dispatcher は tick 冒頭、DestinationManager / source manager は照合冒頭でそれぞれ 1 回読む。SIGHUP は RootSupervisor 配下の supervised reloader actor に直列化され、起動時に解決した設定パスを完全に read / parse / validate し、immutable 設定(`server.host` / `server.port` / `storage.path`)の差分がないことを確認したときだけ snapshot を atomic に差し替える。成功時は publish → `log.configure(next.log)` の順に適用し、失敗や immutable 拒否時は旧 log 設定を維持する。`config_reloaded` は新設定適用後に `log.lifecycle_info` で記録する(レベルしきい値だけを迂回する info 固定経路で旧/新レベルが `warn` / `error` でも出力され、新設定の sync/async・queue_limit・worker fallback・ドロップ会計・JSON 形式・FIFO を共有。戻り時点で新設定は適用済み、#40, #110)。reloader は起動時に自身の subject/pid を persistent_term に登録し、SIGHUP ハンドラは `request_reload_live` で生存確認して `ReloadWithAck(reply)` を送り、monitor 付きで最大 1000ms ack を待つ。reloader が未登録・死亡中(再起動ギャップを含む)か生存確認後に ack 前に落ちた場合は 50ms 待って現在の reloader へ 1 回だけ再試行し、ack 待ちタイムアウトは再試行せず、再試行も含め ack を得られない(未登録・死亡・タイムアウト・再試行中の DOWN)なら `config_reload_failed`(`reason = "reloader_unavailable"`) を出して旧設定を維持する。内部 API `request_reload` は `Reload` を送るだけ。監視木の構築に失敗した場合はサーバーは起動エラーで exit 1 する。

Dispatcher の空き枠計算は実行中ワーカー数(`active_workers`)に加えて spawn 予約(`pending_spawns`)も差引き、shutdown 中は reaper と新規 prune 開始を停止する。dispatcher は claim 時に宛先ごとの `claim_deadline_ms = now + max(実効タイムアウト, 0) + 2 * call_timeout_ms (10,000) + 1,000` を設定し、reaper は原則 `claim_deadline_ms <= now` で stale 判定する。`claim_deadline_ms` が NULL の legacy 行だけ宛先ごとの閾値 `now - updated_at >= max(2 * 実効タイムアウト, 10_000)` と config に無い宛先向けの `stale_after_ms(config)` フォールバックを使う(#106)。自動 prune は登録名で単一実行に制限された unlinked worker が 500 行バッチごとに実行し、`active_tasks` として shutdown の drain に含まれる。shutdown 中はバッチ境界で中断し、一時失敗時は 60 秒後に再試行する。手動 `vectum prune` も同じ `storage.call_prune_batch` を 500 行ずつループし(各バッチ独立コミット)、途中失敗時はコミット済みの部分件数を `failed to prune (partially deleted X deliveries and Y events): ...` に含めて exit 1 する(#106)。`--dry-run` は読み取り専用ストア(`mode=ro`)で単一の読み取りスナップショットの COUNT のみを行い、migrate・WAL 設定・新規 DB 作成をしない(DB が無ければエラー)。Dispatcher は claim tick の Error を `delivery_claim_failures_total`、reaper の storage エラーを `delivery_reap_failures_total`、prune の storage エラー/panic を `retention_prune_failures_total`(1 回の失敗 run につき 1 回、shutdown 中断は除外)、config reload 失敗を `config_reload_failures_total` に計上する(#111)。各成功バッチの削除件数はコミット直後に `retention_deleted_deliveries_total` / `retention_deleted_events_total` へ計上し、後続エラー・shutdown 中断・panic でもコミット済み件数をちょうど 1 回保持する。prune worker 登録成功時に gauge `retention_prune_in_flight` を `1`、guarded 実行の after(完了・panic)で `0` にし、`PruneSkipped` では変更しない(dispatcher 再起動をまたいで旧 worker が生きている間は `1` のまま)。`active_background_tasks` gauge は追加しない。Metrics actor 再起動で全カウンタ/gauge は 0 に戻る。

HTTP Destination の配送は `vectum_httpc_ffi` 経由の inets httpc で、既定プロファイルに初回のみ `{ipfamily, inet6fb4}` と `{max_sessions, 16}` を設定し、per-request の `socket_opts` を渡さないことで HTTP/1.1 keep-alive(接続再利用)を有効にする(#101)。dispatcher の既定並列度 8 を賄うため `max_sessions=16`(httpc 既定 2)とする。サーバが `Connection: close` を返す場合はリクエストごとに新規接続し、`autoretry=0` / `autoredirect=false` / タイムアウト / `Retry-After` / HTTPS の証明書・ホスト名検証は per-request のまま変えない。`public_key:cacerts_get()` は try/catch で保護し、OS CA ストアが欠落・取得不能な場合は空リスト `[]` にフォールバックして通常の `FailedToConnect`(retry 対象)にする。`verify_peer` とホスト名検証は有効のまま維持し、配送ワーカーを panic させない。`Retry-After` 走査は ASCII 大小文字非区別で不正 UTF-8 / 不正名ヘッダを無視する。

`storage` は SQLite の直列化境界として、retention 用索引に加えて運用 CLI の一覧クエリ用索引(`idx_events_source_received_at` / `idx_events_type_received_at` / `idx_deliveries_destination_updated_at` / `idx_deliveries_updated_at`)を migrate で冪等に作成し、`list_events` / `list_deliveries` をフィルタ条件に応じた動的 SQL + プレースホルダバインドにする(#101)。`prune_dry_run` は読み取り専用ストア(`storage.start_readonly`、checkpoint 済み DB は `mode=ro&immutable=1` で sidecar を作らず、活動中 WAL/journal は `mode=ro` で最新内容を読む)で `BEGIN DEFERRED` の読み取りスナップショットの `SELECT COUNT(*)` のみを行い、migrate・WAL 設定・新規 DB 作成・DELETE・write lock を取らない(DB が無ければエラー)。Storage actor の初期化・呼び出しタイムアウトはともに 10 秒で、読み取り専用接続にも `busy_timeout=5000` を設定する。各 RPC は `deadline_ms` を持ち、`rpc.gleam` の使い捨てリレー経由で応答を待つため、タイムアウト後の遅延応答を呼び出し側メールボックスに残さない。キュー内で期限切れの要求は実行せず `storage call timeout`(Event 読み出しは `EventUnavailable`)を返して DB を変更しない。coalesced `Accept` は期限切れ項目だけ個別に timeout 返信し、有効項目のみ commit する(全件期限切れならトランザクションなし)。`metrics.snapshot` と `destination_manager` の session 一覧・shutdown hook RPC も同じリレーを使う。

`events` には nullable な `envelope text` 列、`deliveries` には nullable な `claim_deadline_ms integer` 列を追加し、`deliveries.payload` / `events.envelope` / `deliveries.claim_deadline_ms` の追加は共通の `storage.ensure_column`(`ensure_text_column` ラッパーを含む)が `pragma table_info` で確認して `ALTER TABLE` する(#108,#111)。別プロセスが同時 migrate して ALTER がエラーになった場合は `pragma table_info(table)` を再確認し、対象列が存在すれば冪等成功、存在しなければ元の ALTER エラーを返す(再確認クエリ自体の失敗も元の ALTER エラーを返す)。判定は純関数 `ensure_column_after_alter_error` に分離し、エラーメッセージ文字列・ロケールに依存しない。table / column / alter SQL は内部の固定識別子のみを使う。既存行は NULL のままバックフィルせず、旧行は配送時に `get_event` + Envelope 再構成へフォールバックする。新規受理・replay は Event ごとに 1 回だけ Envelope JSON を保存し、配送時は `get_event_body` が保存済み文字列をそのまま返す(payload/metadata を解析しない)。`delivery.build_outgoing_snapshot` と組み合わせ、`deliveries.payload` がある配送は Event row を読まず自己完結した snapshot で配送する。`claim_deadline_ms` は claim 時点の `now + 実効 timeout + 2×call_timeout_ms(10 秒)+ 1000ms` を保存し、mark_success / mark_retry / mark_dead / retry_dead / recover / reaper で NULL に戻す。reaper は非 NULL 行を `claim_deadline_ms <= now` で判定し、legacy NULL 行だけ従来の宛先別閾値/fallback を使う(健全な遅い worker や hot reload の timeout 短縮で live claim を reap しない)。

Storage のバッチ受理 `accept_many` は正常項目を 1 トランザクションで commit し、制約エラー時のみ全体 rollback 後に元の順序で 1 件ずつ再実行して正常項目だけ commit する(非制約エラーは rollback して外側 Error、commit なし)。Storage actor は単発 `Accept` に続く mailbox 内の連続 `Accept` を追加タイマーなしで最大 32 件まで取り込み、1 回の `accept_many` にまとめる。非 Accept メッセージに当たったら batch commit 後に処理して到着順を保つ(#109)。Source worker は受信メッセージを最大 32 件 / 4 MiB / 2 ms でまとめて `ingest.persist_many` → `call_accept_many` に渡し、各項目の normalize・拒否・ログ・metrics は従来どおり 1 件ずつ処理する(#109)。Storage actor は coalesced Accept 内の期限切れ項目を個別に `storage call timeout` として返し、有効項目のみ 1 トランザクションで commit する(全件期限切れならトランザクションを開かない)。Source batch flush は `with_accept_guard` 取得後に停止フラグを確認する。Source worker の永続化は Store のみ必須で、Metrics actor 不在時は計測だけ省略する(拒否ログは維持)。shutdown 中の Stop / ManagerDown は pending を元の受信順で `drop_batch` し項目ごとの drop ログを残す(shutdown 外の hot reload / plain stop は記録しない)。

NATS / MQTT Source の接続プロセスは owner worker のメールボックス長を監視し、high watermark (128) 以上で `{active, once}` の再設定を止めて受信を一時停止し、worker が各 Raw イベント処理後(厳密デコード破棄を含む)に `resume` を送り、low watermark (64) 以下で再開する(#103)。一時停止中もソケットバッファ/パーサ状態と FIFO 順序を保持し、stop / owner DOWN / `max_bytes` 変更 / MQTT `mqtt_ack` / keepalive は処理する。TCP/TLS 接続には `send_timeout`(Source 既定 5000ms)と `send_timeout_close` を設定し、宛先 publish は `timeout_ms` の残り予算を各送信に反映する。エラー終了時は `linger {true, 0}` + 短い `send_timeout` で abortive close する。MQTT の一時停止中は keepalive 間隔ごとに未読 PINGRESP の有無に関わらず `PINGREQ` を送り続け、PONG タイムアウト判定を抑止する。active の keepalive も絶対 deadline で管理し、連続受信や queued ACK で PINGREQ 送信・PONG timeout が遅延しない。resume 時は待機中 `PINGREQ` の送信時刻基準を現在時刻へリセットし、NATS の pause からの resume でも待機中 PING の基準時刻を現在時刻へ更新する。

Destination 単位の Supervisor ではなく、共有 worker pool + SQLite claim を採用している。詳細は [decisions.md](./decisions.md)。

ある worker のクラッシュは他 Destination の claim を止めない。Logger / Metrics / Storage / DestinationManager / Dispatcher が落ちた場合は Supervisor が再起動する(既定の許容は 5 秒あたり 10 回)。超過すると Supervisor 自身が終了するためプロセス全体が停止する(単一ノード前提)。

プロセス起動時は `delivering` を `pending` に戻し、未完了配送を再開する。この全件復旧は起動時に一度だけ行う。Storage actor の再起動では復旧せず、滞留は reaper が拾う。

## 実装モジュール

過剰な階層は避け、`src/vectum/` 直下に置く。

| モジュール | 責務 |
| --- | --- |
| `event` / `id` / `clock` | Envelope、UUID v7、時刻 |
| `filter` / `route` | フィルタ AST、ルーティング、transform 込みの destination 計画(Int/Float exact 比較、range は Int/Float のみ、非空 dotted filter path 検証) |
| `transform` | 宣言的な Event Transformation の検証・適用(純関数、#35) |
| `config` | TOML パースと検証 |
| `config_store` | live Config snapshot と supervised reloader による SIGHUP hot reload の直列化(`ReloadWithAck` の 1000ms ack 待ち + 未登録/死亡/DOWN 時の 1 回再試行、タイムアウトは再試行なし)。成功時は publish → 新 `[log]` 設定適用 → `log.lifecycle_info` で `config_reloaded`(info、level しきい値対象外、新設定の async/queue/fallback/drop に従う)(#40,#110) |
| `rpc` | 使い捨てリレー経由の監視付き RPC 呼び出し。タイムアウト時の遅延応答を呼び出し側メールボックスに残さない |
| `hmac` / `bearer` / `retry` | 署名、Bearer 検証、backoff |
| `storage` | SQLite と Delivery 状態。`AcceptItem` / `accept_many`、envelope snapshot、`claim_deadline_ms`、prune/reaper、actor coalescing、RPC 期限切れ処理、`ensure_column` の ALTER エラー後 `pragma table_info` 再確認(#101,#106,#108,#109) |
| `replay` | 保存済み Event の clone と現行ルート再評価(#32) |
| `accept` | 正規化と受理判定 (HTTP / NATS / MQTT 共通) |
| `ingest` | Transport 非依存の永続化・metrics・受理ログ。Metrics actor 不在時は計測だけ省略する optional 版(`persist_many_optional` / `reject_optional`)を source が使う |
| `delivery` / `dispatcher` | HTTP / NATS / MQTT 配送と claim loop。`build_outgoing_snapshot`、claim 期限付き claim、宛先別 reaper(legacy NULL fallback)、自動 prune とコミット済みバッチ metrics 保持 (#35,#106) |
| `destination_manager` / `destination_connections` | NATS / MQTT 永続接続 session の照合・管理と production 送信入口 (#107) |
| `ingress` | HTTP API。`/health` は依存を解決せず常に 200、`/ready` は shutdown フラグと live Store ping のみで判定、その他は config/store/metrics を解決 |
| `nats_ffi` / `nats_source` / `nats_manager` | Core NATS クライアント FFI、source worker、source 管理 (#34) |
| `mqtt_ffi` / `mqtt_source` / `mqtt_manager` | MQTT 3.1.1 クライアント FFI、source worker、source 管理 (#33) |
| `source_manager` / `source_worker` / `source_event` | NATS / MQTT 共通の source 管理・worker 実行基盤と FFI イベント厳密デコーダ (#95)。接続プロセス異常終了は 250..5000ms capped backoff(10 秒以上生存で連続失敗リセット)、Metrics actor 不在時は Store 必須で計測省略、worker 起動は `with_accept_guard` 内で shutdown を再確認し、worker より先に起動する tracker が `task_started` で `active_tasks` を所有して spawn/監視、guarded after で 1 回解放する(起動失敗・manager 死亡でも枠を残さず graceful shutdown の drain が Stop/drop ログ/終了を待つ) |
| `source_error` | NATS / MQTT `source_start` の型付きエラー (`InvalidArguments` / `InvalidBrokerUrl` / `InvalidBrokerPort` / `UnsupportedBrokerScheme` / `Other(String)`) と既存文言への変換 (#111) |
| `publish_error` | NATS / MQTT publish FFI の型付きエラー (`Timeout` / `Permanent` / `Retryable`) 境界 (#96) |
| `vectum_transport_ffi.erl` | NATS / MQTT FFI 共有の broker URL 解析・TCP/TLS connect・socket/backoff・publish error 変換・source control ヘルパー (#99)。IPv6 literal は `inet6`、session send は per-request deadline(成功時 5000ms 復帰)、receive timeout は OTP 最大へ clamp |
| `vectum_destination_ffi.erl` | 永続 session の接続 identity ハッシュ key、session map/manager の persistent_term、stop/retire、post-drain shutdown hook (#107) |
| `metrics` / `log` / `log_worker` | 観測。レベルフィルタ、同期/非同期ログ、有界キューと supervised logger worker(#110)、emit 時の async 再確認、async→sync 切替時の 200ms 排水と Flush/queue_count ポーリングによる同期直列化(200ms 超の予約残存時は順序逆転、`try_reserve` 後 `process.send` 前死亡では予約が worker 再起動まで残り得るが呼び出しは 200ms 上限/`flush` False の既知残差)。`log.lifecycle_info` はレベルしきい値だけを迂回し他経路を共有。背景失敗カウンタと prune in-flight gauge (#111) |
| `vectum_log_ffi.erl` | ログ設定・atomics のキュー/ドロップカウンタ・logger 登録 (#110) |
| `registry` / `supervisor` | actor 参照の共有と監視木 |
| `cli` / `app` | CLI と起動。TSV 制御文字の可逆エスケープ、`prune --dry-run` の読み取り専用ストア(checkpoint 済み DB は `mode=ro&immutable=1` で sidecar 非作成、活動中 WAL/journal は `mode=ro`) |

Basic Replay は HTTP Ingress を経由せず、`storage` から保存済み Event を読み出して `route.plan_deliveries` で現行ルール(フィルタ・condition・transform)を再評価し、`storage.accept_with_payloads` と同じトランザクションで新しい Event と pending Delivery を書き込む(新規 Event の `events.envelope` も保存される)。元の Event / Delivery は変更しない。`storage.get_event` / `call_get_event` は型付きの `EventReadError` (`EventNotFound` / `EventCorrupt(detail)` / `EventUnavailable(error)`) を返し、`replay`・`dispatcher`・`events show` は SQLite のエラー文字列ではなくこの型で欠損/破損/障害を分岐する。`EventCorrupt.detail` は固定の非漏洩メッセージ(`event payload is not valid JSON` / `event metadata is not a JSON object of strings`)で、corrupt/unavailable は成功扱いにしない(#98)。

Event Transformation(#35) は `transform` の純関数と `route.plan_deliveries` で構成し、Transport Adapter に依存させない。受理時(HTTP Ingress なら `accept.normalize`、NATS Source なら `accept.normalize_nats`、MQTT Source なら `accept.normalize_mqtt`)に route ごとの変換を適用して destination ごとの outbound Envelope JSON を作り、`storage.accept_with_payloads` が元 Event と一緒に `deliveries.payload` へ保存する。Dispatcher は `deliveries.payload` があれば Event row を読まずに `delivery.build_outgoing_snapshot` で組み立てて HTTP POST / NATS publish / MQTT publish する。payload が無ければ `storage.call_get_event_body` で保存済み Envelope(legacy row は元 Event から再構成)を取得する。変換ロジックを Transport 側に持たない。変換失敗や destination 衝突は受理前に `422` で拒否される。新規 row では保存済み Envelope が配送の正となり、payload/metadata が後から破損しても変換なし配送は継続する。保存済み envelope 自体が非 JSON の場合は文字列をそのまま返し、型として decode できない場合は `EventUnavailable` として retry 対象にする(#108)。

## NATS Adapter (#34)

`src/vectum_nats_ffi.erl` は外部依存なしの最小 Core NATS クライアント(Erlang `gen_tcp`/`ssl` + OTP `json`)。NATS Source の接続プロセスは INFO → CONNECT → SUB → PING/PONG を処理し、部分/連結 TCP フレームをストリーム解析する。切断時は capped exponential backoff (500ms〜5000ms) で再接続して再 SUB する。受信 MSG は owner の Gleam worker へ渡され(FFI イベントは `source_event` で厳密にデコード)、`accept.normalize_nats` → `route.plan_deliveries` → `ingest.persist_many`(source batch、最大 32 件 / 4 MiB / 2 ms)を経て HTTP と同じ SQLite transaction・metrics・ログで永続化される(#109)。metadata には `nats.subject` / 任意で `nats.reply` / `nats.queue_group` が小文字キーで入る。broker URL の解析は config/MQTT と同じ規則(credentials・query・fragment・`/` 以外の path を拒否、末尾 `/` は許容)で、FFI を直接呼ぶ場合も同じ検証を通る(#99)。NATS プロトコルの control line は 1 MiB (`MAX_LINE_BYTES`、CRLF を除く) 上限で、CRLF が既にバッファ済みでも分割でも適用する。ちょうど MAX の行は `\r`/`\n` が分割到着して `\r` が MAX+1 byte 目で一時待機していても受理し、MAX 超過は `protocol: control line too long` として拒否する(source / one-shot / session の各パーサ)。server `-ERR` の不正 UTF-8 バイトは線形時間 sanitizer(valid run を slice、連続不正バイトをまとめた `?`)で置換して分類しパーサを panic させない。IPv6 literal host は `inet6` で接続する。

NATS Destination は production では `destination_connections.send` 経由で永続 session に配送される(#107)。接続 identity は `protocol + broker + credentials` の SHA-256 ハッシュ key で管理し(secret は key・ログ・診断に出さない)、subject / timeout は per-request として同じ session を多重化する(最大 256 pending、超過は即 retryable)。各 publish と barrier の `PING` 送信は per-request deadline の残り予算を socket `send_timeout` として都度使い(送信タイムアウト時は該当 publish を `Timeout`、abortive close 後に残り pending を `connect: timeout` retryable にして backoff 再接続、成功時は通常 5000ms に戻す)。各 publish は `PUB` + `PING` の FIFO barrier で PONG と対応付け、keepalive PING(15 秒 / PONG timeout 10 秒)と server PING への PONG を処理する。active 接続の `-ERR` は最古の未確認 publish へ帰属し、retryable の場合は切断により残りの pending も retryable になる。handshake 認証失敗は failed_permanent とし設定/key 変更まで permanent を返す。接続確立後の subject-scoped publish permission `-ERR` は最古の未確認 publish だけを permanent にして session は active のまま他 subject を継続し、active 接続中の接続レベル認証エラーなどその他の `-ERR` は retryable として再接続する(資格情報が拒否され続ければ次の handshake で failed_permanent)。server close は通常再接続。server `max_payload` 超過は従来どおり permanent。deadline 超過時は late PONG を誤対応付けせず切断・再接続し、期限切れ項目を `Timeout`、他を retryable で失敗させる。session は 500ms〜5000ms の capped backoff で再接続し、backoff 中の新規 request は即 retryable、ハンドシェイク中の request は deadline まで待機する。handshake 認証失敗は session を failed_permanent 状態にし、設定/key 変更または再作成まで permanent を返す。publish 結果は既存の `delivery.nats_send_result` で `Published` / `TimedOut` / `PermanentFailure` / `ConnectFailed` に写像し、`nats_publish_failed` の名前・フィールド・文言を維持する。`delivery.send` / `send_nats` の one-shot API はテスト・互換用に残る。session の起動・削除・retire は `DestinationManager` が 200ms 間隔で照合し、retire は in-flight を deadline まで完了させて grace(最大 30 秒)後に kill、shutdown は drain 後の post-drain hook で残り猶予内に停止する。Core NATS 自体は永続化も Ack も持たないため、Vectum の at-least-once 保証は「受理済み Event を dead-letter になるまで再試行する」ことで実現し、再送時の重複は Consumer が Envelope の `id` で冪等処理する前提。

NATS Source の接続プロセスも共通の owner-mailbox バックプレッシャー(high=128 / low=64)と socket 送信タイムアウト / abortive close を適用する(#103)。一時停止中も stop / owner DOWN / `max_bytes` / keepalive PING 送信を処理し、broker 切断や PONG 応答は低水位到達まで遅延し得る。

## MQTT Adapter (#33)

`src/vectum_mqtt_ffi.erl` は外部依存なしの最小 MQTT 3.1.1 クライアント(Erlang `gen_tcp`/`ssl`)。CONNECT / CONNACK / SUBSCRIBE / SUBACK / PUBLISH / PUBACK / PINGREQ / PINGRESP / DISCONNECT を扱い、部分・連結 TCP フレームをストリーム解析する。QoS 0/1 のみ対応し、QoS 2 は設定エラーかつ受信時はプロトコルエラーとして切断する。予約 QoS 3 の PUBLISH と上限超過の非 PUBLISH フレームもプロトコルエラーとして切断・再接続する。Source の接続プロセスは clean session で接続し、設定 QoS で購読して、切断時は capped backoff (500ms〜5000ms) で再接続・再購読する。handshake 中は SUBACK 前の有効 PUBLISH を per-frame 64 KiB(`HANDSHAKE_FRAME_LIMIT`)に加え aggregate 64 KiB(PUBLISH body 合計)・1024 frames 上限でバッファし、SUBACK 後に 1 回の iolist 結合で active parser へ replay する(aggregate 超過は `protocol: pre-SUBACK buffer too large`、不正/per-frame 超過 frame は handshake error)。keepalive は絶対 deadline 管理で PINGREQ を送り、PINGRESP が返らなければ再接続する。MQTT の topic / client_id / username / password は UTF-8 65535 bytes 以下に制限し、超過は設定/FFI で拒否する。接続プロセスの owner が死んだ場合はソケットを閉じて終了する。バックプレッシャーで読み取り一時停止中は keepalive 間隔ごとに未読 PINGRESP の有無に関わらず PINGREQ を送り続け、PONG タイムアウト判定を抑止する。resume 時は待機中 PINGREQ の送信時刻基準を現在時刻へリセットする。

受信 PUBLISH は owner の Gleam worker (`mqtt_source.gleam`) へ渡され、`accept.normalize_mqtt` → `route.plan_deliveries` → `ingest.persist`(バッチ時は `ingest.persist_many`)を経て HTTP / NATS と同じ SQLite transaction・metrics・ログで永続化される。Source worker は受信メッセージを最大 32 件 / 4 MiB / 2 ms にまとめて永続化し、QoS 1 PUBACK は commit 後(または恒久的な拒否の確定後)にのみ返す。commit 失敗・外側 storage エラー・panic・shutdown 時は ACK しない。metadata には `mqtt.topic` / `mqtt.qos` / `mqtt.retain` が小文字キーで入る。QoS 1 の PUBACK は永続化成功、または invalid JSON / missing type / no route / transform 失敗 / oversize などの恒久的な拒否が確定してから返す(poison メッセージの反復処理を避ける)。shutdown 中の破棄、storage 障害、panic 時は ack しない。payload 上限は `[server].max_body_bytes` で、上限超過の PUBLISH はペイロードをバッファせず読み捨てて拒否する(非 PUBLISH フレームの過大 remaining length はプロトコルエラーとして切断・再接続)。clean session のため Stop / ManagerDown / hot reload / shutdown / storage 利用不可 / persist 失敗で ACK しなかった QoS 1 PUBLISH や pending batch は失われ得て broker 再配信は保証されない(at-most-once 的な既知の制限)。受理後の配送は at-least-once。

MQTT Destination は production では `destination_connections.send` 経由で永続 session に配送される(#107)。接続 identity は `protocol + broker + credentials + client_id 指定有無/値 + keepalive` の SHA-256 ハッシュ key で管理し(secret は key・ログ・診断に出さない)、topic / QoS / retain / timeout は per-request として同じ session を多重化する(最大 256 pending、超過は即 retryable)。clean session の CONNECT で接続し、client_id 未指定時は session ごとに 1 回 `vectum-dst-*` を生成して再接続でも維持する。CONNACK 4/5(認証・権限)は failed_permanent として permanent、1〜3 や接続断は retryable。QoS 1 は 1..65535 の一意 packet ID を PUBACK まで保持し、切断時は未確認を retryable にする。QoS 0 は `PUBLISH` + `PINGREQ/PINGRESP` barrier で確認する。publish と PUBLISH/PINGREQ 送信は per-request deadline の残り予算を socket `send_timeout` として都度使い、送信タイムアウト時は該当 publish を `Timeout`、abortive close 後に残り pending を `connect: timeout` retryable にして backoff 再接続、成功時は通常 5000ms に戻す。keepalive PINGREQ/PINGRESP を送受信し、QoS 2 は従来どおり permanent 拒否。結果は既存の `delivery.mqtt_send_result` で写像し、`mqtt_publish_failed` の名前・フィールド・文言を維持する。`delivery.send` / `send_mqtt` の one-shot API はテスト・互換用に残る。MQTT 3.1.1 は broker 側の永続化を前提にしないため、配信保証は Vectum の受理・再試行による at-least-once で、QoS 1 の retry による重複は Consumer が Envelope の `id` で冪等処理する前提。QoS 0 は broker 層で at-most-once、retained message の保存・配信は接続先 broker の挙動に従う。

MQTT Source は `MqttManager` 配下で source ごとに unlinked worker として起動され、live config の追加・削除・broker/topic/qos/credentials 変更を 200ms 間隔の照合で反映する。受信は source batch(最大 32 件 / 4 MiB / 2 ms)で永続化し、QoS 1 ACK は commit 後または恒久的な拒否の確定後にのみ返す(#109)。broker 障害・worker kill は HTTP Ingress / Dispatcher / Storage / NATS Adapter に影響せず、manager が capped backoff で worker を再起動する。`mqtts://` はシステム CA での `verify_peer` + ホスト名検証を行い、TLS 検証はテスト用 TLS 終端プロキシとテスト CA 注入で自動テストしている(詳細は [security.md](./security.md) / [decisions.md](./decisions.md))。MQTT Source も共通の owner-mailbox バックプレッシャー(high=128 / low=64)を適用し、一時停止中も stop / owner DOWN / `max_bytes` / `mqtt_ack` / keepalive を処理する。一時停止中も keepalive 間隔ごとに PINGREQ を送り続け、outstanding PINGREQ のタイムアウトは抑止する。resume 時に待機中 PINGREQ の基準時刻をリセットする(#103)。
