# 仕様準拠状況（v0.1）

結論: **v0.1 必須機能は満たしている。** 製品として起動・受理・配送・retry・dead-letter・CLI は動く。カスタム Source path も実装済み(#39)。

対象仕様は [docs/](./README.md) 配下の文書です。

## 必須機能

| 機能 | 状態 | 備考 |
| --- | --- | --- |
| HTTP Event Ingress | 満たす | `POST <source.path>` (既定 `/events/:source`)。永続化後に 202 |
| HTTP Destination | 満たす | POST + Envelope |
| JSON Event | 満たす | |
| Common Event Envelope | 満たす | `id` / `source` / `type` / `time` / `data` / `metadata` |
| Source Identification | 満たす | 既定は URL の `:source`。Source に `path` を指定すると任意のパスで受ける |
| Event Type Identification | 満たす | header / JSON / 固定値 |
| Declarative Routing | 満たす | TOML `[[routes]]` |
| Field Filtering | 満たす | Data の dotted path と `metadata.` プレフィックスによる Metadata 条件 |
| Fan-out | 満たす | 複数 Destination + dest 重複排除 |
| Retry | 満たす | exp backoff + equal jitter。有効な `Retry-After` はサーバ指定時刻で上書き(#37) |
| Timeout | 満たす | Destination または `[delivery].timeout_ms` |
| Dead Letter | 満たす | CLI から list / retry / delete |
| At-least-once Delivery | 満たす | 起動時に `delivering` を復旧 |
| SQLite Persistence | 満たす | 受理と Delivery 作成は同一 txn |
| HMAC Verification / Signing | 満たす | Source / Destination |
| Bearer Token 認証 | 満たす | Source 受信検証 / Destination 送信ヘッダ。HMAC 併用時は AND(#38) |
| Metrics | 満たす | 名前は実装判断どおり。背景失敗カウンタと prune in-flight gauge を含む(#111) |
| TOML Configuration | 満たす | 起動時検証あり。SIGHUP で hot reload (#40) |
| CLI Operations | 満たす | コマンド名は `vectum`。`prune --json` / `--progress` を含む(#111) |
| NATS Source / Destination Adapter | 満たす | Core NATS(#34)。NATS → Vectum → HTTP / HTTP → Vectum → NATS、再接続・再購読、障害隔離 |
| NATS JetStream | 対象外 | Core NATS のみ。永続化 / Ack / consumer group は未対応 |
| MQTT Source / Destination Adapter | 満たす | MQTT 3.1.1 QoS 0/1 (#33)。MQTT → Vectum → HTTP / HTTP → Vectum → MQTT、再接続・再購読、障害隔離 |
| MQTT 5 / QoS 2 / persistent session / Will | 対象外 | MQTT 3.1.1 の QoS 0/1 のみ実装。QoS 2 は設定エラー、受信時の QoS 2 / 予約 QoS 3 PUBLISH はプロトコルエラーで切断。clean session のみで MQTT プロトコルとしての persistent session (clean session=false) / Will は未実装(Vectum 側の永続 destination 接続 session は実装済み、#107) |
| Web UI | 対象外 | 未実装で正しい |
| SQS / Kafka / WS | 将来 | 未実装で正しい |
| Distributed Cluster | 将来 | 未実装で正しい |

## 満たしている詳細

- 未知 Source は 404。HMAC / Bearer 認証の失敗は 401。Payload 超過は 413。`Content-Type` が `application/json` でない場合は 415、JSON 不正は 400(#38)。HTTP の `Content-Length` は必須で、欠落 411 `length required`、空・非数値・負数・0・カンマ区切り・宣言長超過バッファ 400 `invalid content-length`、上限超過 413 `payload size exceeded`、切り詰め/読取エラー 400 `invalid json`。任意の `Transfer-Encoding` は拒否し、`chunked` を含めば 413 `payload size exceeded`、非 chunked は 400 `invalid transfer-encoding`。重複 `Content-Length` は Mist 6.0.3 の同名ヘッダ last-wins 畳み込みにより最後の値のみ検証される既知の残差がある(同じ値の重複や、最後の値が検証と body 長に一致する衝突重複は受理され得る。`validate_content_length` 自体は複数ヘッダ値を拒否する)。フレーミング段階のエラー応答は `connection: close` を付けて接続を閉じ、未読 body / 遅延・pipelined リクエストを処理しない。Mist internals の bounded exact reader で宣言長ちょうどを読む
- Source に `path` を設定するとそのパスで受信(既定は `/events/<name>`)。他 Source のパス・未知パスは 404(#39)
- フィルタ演算子 `eq` / `neq` / `gt` / `gte` / `lt` / `lte` / `contains` / `exists` / `not_exists`、dotted path。`[[routes.filters]]` は AND 結合。OR / ネスト条件は排他の `[routes.condition]`(op = `all` / `any`、最大 4 段、短絡評価)で表現(#36)
- `metadata.<key>` パスで HTTP ヘッダ由来の Metadata をフィルタできる
- 2xx 成功、408 / 429 / 5xx / timeout / 接続失敗は retry、その他 4xx / 3xx は dead letter
- retry 対象の応答では `Retry-After`(delta-seconds / HTTP-date)を尊重する。有効なら backoff・jitter なしでサーバ指定時刻に次回試行、上限 24h 超過はクランプして `last_error` に記録。不正・欠落は backoff へ、過去の HTTP-date は即時(#37)
- payload が無い配送の Event 取得失敗や未知 Destination などの内部エラーも同じ backoff / `max_attempts` を適用する(payload snapshot がある配送は Event row を読まない)
- Destination へ `X-Event-Id`、`Idempotency-Key`、`User-Agent: vectum/0.1.0` を付与
- SIGTERM / SIGINT で受付停止(503)→ 実行中ワーカー・spawn 予約・非同期タスク・in-flight 受付の完了待ち → destination session 停止 → `shutdown_complete` → async ログ flush(`min(残り猶予, 2000ms)`)→ 終了。猶予は `VECTUM_SHUTDOWN_GRACE_MS`(既定 10 秒)。HTTP 受付と source batch flush は `with_accept_guard` 取得後に停止フラグを確認する
- Logger / Metrics / Storage / DestinationManager / Dispatcher / Reloader / NatsManager / MqttManager を static_supervisor(one_for_one, permanent)配下に置き、クラッシュ時に自動再起動する。参照は registry 経由で共有し、NATS / MQTT source worker / FFI 接続プロセス / destination session は unlinked で manager が管理する
- 実行中に滞留した delivering を dispatcher の reaper が定期的に検出して pending に戻す(通常は claim 時の `claim_deadline_ms = now + 実効 timeout + 2×10,000ms + 1,000ms` と比較し、`claim_deadline_ms` が NULL の legacy 行だけ宛先別閾値 `now - updated_at >= max(2 * 実効タイムアウト, 10,000)`、削除済み宛先は最大実効タイムアウト×2・最低 10 秒のフォールバック、#106)
- `GET /health`、`GET /ready`、構造化 JSON ログ。`[log]` で `level`(`debug` / `info` / `warn` / `error`、既定 `info`)、`async`(既定 `false`)、`queue_limit`(1..65536、既定 1024)を設定でき、同期出力の書式を維持しつつ非同期時は有界キュー・drop-new・`log_dropped` 通知・supervised logger worker・同期フォールバック・shutdown flush を提供する(#110)。`emit_async` は予約前後・送信前に async 設定を再確認し、async→sync 切替時は 200ms 排水と Flush/`queue_count()==0` ポーリングで同期直列化する(200ms 超の予約残存時は順序逆転の既知残差)
- バックグラウンド失敗メトリクスと prune gauge を実装(#111): counter `delivery_claim_failures_total`(dispatcher claim tick Error)、`delivery_reap_failures_total`(reaper storage Error)、`retention_prune_failures_total`(prune の storage Error または panic を 1 失敗 run につき 1 回、shutdown 中断は除外)、`config_reload_failures_total`(`invalid_config` / `immutable_change` / `reloader_unavailable`、Metrics actor が無い場合は no-op)と gauge `retention_prune_in_flight`(worker 登録成功時 1、guarded after で 0、`PruneSkipped` では変更せず dispatcher 再起動をまたいで旧 worker 生存中は 1 のまま)。Metrics actor 再起動でカウンタ/gauge は 0 に戻る。`active_background_tasks` gauge は追加しない
- Read-only 運用 CLI(`status` / `events list|show` / `deliveries list|show`)。読み取り専用接続 (`storage.start_readonly` / `connect_readonly`)で開き migrate せず SELECT のみで状態を変えない。checkpoint 済みで非空の `-wal` / `-shm` / `-journal` が無い DB は `mode=ro&immutable=1` で sidecar を作らず、未 checkpoint の WAL など活動中 sidecar がある場合は `mode=ro` で最新内容を読む(SHM を必要に応じ利用・作成)。`prune --dry-run` も同じ読み取り専用ストアで migrate・WAL 設定・新規 DB 作成を行わない(DB 欠落時は失敗し sidecar を作成しない)。`--limit` 既定 50・上限 1000。存在しない ID は非 0 終了(#31,#82)
- Basic Replay を実装: `vectum events replay <event-id>` は保存済み Event を新しい Event ID / 時刻で clone し、metadata.replayed_from に元 Event ID を記録して現行の routes を再評価した pending Delivery を元 Event / Delivery を変更せず追加する。元 source 不在・一致 destination 0 件・保存 Event の decode 不能は書き込み前にエラー終了する。replay は非冪等で重複可能性がある(at-least-once)(#32)
- 自動 retention と手動 prune を実装: `[retention]` の保持日数(0 は無期限保持)を過ぎた terminal な Delivery(`succeeded` / `dead_letter`)と孤児 Event を削除する。dispatcher は起動後の最初の tick で 1 回、以降 1 時間に最大 1 回、有界バッチに分割して自動実行する。手動の `vectum prune` も同じ 500 行バッチを独立トランザクションでループし、途中失敗時はコミット済み部分件数を表示して exit 1 する(#106)。`--dry-run` は読み取り専用ストア(`storage.start_readonly`、checkpoint 済みは `immutable=1` / 活動 WAL 等は `mode=ro`)で migrate・WAL 設定・新規 DB 作成を行わず、読み取りスナップショットで件数のみ集計する(DB が無ければエラー。checkpoint 済み DB では sidecar を作成しない)。各成功バッチの削除件数はコミット直後にメトリクスへ計上し、後続エラー・中断・panic でも保持する。`--json` は dry-run / live / retention 未設定 0 件を同じ 1 行 JSON 形状で stdout に出力し、`--progress` は live の成功バッチごとの累計件数を stderr に出力する(dry-run は no-op、他コマンドでは拒否、#111)。`pending` / `delivering` / `retry_scheduled` は対象外(#30,#80,#106,#111)
- Event Envelope snapshot を Event ごとに `events.envelope` へ永続化し、配送時は保存済み Envelope を再利用する(#108)。`deliveries.payload` がある配送は Event row を読まず自己完結 snapshot で配送し、payload が無い配送は `get_event_body` が新規 row の snapshot(legacy row は従来再構成)を返す。既存 DB は nullable 列を冪等追加しバックフィルしない。新規 row は snapshot が正で payload/metadata 破損でも配送を継続し、非テキスト envelope は `EventUnavailable` として retry、legacy row の破損は `EventCorrupt` を維持する
- 受理バッチ(group commit)を実装(#109): Storage の `accept_many` は正常項目を 1 トランザクションで commit し、制約エラー時のみ元の順序で 1 件ずつ再実行して正常項目だけ commit、非制約エラーは全件 rollback して外側 Error を返す。NATS / MQTT Source worker は最大 32 件 / 4 MiB / 2 ms の batch を `ingest.persist_many` で永続化し、項目ごとにログ・metrics を 1 回出し、MQTT ACK を commit 後(または恒久的拒否の確定後)に返す。HTTP の Storage actor は追加入力タイマーなしで連続 `Accept` を最大 32 件 coalesce し、`202` は durable commit 後を維持する
- `source_start` の型付きエラー境界を実装(#111): `source_error.SourceError`(`InvalidArguments` / `InvalidBrokerUrl` / `InvalidBrokerPort` / `UnsupportedBrokerScheme` / `Other(String)`)と `decode` / `message` を追加し、NATS / MQTT の `nats_ffi` / `mqtt_ffi` ラッパーが FFI の理由バイナリをデコードする。`source_worker.SocketFailed` は `SourceError` を持ち、`*_error` の `reason` 文言と start failure backoff は従来どおり。Erlang FFI の直接返却形、`session_start`、one-shot `publish` は不変
- 並行 migration の競合耐性を実装(#111): `storage.ensure_column` を `deliveries.payload` / `events.envelope` / `deliveries.claim_deadline_ms` で共用し(`ensure_text_column` は薄いラッパー)、`pragma table_info` 後に別プロセスが ALTER して `duplicate column name` が返った場合は大文字小文字を無視して冪等成功として扱う。それ以外のエラーはそのまま返す(SQLite の英語エラーメッセージ文字列への依存あり)。table / column / alter SQL は内部固定識別子のみ
- 宣言的 Event Transformation を実装: `[routes.transform]` で rename / map / select / drop / set(静的値)/ event type mapping を設定できる。任意コード実行はなし。変換は Routing Core の純関数で Event `data` と Envelope `type` にのみ適用し、元 Event は SQLite の `events` に保持、変換後 outbound Envelope JSON は Delivery ごとに `deliveries.payload` へ snapshot 保存する(既存 DB は migrate で nullable 列を追加)。フィルタは変換前 Event で評価。同一 destination に複数 route がマッチする場合は変換後 Envelope が同一なら重複排除、異なる場合は `422` で拒否。設定不正は起動時 / validate で失敗、実行時変換失敗・destination 衝突は永続化前に `422` で拒否して `event_rejected` / `events_rejected_total` で観測する。`events replay` も現行 transform を再評価し、失敗時は書き込み前にエラー終了する(#35)
- Configuration Hot Reload を実装: サーバーへ SIGHUP を送ると起動時に解決した設定パスを読み直し、新しい TOML を完全に read / parse / validate してから live snapshot を atomic に差し替える。sources / destinations / routes / delivery / retention / `[log]` / `server.max_body_bytes` を再起動なしで反映し、invalid config・secret env 欠落・immutable 設定(`server.host` / `server.port` / `storage.path`)変更では旧設定を維持して `config_reload_failed` を出す。成功は `config_reloaded` で観測でき、secret 値はログに出さない。`[log]` は publish 後に適用してから記録し、failed / immutable 時は旧設定を維持する(#110)。Ingress はリクエストごと、Dispatcher は tick ごと、DestinationManager / source manager は照合ごとに 1 つの snapshot を読み、既存 Event / Delivery / payload snapshot は維持する。NATS / MQTT destination は subject / topic / qos / retain / timeout 変更で再接続せず、broker / auth / client_id / keepalive 変更で新 session + 旧 session retire を行う(#107)。削除した Destination への既存 Delivery は `unknown destination` として retry ののち dead-letter になる(#40)。SIGHUP は `ReloadWithAck` を monitor 付きで最大 1000ms 待ち、reloader が未登録・死亡中(再起動ギャップを含む)か ack 前に落ちた場合は 50ms 後に 1 回再試行、ack 待ちタイムアウトは再試行せず、再試行も含め失敗時は `reloader_unavailable` を記録して旧設定を維持する
- NATS Source / Destination Adapter を実装: `type = "nats"` で Core NATS に接続する。Source は subject 購読(wildcard `*` / 最終 `>`、任意の queue_group)、JSON payload と `type_from_json` / `type_fixed` から Event を正規化し、HTTP と同じ `route.plan_deliveries`(transform 含む)・SQLite transaction・metrics / ログを通す。metadata に `nats.subject` / `nats.reply` / `nats.queue_group` を小文字キーで記録し `metadata.nats.*` フィルタで使える。切断時は capped backoff (500ms〜5000ms) で再接続・再購読し、NatsManager が live config の追加・削除・変更を反映する。worker は unlinked で RootSupervisor の restart intensity から隔離され、kill されても HTTP Ingress / Dispatcher / Storage は継続し、manager が再起動する。受信は source batch(最大 32 件 / 4 MiB / 2 ms)で `persist_many` 永続化する(#109)。Destination は production では接続 identity(`protocol + broker + credentials` の SHA-256 key)ごとの永続 session で配送し(#107)、最大 256 pending を多重化、PUB+PING FIFO barrier、keepalive PING 15s/PONG 10s、500..5000ms capped backoff、`-ERR` の最古未確認 publish 帰属を行う。成功は `Published`、timeout / 接続 / protocol error / 再接続中は既存 backoff・max_attempts で retry。handshake 認証失敗・subject-scoped publish permission `-ERR`(最古の未確認 publish)・`max_payload` 超過は即 dead-letter。one-shot API はテスト・互換用に残る。HTTP / NATS / MQTT Destination は同一 Route で fan-out できる。認証は token / username+password の inline または `*_env` で、値はログ・エラーに出さない。Core NATS は永続化や Ack を持たないため配信保証は Vectum の受理・再試行による at-least-once で、重複は Consumer が Envelope ID で冪等処理する前提。handshake 認証失敗は failed_permanent、接続確立後の subject-scoped publish permission `-ERR` は最古の未確認 publish のみ permanent にして session は active のまま他 subject を継続、active 接続の接続レベル認証エラーなどは retryable 再接続、server close は通常再接続する。control line は 1 MiB (`MAX_LINE_BYTES`、CRLF 除く) 上限で CRLF バッファ済みでも適用し、ちょうど MAX の行は `\r`/`\n` が分割到着しても受理する(MAX+1 の末尾 `\r` 待機は許容、超過は拒否)。JetStream は対象外(#34)
- MQTT Source / Destination Adapter を実装: `type = "mqtt"` で MQTT 3.1.1 Broker に接続する。Source は topic filter (`+` / 最終 `#`) を QoS 0/1 で購読し、JSON payload と `type_from_json` / `type_fixed` から Event を正規化して HTTP / NATS と同じ `route.plan_deliveries`(transform 含む)・SQLite transaction・metrics / ログを通す。metadata に `mqtt.topic` / `mqtt.qos` / `mqtt.retain` を小文字キーで記録し `metadata.mqtt.*` フィルタで使える。QoS 1 の PUBACK は永続化成功または恒久的な拒否の確定後、shutdown / storage 障害 / panic 時は ack しない。切断時は capped backoff (500ms〜5000ms) で再接続・再購読し、keepalive PINGREQ/PINGRESP、payload 上限超過 PUBLISH の破棄、過大な非 PUBLISH フレームと予約 QoS 3 PUBLISH のプロトコルエラー処理を実装。MqttManager が live config の追加・削除・変更を反映し、worker は unlinked で RootSupervisor の restart intensity から隔離される。受信は source batch(最大 32 件 / 4 MiB / 2 ms)で `persist_many` 永続化し、QoS 1 PUBACK は正規化拒否即時 / commit 成功後 / 制約部分失敗は成功項目のみで、外側障害・panic・shutdown では ACK しない(#109)。Destination は production では接続 identity(`protocol + broker + credentials + client_id + keepalive` の SHA-256 key)ごとの永続 session で配送し(#107)、最大 256 pending を多重化、clean session、QoS 1 一意 packet id/PUBACK、QoS 0 PING barrier、keepalive PINGREQ/PINGRESP、500..5000ms capped backoff、`retain` を反映、CONNACK の認証・権限エラーは failed_permanent で即 dead-letter。one-shot API はテスト・互換用に残る。`mqtt://` と `mqtts://`(システム CA 検証)に対応。HMAC / Bearer は付与せず設定エラー。QoS 2 は設定エラー、受信時の QoS 2 / 予約 QoS 3 はプロトコルエラー、MQTT Source は clean session のため Stop / ManagerDown / hot reload / shutdown / storage 利用不可 / persist 失敗で未 ACK/pending が失われ得て broker 再配信は保証されない(at-most-once 的な既知の制限)。一時停止中も keepalive 間隔ごとに PINGREQ を送り PONG タイムアウトを抑止、resume で基準時刻をリセットする。明示 client_id は正規化した同一 broker(scheme/host 小文字化、既定 port mqtt 1883 / mqtts 8883 補完、末尾 `/` 無視、`mqtt`/`mqtts` 区別)上の全 MQTT source/destination 間で一意(client_id は大文字小文字区別、未指定同士は複数可)。MQTT 5 / MQTT プロトコルとしての persistent session (clean session=false) / Will は対象外(#33)
- オフライン起動（Destination が Internet 上ならその通信のみ必要）
- HTTPS Destination は httpc TLS。Ingress TLS は reverse proxy 前提。NATS `tls://` と MQTT `mqtts://` はシステム CA でサーバ証明書を検証（TLS 検証はテスト用 TLS 終端プロキシ + テスト CA 一時注入で、信頼できない証明書拒否・trusted CA 正常系・ホスト名不一致拒否を自動テスト。本番は `verify_peer` + `cacerts_get()` のまま）
- 設定検証: `hmac_header` / `type_from_header` は RFC 7230 token、HMAC+Bearer 両有効時の `hmac_header=Authorization`(大小文字無視)は Source/Destination とも拒否・片方のみなら許可、HTTP Destination URL は非空 host / port 未指定または 1..65535、明示 MQTT `client_id` は正規化した同一 broker(scheme/host 小文字化、既定 port mqtt 1883 / mqtts 8883 補完、末尾 `/` 無視、`mqtt`/`mqtts` 区別)上の全 MQTT source/destination で一意(client_id は大文字小文字区別、未指定同士は複数可)、`[retention]` は 0..100,000,000。エラー文言に secret 値は含めない
- CLI TSV: Event / Delivery / dead / replay の文字列フィールドは制御文字を可逆エスケープ(`\`→`\\`, tab→`\t`, LF→`\n`, CR→`\r`, その他 C0/DEL/C1→`\xNN`)。通常値・ヘッダ・数値・status は不変
- Storage RPC 期限とリレー: `rpc.gleam` の使い捨てリレーで遅延応答を破棄、各 RPC は `deadline_ms` を持ち期限切れは実行せず `storage call timeout`(Event read は `EventUnavailable`)を返す。coalesced Accept は期限切れ項目のみ個別 timeout。`metrics.snapshot` と DestinationManager RPC も同リレー
- ログ async→sync: `emit_async` は予約前後・送信前に async 設定を再確認して切替後は予約を解放し同期出力へ倒す。configure/hot reload は旧 async キューを最大 200ms 排水(Flush barrier と `queue_count()==0` ポーリング)、停止・suspend 中は後続の同期書き出しを同じ worker のキュー末尾へ直列化(worker 不在時は直接同期)、同期書き出しも最大 200ms 待ち、同期 flush は live worker を排水して timeout まで `queue_count()==0` をポーリングし保留ゼロ時のみ True。producer が最終確認後 `process.send(Record)` 前に 200ms 超停止する順序逆転は既知の残存制約。HTTPS Destination の `cacerts_get()` は try/catch で `[]` フォールバックし CA ストア欠落時は通常の `FailedToConnect`(panic しない、`verify_peer`+ホスト名検証維持)
- MQTT Source clean-session: Stop / ManagerDown / hot reload / shutdown / storage 利用不可 / persist 失敗で未 ACK/pending が失われ得て broker 再配信は保証されない(at-most-once 的)。未 flush pending は graceful shutdown で最大 2ms 分破棄。受理後の配送は at-least-once

## 未達・部分実装

| 項目 | 仕様 | 実装 |
| --- | --- | --- |
| メトリクス名 | 候補 `events_accepted_total`、`delivery_latency_seconds` ヒストグラム | `events_received_total` を採用。`delivery_latency_seconds` ヒストグラムは実装済み(#42)。ミリ秒の sum/count は後方互換で併存 |
| CLI 名 | プレースホルダ `router` | 製品名 `vectum`（意図した差分） |
| モジュール配置 | 層分けの例 | `src/vectum/*.gleam` に平坦化（仕様も過剰な層は避けるとしている） |
| Docker マウント | 例 `-v ./router.toml:/app/router.toml` | `/config/router.toml` + `VECTUM_CONFIG`。DB は `/data/router.db` |
| RouteManager プロセス | OTP 上の独立 Process | プロセス内の純関数 |

## 正しく対象外にしているもの

Web UI、SQS / Kafka / WebSocket、NATS JetStream、MQTT 5 / QoS 2 / MQTT プロトコルとしての persistent session (clean session=false) / Will、クラスタ、exactly-once、任意コード実行型の Transform Engine(宣言的な field mapping は #35 で実装済み、NATS Core Adapter は #34、MQTT Adapter は #33 で実装済み)。

## 次に埋めるなら

現状なし。v0.1 での割り切りと NATS / MQTT Adapter の設計判断は [decisions.md](./decisions.md)、将来候補は [roadmap.md](./roadmap.md) を参照。
