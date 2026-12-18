# Changelog

## Unreleased

- Event 読み出しを `storage.EventReadError`(`EventNotFound` / `EventCorrupt` / `EventUnavailable`)で型付き境界にし、`replay` の破損判定から SQLite エラー文言の substring 依存を排除(#98)。`EventCorrupt.detail` は固定の非漏洩文言(`event payload is not valid JSON` / `event metadata is not a JSON object of strings`)、`dispatcher` は corrupt/unavailable を成功扱いせず retry/dead-letter ポリシーへ、`events show` は欠損/破損/障害を区別して exit 1 する
- `config_store.start_reloader` を `Result` 返却にし、ready 待ちタイムアウト(5 秒)時に起動プロセスを kill して `ReloaderStartTimeout` を返すようにした(#98)。`app.run_server` は `failed to start config reloader: ready timeout` で exit 1 する。あわせて設定エラー halt を共通 helper 化し、`storage` の `mark_retry`/`mark_dead` を `update_delivery` に統合、reaper の件数取得を `changed_rows` で共有(#98)
- NATS / MQTT の Erlang FFI で重複していた broker URL 解析・TCP/TLS connect・socket/backoff・publish error 変換・source control を `src/vectum_transport_ffi.erl` に共通化(#99)。NATS FFI の broker URL 解析を config/MQTT と整合させ、credentials・query・fragment・`/` 以外の path を拒否(末尾 `/` は許容)するようにした
- config loader を `read_config_text` / `parse_toml_doc` に共通化し、NATS/MQTT の broker 検証を `BrokerSpec` 駆動の `validate_broker` に統合(エラー文言は維持)(#99)。source の未知キー許容リストから不要な `retain` を削除
- source worker の `source_start` 連続失敗時に 250ms〜5000ms の capped backoff を追加(#99)。成功で失敗状態をリセットし、確立済み接続プロセスの終了検知は即時再起動を維持
- テストを 447 → 455 件に拡充(#98,#99)。`test/source_worker_test.gleam` と typed Event read / reloader timeout / broker URL 検証 / source `retain` の回帰テストを追加
- NATS / MQTT の Source Adapter 実行基盤を共通化(#95)。manager の 200ms reconcile・worker の追加/削除/設定変更・capped backoff 再起動・shutdown 停止を `source_manager`、worker の select ループ・socket 管理・shutdown/accept guard・共通ログ/`*_message_rejected` メトリクスを `source_worker` に集約し、transport 固有の処理は各 source に維持。FFI から届く生イベント（NATS/MQTT 全 7 種）と worker コマンドを `source_event` で必須フィールド・型まで厳密にデコードし、デフォルト補完なしで不正なものは破棄する。MQTT `message_invalid` の拒否ログに `-1` ではなく実際の payload size を記録
- 設定 / 受理検証を修正(#96)。HTTP/NATS/MQTT source の `type_from_header` / `type_from_json` / `type_fixed` で空・空白のみの値を設定エラーにし、`type_from_json` は有効な dotted path のみ許可、`route.event` の空・空白のみを拒否(`*` は許可)、MQTT source の `retain` を destination 専用として拒否。手組み `Config` の空・空白 `type_fixed` も欠損扱いにして `missing event type` 400 とし、空 event type の永続化を防止
- NATS / MQTT publish FFI のエラーを `publish_error.PublishError`(`Timeout` / `Permanent` / `Retryable`)で型付き返却にする(#96)。NATS の auth/permission `-ERR`・`max_payload` 超過、MQTT CONNACK 4/5・SUBACK reject・QoS 2/不正 QoS は Permanent、connect/protocol/その他と NATS `source_start` / MQTT `publish` の不正引数ガードは Retryable に写像し、delivery 側で既存の `last_error` / ログ文言(`permanent: ...` 等)を維持
- 破損した Delivery 行の status を `pending` とみなさず、storage 読み出しの decode error として報告するようにした(#96)
- テストを 425 → 447 件に拡充(#95,#96)。`source_event_test` / `source_manager_test` と `test/source_test_ffi.erl` を追加し、FFI イベント厳密デコード(欠落・型違い・不正 retain/backoff)、NATS/MQTT 不正 UTF-8、設定検証(空 selector・不正 dotted path・空 route.event・MQTT source retain)、publish 型付きエラー、破損 status 読み出しを検証
- NATS `tls://` 接続が実行時に `case_clause` でクラッシュしていたのを修正。`parse_broker` が返す transport `ssl` に合わせて `connect_broker` を修正し、TLS source / destination のテストを追加(#94)
- MQTT reconnect ログの `backoff_ms` が常に 0 になっていたのを修正し、reconnect イベントのスロット配置を worker の読み取りに合わせた(#94)
- MQTT で remaining length が上限を超える非 PUBLISH フレームを `protocol: frame too large` として拒否・再接続するようにし、過大フレームの無制限バッファを防止(#94)
- MQTT の予約 QoS 3 PUBLISH を `protocol: invalid QoS 3` として拒否するようにした(QoS 2 と同様のプロトコルエラー)(#94)
- テストを 405 → 425 件に拡充。NATS `tls://` / MQTT `mqtts://` の TLS 検証(信頼できない証明書拒否・テスト CA 注入による正常系・ホスト名不一致・secret 非漏洩)、プロトコル境界、reload / replay / retention / CLI / transform の回帰テストと `test/tls_proxy_ffi.erl` / `log_capture_ffi:await_log/2` を追加(#94)
- MQTT Source / Destination Adapter を追加(#33)。`type = "mqtt"` で MQTT 3.1.1 Broker に接続し、`mqtt://` / `mqtts://`、`username` + `password` / `password_env`、`topic` wildcard (`+` / 最終 `#`、destination は concrete のみ)、`qos` 0/1(QoS 2 は設定エラー)、`client_id`、`keepalive`、destination の `retain` / `timeout_ms` に対応。新規 Hex 依存なしの Erlang FFI (`src/vectum_mqtt_ffi.erl`、`gen_tcp`/`ssl`) で CONNECT / CONNACK / SUBSCRIBE / SUBACK / PUBLISH / PUBACK / PINGREQ / PINGRESP / DISCONNECT・部分/連結 TCP フレーム・サイズ上限超過のストリーム破棄・再接続(capped backoff 500ms〜5000ms)・再購読・keepalive・owner 監視を実装。Source は JSON payload を HTTP / NATS と同じ Event Core (`accept.normalize_mqtt` → `route.plan_deliveries` → `ingest.persist`) へ通し、metadata に `mqtt.topic` / `mqtt.qos` / `mqtt.retain` を小文字キーで記録。QoS 1 の PUBACK は永続化成功または恒久的な拒否の確定後に返し、shutdown / storage 障害 / panic 時は ack しない。MqttManager が live config の source 追加・削除・変更を 200ms 間隔で照合して worker を再構成し、NatsManager と独立して共存。Destination は 1 試行ごとに connect → CONNECT/CONNACK → PUBLISH → QoS 1 は PUBACK、QoS 0 は PINGREQ/PINGRESP 確認で配送し、`retain` を反映。connect/timeout/protocol error は retry、CONNACK の認証・権限エラーは即 dead-letter。既存の transform snapshot / retry / dead-letter / fan-out を再利用し、`deliveries.payload` snapshot を再送。設定例 `examples/mqtt.toml`、ドキュメント更新、fake MQTT Broker (`test/mqtt_ffi.erl`) による config / protocol / source / destination / E2E テストを追加。MQTT 5 / QoS 2 / persistent session / Will は対象外
- NATS Source / Destination Adapter を追加(#34)。`type = "nats"` で Core NATS の subject を購読(publish は concrete subject へ)し、HTTP と同じ Event 正規化・`route.plan_deliveries`(transform 含む)・SQLite transaction・metrics / ログを通す。Source metadata に `nats.subject` / `nats.reply` / `nats.queue_group` を小文字キーで記録。NATS クライアントは新規依存なしの Erlang FFI (`gen_tcp`/`ssl` + OTP `json`) で INFO / CONNECT / SUB / PUB / PING / PONG / MSG / `-ERR`・部分/連結 TCP フレーム・再接続(capped backoff)・再購読・keepalive・message size 上限を実装。NatsManager は live config の NATS source 追加・削除・変更を照合して worker を再構成し、worker は unlinked で RootSupervisor の restart intensity から隔離。Destination は 1 試行ごとに connect → CONNECT → PUB → PING/PONG 確認し、成功 `Published`、timeout / 接続 / protocol error は既存 retry、認証・権限エラーや server `max_payload` 超過は即 dead-letter。認証は `token` / `token_env`、`username` + `password` / `password_env`、broker URL への credentials 埋め込みは拒否し秘密値はログ・エラーに出さない。Core NATS の永続化・Ack 非対応と at-least-once / 重複の意味論、JetStream 対象外を docs に明記。fake NATS server + HTTP sink による設定 / Source / Destination / end-to-end / 障害隔離 / hot reload テストと `examples/nats.toml` を追加
- 設定ファイルの Hot Reload を追加(#40)。実行中のサーバーへ SIGHUP を送ると、起動時に解決した設定パス(`--config` > `VECTUM_CONFIG` > `./router.toml`)を読み直し、新しい TOML を完全に read / parse / validate してから live snapshot を atomic に差し替える。sources / destinations / routes / delivery policy・concurrency / retention / `server.max_body_bytes` / 未知キー warning を再起動なしで反映し、`server.host` / `server.port` / `storage.path` の変更は immutable として reload を拒否して旧設定を維持する。read / parse / validation エラーや秘密環境変数の欠落でも旧設定を維持し、成功は `config_reloaded`、失敗は `config_reload_failed` の構造化 JSON ログで観測できる(secret 値は出力しない)。Ingress はリクエストごと、Dispatcher は tick ごとに 1 つの snapshot を読むため reload 中も torn な設定を見ず、既存 Event / Delivery / payload snapshot は維持される。既存 Delivery の送信先が削除された場合は `unknown destination` として retry ポリシーを適用し dead-letter になる。SIGHUP は reloader で直列化し、shutdown 開始後は無視する(SIGTERM / SIGINT の graceful shutdown は従来どおり)。ドキュメントとテストを追加
- 宣言的 Event Transformation を追加(#35)。`[routes.transform]` で任意コードなしに `rename`(dotted path の移動)/ `map`(コピー)/ `select` / `drop` / `set`(静的な値・上書き)/ `type`(送信 Envelope の event type 差し替え)を設定できる。変換は Routing Core の純関数で Event `data` と Envelope `type` にのみ適用し、フィルタは変換前 Event で評価する。元 Event は SQLite の `events` に保持し、変換後 outbound Envelope JSON を Delivery ごとに `deliveries.payload` へ snapshot 保存(既存 DB は migrate で nullable 列を追加、旧行は従来どおり元 Event から配送)。retry / `dead retry` は snapshot を再送し、HMAC は変換後 body に対して計算する。`[routes.transform]` の未知キー・不正 path・prefix 衝突・型不正は設定エラー、実行時変換失敗や同一 destination への異なる変換結果の衝突は永続化前に `422` で拒否して `event_rejected` / `events_rejected_total` で観測する(dead letter にしない)。`events replay` も現行 transform を再評価し、失敗時は書き込み前に exit 1。例として `examples/transform.toml` を追加し、ドキュメントを更新
- 保存済み Event の Basic Replay を追加。`vectum events replay <event-id>` は対象 Event を新しい UUID v7 Event ID と実行時刻で clone し、metadata.replayed_from に元 Event ID を記録して、現在の routes を再評価した pending Delivery を元 Event / Delivery を変更せず 1 トランザクションで追加する。元 source が設定に無い・一致 destination が無い・保存 Event が decode 不能なら書き込み前にエラー終了する。secret は不要(storage path / source・destination 名 / routes のみ読む)。replay は非冪等で各実行が新 Event ID を作るため at-least-once の重複が起こり得る。dead retry との違いを docs に記載(#32)
- Source / Destination に Bearer Token 認証を追加（`auth_bearer` / `auth_bearer_env`）。Source は受信時に `Authorization: Bearer <token>` を定数時間比較で検証し、欠落・不一致は `401`。Destination は配送時に同ヘッダを付与する。HMAC と併用時は Source が AND（両方合格が必要）、Destination は両ヘッダ送信。token はログ・Metadata・エラーに載せない(#38)
- `auth_bearer` / `auth_bearer_env` の値を RFC 6750 `b64token` として検証し、空白・タブ・CR/LF・制御文字を含む設定をエラーにする(エラー文言に値は含めない)。Source は RFC 7235 の `1*SP` を許容し、SHA-256 ダイジェスト同士の定数時間比較で長さの漏洩も避ける。Destination で `hmac_header = "Authorization"` と Bearer の併用は設定エラーにする(#79)
- 自動 retention と手動 prune を追加。`[retention]` の `succeeded_days` / `dead_letter_days` / `events_days`(整数・日、0 は無期限保持)を過ぎた terminal な Delivery と孤児 Event を削除する。dispatcher が起動後最初の tick で 1 回・以降 1 時間に最大 1 回、有界バッチで自動実行し(ログ `retention_pruned` / `retention_prune_failed`、メトリクス `retention_deleted_deliveries_total` / `retention_deleted_events_total`)、`vectum prune [--dry-run]` で手動実行できる。`pending` / `delivering` / `retry_scheduled` は削除しない(#30)
- retention prune 用に `events(received_at)` と `deliveries(status, updated_at)` の索引を追加し、dispatcher の自動 prune を非同期バッチ化して tick・受付・claim のブロックを抑えた。初回 prune を起動後最初の tick で実行するようにし、observability / CLI ドキュメントと実 DB の CLI dry-run/live テストを追加(#80)
- ルーティングフィルタに OR / grouped condition(`[routes.condition]`)を追加。group ノード(`op` = `all` / `any`)と leaf(従来の filter 形)をネストして `A OR B` や `(A AND B) OR C` を表現できる。`[[routes.filters]]` との併設はエラー、group のネストは最大 4 段、評価は設定順で短絡する(#36)
- CI に build・example 設定の `validate`・E2E smoke(`scripts/e2e_smoke.sh`)ジョブを追加。Ingress の HTTP テストは固定ポートではなく OS 割り当ての一時ポートで実行するようにした
- E2E smoke を修正: destination が実 PID をファイルに書いて終了し macOS の python ラッパー経由でもプロセスを残さない。`captured.json` を atomic に書き込み、SQLite の `succeeded` と `/metrics` をポーリングする。curl 依存を廃止し python3 のみで実行(#81)
- Read-only 運用 CLI(`status` / `events list|show` / `deliveries list|show`)を追加。SQLite を URI `mode=ro` で開き migrate をスキップするため、停止後の DB は書き込み権限なしでも参照できる。SELECT のみで状態を変えず、`--limit` 既定 50・上限 1000。存在しない ID は非 0 終了(#31,#82)
- Source の `path` によるカスタム受信パスを実装。未指定時は従来どおり `/events/<name>`。未知パス・他 Source のパスは 404(#39)
- 空の `hmac_header` を設定検証でエラーにした(F4)
- SQLite を `synchronous = full` で運用し、各コミットを fsync する完全永続化にした(F3)
- httpc の自動リトライを無効化し、`Retry-After` による暗黙リトライを止めた。配送のリトライは vectum の backoff に一元化。Destination への TLS 接続は証明書検証を明示的に有効化し、URL スキームの大小文字を正規化して `HTTPS://` でも同じ検証を適用(F1)
- retry 対象の応答 (408/429/5xx) で `Retry-After` を尊重するようにした。delta-seconds / HTTP-date に対応し、有効なら backoff・jitter の代わりにサーバ指定時刻 (`now + delay`、jitter なし) へ次回試行を予約する。上限は 24h (`retry_after_max_ms`) で、超過はクランプして last_error に記録。空・空白のみ・不正は従来の exponential backoff へ、過去の HTTP-date は 0ms (即時) として扱う(#37,#78)
- 配送リクエストに `User-Agent: vectum/0.1.0` を付与。CLI のフラグ値欠落を Usage エラー(exit 2)にし、未知のトップレベル設定セクション/キーも warning にした。graceful shutdown の drain に spawn 予約を含めて claim 済み Delivery の取り残しを防いだ(#84)
- claim 世代トークンによる fencing を導入。`claim_due` は `updated_at` を必ず直前の値より進め(`max(?, updated_at + 1)`)、`mark_success` / `mark_retry` / `mark_dead` は claim 時の token が現在値と一致する行にだけ効く。reaper で奪取された旧ワーカーの遅延完了は 0 件になり、新しい claim の結果を上書きしない(F2)
- 開発者向けガイド AGENTS.md を追加し、現行実装(障害時再起動・recover・reaper 等)に追従させた(#74)
- Dispatcher がワーカーを `spawn_unlinked` で生成し、ワーカー panic 時も concurrency 枠と slot を確実に解放するよう変更。Dispatcher 側のクラッシュでもワーカーを巻き込まない(#26,#43)
- Storage への呼び出しを `try_call` + monitor 化し、actor 側の失敗・クラッシュでも Dispatcher / CLI が panic しないようにした(#44)
- Ingress で chunked `Transfer-Encoding` を `413` で拒否するようにした(#45)
- `claim_due` を単一 `UPDATE … RETURNING` 化し、失敗時は rollback する原子的な claim に変更(#47)
- SQLite に `journal_mode=wal` と `busy_timeout` を設定し、並行書き込みの競合を緩和(#49)
- 破損した event 行は `null` 配送せずエラー扱いにした(#50)
- `mark_success` / `mark_retry` / `mark_dead` に `delivering` ガードと `delivery_stale` 検知を追加し、古いワーカーの遅延完了が新しい claim を上書きしないようにした(#48,#61,#69)
- graceful shutdown 時に受付中の in-flight POST の完了を待つようにした(#55)
- Ingress の Content-Type 照合をメディア型の完全一致にし、空 event-type を拒否するようにした(#66)
- フィルタの Int 精度を扱い、`neq` 演算子と Metadata フィールドをサポート(#65)
- ログの時刻を JSON 準拠の形式で出力するようにした(#64)
- CLI の `--config` / 環境変数解決を堅牢化し、不明なオプションや不正な組み合わせをエラーにした(#67)
- 空の HMAC secret を設定時に拒否するようにした(#46,#63)
- README のクイックスタート手順を実挙動に合わせて修正(#62)
- mist の bind 失敗時はエラーメッセージを出して終了するようにした(#60)
- CLI の dead 操作で storage のみを開くようにし、起動に不要な配送 worker を立てないようにした(#59)
- 空の destinations リストを設定検証でエラーにした(#58)
- `delivery_latency_seconds` ヒストグラムを追加。配送レイテンシを `_bucket{le=…}` / `_sum` / `_count` で公開する(境界 5 ms〜10 s の固定 11 点 + `+Inf`)。`delivery_latency_milliseconds_sum` / `_count` は後方互換のため維持(#42)
- Metadata フィルタのキー照合を大小文字非依存に変更(`metadata.X-GitHub-Event` と `metadata.x-github-event` が同義)(#27)
- spec-compliance の「次に埋めるなら」を整理し、将来候補は roadmap.md を参照する形にした(#28)
- ドキュメント修正: event-model.md の Event Type 設定キーを実装(`type_from_header` / `type_from_json`)に一致させた。Docker 既定設定の Destination がプレースホルダであること・公開時は HMAC が必須であることを README / operations.md に追記。メトリクスが再起動でリセットされることを observability.md に明記
- フィルタに `metadata.<key>` プレフィックスを追加。HTTP ヘッダ由来の Metadata を条件に振り分けできるようになった(例: `path = "metadata.x-github-event"`)。仕様の Field Filtering を満たす
- `vectum dead retry` / `dead delete` で該当 ID の `dead_letter` が存在しない場合にエラー終了するようにした(以前は無関係でも成功扱い)
- `delivery.concurrency` を実行中ワーカー数の上限として動作させるようにした(以前は 1 tick あたりの claim 数だった)。遅い Destination でもワーカーが増殖しない
- Storage actor 再起動時に `recover()` を実行しないように変更し、全件復旧はプロセス起動時のみ(`storage.open_and_recover`)にした。実行中ワーカーとの即時二重配送を防止し、滞留は reaper に一任。architecture.md に起動時のみ recover する旨を追記し、reaper 閾値の単体テストと `tmp/` の復旧テスト(同一 Delivery の再開検証)を追加
- reaper の滞留閾値に Destination 個別タイムアウトを反映(各 Destination の実効タイムアウト最大値 ×2、最低 10 秒)
- シグナルハンドラのインストールを HTTP listen より前に移動し、起動直後の SIGTERM にも対応
- 運用ドキュメントに猶予時間とコンテナ stop timeout の関係、`halt(0)` による終了の範囲を追記
- 滞留 delivering を検出して再開する reaper を dispatcher に追加。10 秒間隔でチェックし、「配送タイムアウト ×2(最低 10 秒)」より古いものを pending に戻す。メトリクス `deliveries_reaped_total` とログ `delivery_reaped` で観測可能
- Storage / Metrics / Dispatcher を OTP Supervisor(one_for_one)配下に置き、クラッシュ時に自動再起動するようにした。参照は registry(persistent_term)経由で共有し、Ingress / Dispatcher は再起動後の actor に自動追従する
- SIGTERM / SIGINT での graceful shutdown を追加。受付 503 化、dispatcher の claim 停止、実行中ワーカーの完了待ち(既定 10 秒、`VECTUM_SHUTDOWN_GRACE_MS` で変更)
- Envelope の JSON キーを仕様どおり `time` に揃えた
- Dispatcher 内部エラーでも `[delivery]` の backoff と `max_attempts` を使う
- `vectum dead retry` で `attempts` を 0 に戻す
- Docker 既定設定の SQLite を `/data/router.db` にした

## 0.1.0 - 2026-08-23

最初のリリース。Gleam / BEAM 上の self-hosted Event Router として、仕様 v0.1 の必須機能を提供します。

- HTTP Ingress (`POST /events/:source`) と `202 Accepted` (永続化後)
- HTTP Destination (POST) と共通 Event Envelope
- TOML による宣言的ルーティング、フィールドフィルタ、fan-out
- 同一 Event × Destination の Delivery 重複排除
- Exponential backoff + jitter、timeout、dead letter
- SQLite 永続化と起動時の未完了 Delivery 復元
- HMAC-SHA256 検証 / 署名 (環境変数参照可)
- Prometheus 互換 `/metrics`、`/health`、`/ready`
- CLI: `run` / `validate` / `dead list|retry|delete`
