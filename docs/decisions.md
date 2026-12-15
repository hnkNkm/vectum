# v0.1 の実装判断

仕様ドラフト §30 の未決事項は次のように固定した。

| 項目 | 決定 |
| --- | --- |
| 正式名称 / CLI | `vectum` |
| Event ID | UUID v7 (`youid`) |
| JSON 内部表現 | `EventValue`（Null / Bool / Int / Float / String / Array / Object） |
| HTTP Server | [mist](https://hex.pm/packages/mist) |
| HTTP Client | OTP `inets` httpc を薄い FFI (`src/vectum_httpc_ffi.erl`) 経由で利用。`{autoretry, 0}` と HTTPS の明示 TLS 検証 (`verify_peer` + システム CA + ホスト名検証、URL スキームの大小文字を正規化) を設定(F1) |
| SQLite | [sqlight](https://hex.pm/packages/sqlight) |
| TOML | [tom](https://hex.pm/packages/tom) |
| HMAC | [gleam_crypto](https://hex.pm/packages/gleam_crypto) SHA-256。Source 既定は GitHub 互換 `sha256=<hex>` |
| Worker | Destination 単位ではなく、共有 worker pool + SQLite からの claim |
| Retention | `[retention]` で 0 より大きい日数を指定した区分だけ自動削除する。dispatcher が起動後最初の tick で 1 回、以降 1 時間に最大 1 回、別プロセスの有界バッチ (各区分最大 500 行/トランザクション) で succeeded / dead_letter の Delivery と孤児 Event を削除。手動実行は `vectum prune [--dry-run]`(全体を 1 トランザクション)。0 / 未設定は無期限保持(#30,#80) |
| Source 認証 | Source ごとの HMAC(`hmac_secret` / `hmac_secret_env`)と / または Bearer Token(`auth_bearer` / `auth_bearer_env`)。両方設定時は両方の合格が必要(AND、#38) |
| Destination 秘密情報 | HMAC は `hmac_secret` / `hmac_secret_env`、Bearer Token は `auth_bearer` / `auth_bearer_env`(#38) |
| Metrics | `GET /metrics` の Prometheus テキスト |
| Hot reload | SIGHUP トリガー(#40)。起動時に解決した設定パスを読み直し、完全な parse / validate 後に live snapshot(persistent_term)を atomic に差し替える。失敗時は旧設定を維持。詳細は追加の固定事項を参照 |
| Payload 上限 | 既定 1 MiB（`server.max_body_bytes`） |
| 配送並列数 | 既定 8（`delivery.concurrency`） |
| Dedup | 同一 Event × Destination は Delivery 1 件 |

設定キーはドラフト例に合わせ、`type_from_header` / `type_from_json` / `destinations = [...]` を採用した。

追加の固定事項:

| 項目 | 決定 |
| --- | --- |
| Envelope の時刻キー | 配線 JSON は `time`。Gleam のフィールド名は `timestamp` |
| Dispatcher 内部エラー | Event 取得失敗や未知 Destination も HTTP 接続失敗と同じ retry ポリシー（backoff / `max_attempts` / dead letter） |
| `dead retry` | `attempts` を 0 に戻し、full backoff をやり直す |
| Docker の SQLite | `/data/router.db`。実行ユーザー `vectum` が書ける場所に限定する |
| Graceful shutdown | SIGTERM / SIGINT で受付停止 → 実行中ワーカーと spawn 予約(`pending_spawns`)の完了待ち(既定 10 秒、`VECTUM_SHUTDOWN_GRACE_MS`)→ 終了。listen socket は close せず 503 応答で drain |
| Supervisor 木 | static_supervisor(one_for_one)配下に Storage / Metrics / Dispatcher を permanent 配置。参照は persistent_term の registry で共有し、再起動後の Subject に自動追従 |
| 滞留 reaper | delivering を「実効タイムアウトの最大値 ×2(最低 10 秒)」より古ければ滞留と見なし、10 秒間隔でチェックして pending に戻す。二重配送は at-least-once の範囲内 |
| Read-only ops CLI | `status` / `events` / `deliveries` は SQLite を URI `mode=ro` で開き migrate せず SELECT のみ行う。WAL で sidecar が無い読み取り専用ディレクトリでは `immutable=1` にフォールバック |
| Metadata フィルタ | `metadata.<key>` プレフィックスでヘッダ由来の Metadata を条件にする(プレフィックス無しは Data) |
| 起動時復旧 | プロセス起動時に一度だけ全件復旧する。actor 再起動では復旧せず reaper に委ねる(実行中ワーカーとの即時二重送信を避ける) |
| Basic Replay (#32) | `vectum events replay <event-id>` は保存済み Event を新しい UUID v7 Event ID と実行時刻の envelope で clone し、metadata.replayed_from に元 Event ID を記録する。現行 `[[routes]]` を再評価して一致 destination の pending Delivery を `storage.accept` と同じ 1 トランザクションで追加し、元 Event / Delivery は変更しない。元 source が設定に無い・一致 destination が 0 件・保存 Event が decode 不能なら書き込み前にエラー終了(exit 1)。replay は非冪等で、各実行が新 Event ID と Delivery を作るため at-least-once の重複が起こり得る。secret は要求せず storage path・source/destination 名・routes だけ読む(`config.load_replay`) |
| dead retry と replay の違い | `dead retry` は対象の dead_letter Delivery を同じ Event ID のまま pending に戻し attempts を 0 にする(ルート再評価なし)。`events replay` は Event を clone して新 Event ID を作り、現行ルートで新しい Delivery を作る。元の dead_letter Delivery は残る |
| Event Transformation (#35) | `[routes.transform]` で宣言的に設定。操作は `select` → `drop` → `rename`(移動)→ `map`(コピー)→ `set`(静的値・上書き)→ `type` の固定順。対象は Event `data`(非 object なら field 操作は失敗)と Envelope `type` のみで、`id` / `source` / `time` / `metadata` は不変。任意コードは実行しない。path は object の dotted path で配列添字なし。rename/map の欠損 source はスキップ、null は値として移動、既存 target への書き込みは衝突エラー。`[routes.transform]` の未知キー・不正 path・prefix 衝突・型不正は設定エラー(警告ではない)。操作順は設定順ではなく固定 |
| Transform の永続化と配送 | 元 Event は `events` に変換前のまま保存し、受理時 / replay 時に生成した変換後 outbound Envelope JSON を Delivery ごとの `deliveries.payload` に snapshot 保存する。NULL は transform なし(旧行含む)で元 Event から Envelope を構築。Dispatcher は snapshot を送り、retry / `dead retry` でも同じ body を使う(受理後の設定変更で pending body は変わらない)。HMAC は snapshot body に対して計算し、`X-Event-Id` / `Idempotency-Key` は元 Event ID のまま。既存 DB は migrate で nullable 列を追加(後方互換)。read-only CLI の SELECT は payload 列を参照しない |
| Transform の失敗と複数 route | 変換失敗(`DataNotObject` / `TargetCollision` / `PathConflict`)は受理時に `422` で拒否し、Event / Delivery を作らない(dead letter / retry にしない)。設定不正は起動時 / validate でエラー。同一 destination に複数 route がマッチする場合、生成される outbound Envelope JSON が完全一致すれば 1 Delivery に統合し、異なれば ambiguous として `422` で拒否する。`event_rejected` ログと `events_rejected_total` で観測。replay は現行 transform を再評価し、失敗時は書き込み前に exit 1。将来 destination 単位の transform は `route.plan_deliveries` が destination ごとの payload を返す構造で拡張する |
| Configuration Hot Reload (#40) | トリガーは SIGHUP(専用 reloader で直列化、shutdown 開始後は無視)。起動時に解決した設定パス(`--config` > `VECTUM_CONFIG` > `./router.toml` を起動時に固定)を読み直し、新しい TOML を完全に read / parse / validate してから live Config snapshot を persistent_term で atomic に差し替える。失敗(読み込み / 構文 / 検証 / secret env 欠落 / immutable 変更)時は旧設定を完全に維持し、`config_reload_failed` を出す。成功時は `config_reloaded` を出し、secret 値はログに出さない。immutable は `server.host` / `server.port`(listener 再 bind が必要)と `storage.path`(DB 再 open が必要)のみで、その他(sources の path / 認証、destinations、routes / filters / condition / transform、delivery の policy / concurrency、retention、`server.max_body_bytes`、warning)は reload 可能。`*_secret_env` / `*_bearer_env` は reload 時点の env で解決する。Ingress はリクエスト冒頭、Dispatcher は tick 冒頭で snapshot を 1 回だけ読み、処理内の判定・worker は同じ snapshot を使う。受理済み Event / Delivery と `deliveries.payload` snapshot は保持し、既存 Delivery は再ルーティングしない。Destination 設定変更は reload 後の tick で dispatch される試行から適用し、実行中 worker はその試行を旧 snapshot のまま完了する。削除した Destination を参照する既存 Delivery は既存の内部エラー規則どおり `unknown destination` として retry ポリシーを適用し上限で dead-letter(再追加後の `dead retry` で再配送可能)。delivery policy / concurrency は次の claim / 判定から、retention は次の prune schedule から、stale timeout は次の reaper チェックから適用する |
| NATS Adapter の範囲 (#34) | Core NATS の Source / Destination のみ。NATS Server の代替ではなく接続 Adapter に徹する。JetStream(永続化 / Ack / consumer group)、cluster failover、NATS の stream replay は対象外。`nats://` と `tls://`(システム CA で検証)に対応 |
| NATS クライアント FFI | 新規 Hex 依存は追加せず、`src/vectum_nats_ffi.erl` に最小 Core NATS クライアントを実装(`gen_tcp`/`ssl` + OTP `json`)。INFO / CONNECT / SUB / PUB / PING / PONG / MSG / -ERR を扱い、部分・連結 TCP フレームをストリーム解析する。Source は切断時 capped backoff (500ms〜5000ms) で再接続・再購読し、keepalive PING と server PING への PONG を行う。Message size は server `max_payload` と `[server].max_body_bytes` の小さい方で制限 |
| NATS Source 正規化と metadata | NATS Source は HTTP の Content-Type / HMAC / Bearer 検証を行わず、JSON payload と `type_from_json` / `type_fixed` から Event Type を取る(HTTP 専用フィールドは設定エラー)。metadata は小文字キーで `nats.subject`、任意で `nats.reply` / `nats.queue_group` を記録し `metadata.nats.*` フィルタで参照可能。受理・永続化は HTTP と同じ `route.plan_deliveries` / `ingest.persist` を使う。マッチする Route がない NATS メッセージは永続化せず `422` 相当の拒否とし `event_rejected` / `nats_message_rejected` / `events_rejected_total` で観測する(HTTP の 0 Delivery 受理とは意図的に異なる) |
| NATS Destination 配送 | `NatsDestination` は 1 試行ごとに接続 → INFO → CONNECT → PUB → PING/PONG 確認 → 切断を行う。body は HTTP と同じく保存済み transform snapshot(無ければ Envelope)。成功は `Published`、connect / timeout / protocol error は retry、`-ERR` の認証・権限エラーは permanent として即 dead-letter。HMAC / Bearer は NATS へ付与せず設定エラー。Core NATS は永続化・Ack を持たないため、配信保証は Vectum の受理・再試行による at-least-once で、retry による重複は Consumer が Envelope ID で冪等処理する前提 |
| NATS Adapter の supervision / hot reload | RootSupervisor 配下では NatsManager actor のみを supervised にし、source worker と FFI 接続プロセスは unlinked で manager が監視・再起動(capped backoff)する。broker 障害・再接続・worker kill は RootSupervisor の restart intensity を消費しない。NatsManager は live config snapshot を 200ms 間隔で照合し、NATS Source の追加・削除・broker/subject/credentials 変更を worker の起動/停止で反映する。NATS Destination は dispatcher が tick ごとに live config から構築する。reload 自体は broker 到達性に依存しない |
| NATS credentials | `token` / `token_env` と `username` + `password` / `password_env` をサポートし、inline と env の併設、空値、env 欠落、token と user/pass の併設は設定エラー。broker URL 内の credentials (`user:pass@`) は拒否する。秘密値はログ・エラー・metrics に出力しない |
