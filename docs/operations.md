# 運用

## 必須外部サービスはない

v0.1 は Redis、PostgreSQL、Kafka、Kubernetes、Cloud Account を要求しない。NATS Adapter (#34) を設定した場合のみ接続先の Core NATS Server が、MQTT Adapter (#33) を設定した場合のみ接続先の MQTT Broker (Mosquitto / EMQX 等) が必要になる(未設定ならどちらも不要)。

## オフライン運用

Internet なしで起動、設定、配送、再配送、監視ができる。Destination が Internet 上にある場合、その通信だけが必要になる。

## デプロイ

単一プロセス(erlang-shipment)、または Docker。

イメージ既定は `examples/docker.toml` を `/config/router.toml` に焼き込む。`storage.path` は `/data/router.db`、listen は `0.0.0.0:8080`。`/app` は root 所有のため、相対パス `./router.db` だと `vectum` ユーザーで書けない。イメージは非 root の uid 10001 (`vectum`) で起動するため、`/data` には名前付きボリュームを使うか、bind mount 側の所有権を合わせること (`chown 10001` するか `--user` で起動)。

> 既定設定の Destination は動作確認用のプレースホルダ(`127.0.0.1`)のため、上書きしない限り配送は失敗し dead-letter になる。コンテナを公開するネットワークに置く場合は、必ず Source に認証(HMAC または Bearer Token)を設定すること。

```bash
docker build -t vectum:0.1.0 .
docker run --rm -p 8080:8080 \
  -v vectum-data:/data \
  vectum:0.1.0
```

独自設定を載せる場合は `storage.path` を `/data` 配下にし、データ用ボリュームを同じパスにマウントする。

```bash
docker run --rm -p 8080:8080 \
  -v ./router.toml:/config/router.toml:ro \
  -e VECTUM_CONFIG=/config/router.toml \
  -v vectum-data:/data \
  vectum:0.1.0
```

Ingress の TLS は reverse proxy に委譲する。

## 状態確認（read-only）

起動中の状態を変えずに SQLite の状態を確認できる CLI が `vectum status` /
`events list|show` / `deliveries list|show`(いずれも読み取り専用、#31)。
SQLite を読み取り専用接続で開き migrate を実行しないため、checkpoint 済みで非空の WAL /
journal が無い停止後の DB では DB/ディレクトリに書き込み権限がなくても参照できる (#82)。
checkpoint 済み DB は `mode=ro&immutable=1` で sidecar を作らず、活動中 WAL がある場合は
`mode=ro` で最新内容を読み SHM を必要に応じ利用・作成する。HMAC secret は不要で、`[storage] path`
さえ読めれば動く。詳細と WAL の注意点は [docs/cli.md](./cli.md)。

```bash
# 滞留の有無と status 別件数
vectum status --config router.toml

# 最近受理された Event と、特定 Event の配送状況
vectum events list --limit 10 --config router.toml
vectum events show <event-id> --config router.toml

# retry 中 / dead-letter の Delivery を Destination 指定で確認
vectum deliveries list --status retry_scheduled --config router.toml
vectum deliveries list --status dead_letter --destination audit --config router.toml
vectum deliveries show <delivery-id> --config router.toml
```

サーバー稼働中でも WAL モードのため読み取りは可能。参照コマンドは
読み取り専用接続で SELECT のみを行い、retry や削除などの操作は
`dead retry` / `dead delete` を使う。DB に既知の status 以外の値が混入している行がある場合、参照コマンドはその行を `pending` とみなさず読み出しエラーで終了する。

`events show` は Event の欠損(`no event with id <id>`)、保存 payload/metadata の JSON 破損(`failed to load event <id>: corrupt event: <detail>`)、storage 障害(`failed to load event <id>: ...`)を区別して終了コード 1 で終わる。corrupt detail は固定の非漏洩文言(`event payload is not valid JSON` / `event metadata is not a JSON object of strings`)。dispatcher も欠損/破損/障害を型で区別し、破損・障害は成功扱いせず通常の retry/dead-letter ポリシーに従う(`delivery_failed` ログの error は `corrupt event: ...` / `event unavailable: ...`)(#98)。

`prune --dry-run` も同じ読み取り専用ストア(`storage.start_readonly`)を使い、migrate・WAL 設定・新規 DB 作成を行わない。checkpoint 済み DB は `mode=ro&immutable=1` で開いて sidecar を作成せず DB/ディレクトリのファイル状態を変えない。活動中 WAL/journal がある場合は `mode=ro` で最新の commit 済み内容を読み、必要に応じ既存の `-wal` / `-shm` を利用する(SHM 作成が必要な書き込み不可ディレクトリでは失敗し得る)。DB ファイルが無ければファイルを作らず読み取り専用オープン失敗で終了し、旧スキーマ DB でも列を変更しない。checkpoint 済みなら読み取り専用 DB/ディレクトリでも動作する。live prune は従来どおり migrate 済みの書き込み可能なストアを使う。

## Basic Replay (#32)

保存済み Event を再投入したい場合は `vectum events replay <event-id>` を使う。
指定 Event を新しい Event ID と現在時刻で clone し、metadata に元 Event ID
(`replayed_from`) を記録したうえで、現在の `[[routes]]`(filters / condition /
`[routes.transform]` を含む)を再評価して一致する destination の pending
Delivery を追加する。元の Event / Delivery は変更しない。変換失敗・destination
衝突時は書き込み前に exit 1 で終了する。

```bash
vectum events replay <event-id> --config router.toml
```

- サーバー稼働中でも実行できる(WAL + busy timeout)。サーバーを止めて実行した
  場合、追加された pending Delivery は次回起動時に dispatcher が処理する。
- HMAC / Bearer の secret は不要(`[storage] path`・source/destination 名・
  `[[routes]]` だけ読む)。
- 元 Event が無い、保存 Event の JSON が壊れている、元 source が設定から消えた、
  現行ルートで一致 destination が 0 件の場合は何も書き込まず exit 1。
- replay は非冪等。実行ごとに新しい Event ID と Delivery を作るため、繰り返すと
  重複配送になる(at-least-once)。元 Event の Delivery が dead_letter でも replay は
  その Delivery を変更せず、新規 Event として現行ルートへ配送する。
- `dead retry <delivery-id>` は dead_letter の Delivery 1 件を同じ Event ID のまま
  pending に戻す(ルート再評価なし)。設定変更後の再配送や、別 Event として追跡
  したい replay は `events replay` を使い分ける。

詳細な出力形式とエラー条件は [cli.md](./cli.md)。

## 保持期間と prune (#30)

`[retention]` を設定すると、完了済みデータを保持日数後に自動削除できる
(未設定・0 なら無期限保持)。dispatcher は起動後の最初の tick で 1 回
prune し、以降 1 時間に最大 1 回、次のルールで削除する。

- `succeeded` の Delivery: `updated_at` が `succeeded_days` より古い行
- `dead_letter` の Delivery: `updated_at` が `dead_letter_days` より古い行
- Event: `received_at` が `events_days` より古く、参照する Delivery が
  残っていない孤児だけ

`pending` / `delivering` / `retry_scheduled` は削除しない。自動 prune は
別プロセスが有界バッチ(各区分最大 500 行/トランザクション)に分割して
実行するため、dispatcher の tick や受付・claim を長時間ブロックしない。
各バッチは「Delivery → 孤児 Event」の順で、失敗時はそのバッチが
ロールバックされる。手動の `vectum prune` も同じ 500 行バッチを順次実行し
(各バッチ独立トランザクション、#106)、成功時の出力は従来どおり。途中で
storage エラーが起きた場合は先行バッチの削除がコミット済みのまま残り、
exit 1 とともに `failed to prune (partially deleted X deliveries and Y events): ...`
(X は成功・dead_letter Delivery の合計、Y は Event)を表示する。冪等なので
再実行で残りを削除できる。

自動 prune ワーカーは登録名による単一実行で保護され、dispatcher が再起動しても
実行中の prune と重複しない(旧ワーカーは継続し、新規起動はスキップされる)。
実行中の prune は shutdown の drain 対象(`active_tasks`)として数えられ、shutdown
中は各バッチの境界で停止して `retention_prune_interrupted` ログに部分件数を出す。
各成功バッチの削除件数はコミット直後にメトリクスへ計上するため、shutdown 中断・
後続バッチの SQL エラー・prune worker の panic のいずれでもコミット済み件数は
ちょうど 1 回だけ保持される。一時的な失敗時は `retention_prune_failed` を出し、
次の 1 時間周期を待たず 60 秒後に再試行する。
実行はログ `retention_pruned` / `retention_prune_failed` /
`retention_prune_interrupted`、メトリクス `retention_deleted_deliveries_total` /
`retention_deleted_events_total` で観測できる。storage エラーまたは prune worker の
panic による失敗 run は `retention_prune_failures_total` に 1 run につき 1 回計上し、
shutdown による中断は含めない。実行中は gauge `retention_prune_in_flight` が `1`、
完了・panic の guarded after で `0` になる。既存 worker 実行中の `PruneSkipped` では
変更せず、dispatcher 再起動をまたいで旧 worker が生きている間は `1` のまま
(任意項目の `active_background_tasks` gauge はない)。Metrics actor の再起動で
これらの値もリセットされる(#111)。

手動実行もできる(HMAC secret 不要。`[storage] path` と `[retention]` だけ読む)。

```bash
# 削除せずに対象件数だけ確認する
vectum prune --dry-run --config router.toml

# 実際に削除する
vectum prune --config router.toml

# 結果を 1 行 JSON で受け取り、進捗を stderr に出す
vectum prune --json --progress --config router.toml
```

`--json` は stdout に 1 行 JSON
`{"dry_run":true|false,"succeeded":N,"dead_letter":N,"events":N}` を出し、
retention 未設定でも 0 件 JSON を出す。エラー時は stderr + exit 1。
`--progress` はライブ実行の成功バッチごとに累計件数を stderr へ
`prune progress: succeeded=N dead_letter=N events=N` で出力し、dry-run では何もしない。
`--json --progress` 併用時は stdout が JSON のみ、進捗は stderr のみ。どちらも `prune`
専用で、他のコマンドでは Usage エラーになる。デフォルト出力は従来どおり(#111)。

サーバー稼働中でも WAL モードで並行実行できる(busy timeout 内に待機)。

`--dry-run` は読み取り専用ストア(`storage.start_readonly`、checkpoint 済み DB は `mode=ro&immutable=1` で sidecar を作らず、活動中 WAL/journal は `mode=ro` で最新の commit 済み内容を読む)で `BEGIN DEFERRED` の読み取りトランザクションを実行し、`SELECT COUNT(*)` のみを行う(成功時は commit、エラー時のみ rollback)。migrate・`journal_mode` 設定・新規 DB 作成・DELETE・write lock のいずれも行わない(#101)。DB ファイルが無ければ読み取り専用オープン失敗でエラー終了し、DB / WAL / SHM / journal を作成しない。旧スキーマ DB でも列を変更せず、checkpoint 済みなら読み取り専用 DB/ディレクトリでも動作する(活動中 WAL で SHM 作成が必要な書き込み不可ディレクトリでは失敗し得る)。別接続が `BEGIN IMMEDIATE` を保持中でも `busy_timeout` 内で待機して成功する(取得できなければ BUSY)。件数は READ スナップショット時点のコミット済み状態に基づき、protected status や `events_days = 0` の扱いを含め live prune と同じ判定になるが、並行書き込み中は実行時点が異なるため結果がずれ得る。

```toml
[retention]
succeeded_days = 7
dead_letter_days = 90
events_days = 30
```

保持期間の意味論は [persistence.md](./persistence.md)、設定の詳細は
[configuration.md](./configuration.md)。

## 滞留 delivering の再開 (reaper) (#106)

dispatcher は 10 秒間隔で滞留した `delivering` を `pending` に戻す。通常の claim は
claim 時に宛先ごとの `claim_deadline_ms = now + max(実効タイムアウト, 0) + 2 * 10,000ms
+ 1,000ms`(body 取得と mark の storage RPC 2 回分 + 余裕)を設定し、reaper は
`claim_deadline_ms <= now` の行だけを戻す。config に無い宛先の新規 claim は現行 config の
最大実効タイムアウトを使った保守的な期限を使う。`claim_deadline_ms` が NULL の legacy 行
(旧 DB / legacy claim API)だけ、従来の宛先ごとの閾値
`now - updated_at >= max(2 * 実効タイムアウト, 10_000)` と、config に無い宛先向けの
`stale_after_ms(config)`(全宛先の実効タイムアウト最大値×2、最低 10 秒)フォールバックで
判定する。これにより健全な遅い worker や hot reload での timeout 短縮が live claim を
早く reap しない。recover / mark_* / `retry_dead` / reaper は期限を NULL に戻す。
config は tick ごとに live snapshot を読む。reaper 間隔・shutdown 中の抑止・claim token
fencing は従来どおり。再開件数は `deliveries_reaped_total` と `delivery_reaped` ログ
(`count` / `cutoff_ms`、`cutoff_ms` は fallback 閾値の cutoff)で観測できる。reaper の
storage エラーは `reap_failed` ログに加えて `delivery_reap_failures_total` を +1 する(#111)。
reap による再配送は at-least-once の重複を起こし得るが、重複はすべてバグではなく
Consumer が Envelope ID で冪等処理する前提。

## 受理バッチと group commit (#109)

- NATS / MQTT Source worker は受信メッセージを最大 32 件 / 4 MiB / 2 ms の batch に
  まとめ、`storage.call_accept_many` で 1 トランザクション永続化する。1 件目は上限を
  超えても受理して直後に flush し、control event(connected / disconnected / error /
  oversize / invalid 等)は pending を flush してから処理して順序を保つ。単発 NATS
  メッセージの永続化は最大 2 ms 遅延し得る(burst では 32 件/4 MiB で償却)。
- normalize・拒否・ログ・metrics は項目ごとに従来どおり 1 回ずつ処理する。SQLite の
  制約エラーが起きた batch のみ rollback 後に元の順序で 1 件ずつ再実行して正常項目を
  commit する(異常系のみ fsync 回数が増える)。非制約エラーは batch 全体を rollback し、
  外側エラーとして全項目を拒否する(commit 0 件、接続は再利用可能)。
- Stop / ManagerDown / shutdown では未 flush の pending batch を永続化も ACK もせず
  破棄する(shutdown 中の Stop / ManagerDown は元の受信順で `drop_batch` を呼び、項目ごとに `*_message_dropped` を記録する。shutdown 外の hot reload / plain stop は記録しない)。graceful shutdown では manager の次 ≤200ms reconcile tick で live source worker へ Stop を送り、worker は `with_accept_guard` 付きの guarded drop(panic は adapter error として抑止)後に終了し、`wait_for_drain` が worker より先に起動した tracker が `active_tasks` を所有する worker の終了を待つ。**MQTT Source は
  clean session のため broker 再配信は保証されず**、Stop / ManagerDown / hot reload /
  shutdown / storage 利用不可 / persist 失敗で ACK しなかった QoS 1 PUBLISH や pending
  batch は失われ得る(at-most-once 的な既知の制限。graceful shutdown は最大 2 ms の
  wait window 分)。NATS にも ACK/再配信はない。in-flight commit は shutdown の drain が
  待ち、MQTT は commit 完了後も shutdown 中は ACK を抑制する。at-least-once は SQLite
  永続化後の Event / Delivery に適用される。MQTT プロトコルとしての persistent session
  (clean session=false) は現行機能に含まれない。
- HTTP の単発 `Accept` は Storage actor が追加タイマーなしで mailbox 内の連続
  `Accept` を最大 32 件まで取り込み、1 回の `accept_many` にまとめる。単発 request の
  追加レイテンシはなく、非 `Accept` メッセージの到着順も保たれる。`202` は従来どおり
  durable commit 後、shutdown 中は `503`。
- MQTT Source の QoS 1 ACK は、正規化拒否では拒否直後、commit 成功項目は commit 後、
  制約で隔離された一部失敗は成功項目のみ、外側 batch 障害・panic・shutdown は ACK なし、
  QoS 0 は ACK なし。接続 generation / packet id guard は維持される。

## ログ設定と非同期ログ (#110)

```toml
[log]
level = "info"      # debug | info | warn | error(既定 info)
async = false       # 既定 false(同期出力)
queue_limit = 1024  # 1..65536(既定 1024)
```

- 既定は従来どおり同期・`info` で、JSON 1 行の書式(キー順 `level`, `time`, fields、
  値はすべて文字列、呼び出し時 RFC3339 時刻)は変わらない。レベルフィルタは
  呼び出し側で時刻取得・JSON 生成より前に行う。
- `async = true` では supervised logger worker(常時起動、RootSupervisor の最初の子)へ送る。
  キューは atomics で `queue_limit` まで予約し、満杯時はブロックせず drop-new として
  ドロップ数を加算する。次のレコードまたは flush 時に `log_dropped`(warn、`count`)を
  1 行出力する。`emit_async` は worker 確認・予約前後・送信前に async 設定を再確認し、
  async→sync 切替後は予約を解放して同期出力へ倒す。満杯時の drop も再確認し、非同期の
  ままなら記録し、同期へ切り替わっていれば同期出力する。
- logger が未登録または死亡中の間(再起動ギャップ)は呼び出し側が同期出力へ
  フォールバックする。logger のクラッシュ時は旧メールボックス内のバッファ済みレコードが
  失われ、新 worker 起動時にキュー/ドロップカウンタがリセットされる。
- `async = true`→`false` の hot reload / configure では旧 async キューを最大 200ms 排水
  (Flush barrier と `queue_count()==0` のポーリング)してから同期へ切り替える。worker が
  停止・suspend 中で 200ms 内に排水できない場合、後続の同期書き出しは旧予約を含む queue が
  空になるのを最大 200ms 待ち、空なら直接出力、残っていれば live worker の同じキュー末尾へ
  同期レコードを積んで順序を保つ(worker 不在時は直接同期出力)。同期モードの `flush` は
  live worker を排水して timeout まで `queue_count()==0` をポーリングし、保留が無くなった
  ときだけ True を返す。producer が最終 async 確認後 `process.send(Record)` 前に 200ms 超
  停止する場合は、旧予約が残る間 `flush` は False を返し、上限時間を超えて進んだ同期書き出しと
  後から届く旧レコードの順序が逆転し得る既知の残存制約がある。また producer が `try_reserve` 後
  `process.send(Record)` 前に死亡すると所有者不明の予約が logger worker 再起動まで残り得るが、
  sync/configure/flush は 200ms 上限でブロックせず `flush` は False を返す。
- shutdown は drain 後に `shutdown_complete` を記録し、残り猶予の範囲
  (`min(remaining_ms, 2000)`)で非同期ログを flush してから halt する。
- SIGHUP hot reload で `[log]` を変更できる。成功時は config publish → 新 `[log]` 設定を適用 →
  `log.lifecycle_info` で `config_reloaded` (info) を記録する(level しきい値対象外で旧/新 level が warn/error でも出力され、新設定の sync/async・queue_limit・worker fallback・ドロップ会計・FIFO を共有)。失敗・immutable 拒否時は旧設定を維持する。

## Storage RPC の期限とキャンセル

Storage への呼び出しは `deadline_ms`(呼び出し時点 + `call_timeout_ms` = 10 秒)を持ち、
使い捨てリレープロセス経由で応答を待つ。タイムアウト時はリレーを kill して DOWN を確認し、
遅延応答を呼び出し側メールボックスに残さず破棄する。キュー内で期限切れになった要求は
実行されず、通常 RPC は `storage call timeout`(BusyTimeout)、Event 読み出しは
`EventUnavailable` を返し、DB を変更しない。coalesced `Accept` は期限切れ項目だけを
個別に timeout 返信し、有効項目のみ commit する(全件期限切れならトランザクションなし)。
`/metrics` の snapshot と DestinationManager の session 一覧・shutdown hook RPC も同じ
リレーを使う。

## 設定の Hot Reload (#40)

サーバーを再起動せずに設定を反映するには、起動中の vectum プロセスへ
SIGHUP を送る。reload 先は起動時に解決した設定ファイル
(`--config` > `VECTUM_CONFIG` > `./router.toml`)。

```bash
# 起動中のプロセスへ
kill -HUP <vectum の PID>

# コンテナの場合 (PID 1 で起動している想定)
docker kill --signal=HUP <container>
```

- 新設定は完全に read / parse / validate されてから atomic に切り替わる。
  invalid config、secret 環境変数の欠落、immutable 設定(`server.host` /
  `server.port` / `storage.path`)の変更では旧設定を維持して処理を継続し、
  `config_reload_failed` ログを出す。
- 成功時は `config_reloaded` ログが出る。どちらも構造化 JSON の stdout ログで
  確認できる。secret の値はログに出ない。`config_reloaded` は publish → 新 `[log]` 設定適用後に `log.lifecycle_info` で記録する(info 固定・レベルしきい値対象外なので旧/新レベルが `warn` / `error` でも出力される)。新設定の sync/async・queue_limit・worker fallback・ドロップ会計・FIFO を共有し、async キュー満杯時は通常ログ同様 drop-new 対象。失敗時は旧 log 設定を維持する(#110)。
- 失敗してもプロセスは旧設定で動き続ける。設定ファイルを修正して再度 SIGHUP を
  送る。immutable 設定を変更する場合だけプロセスを再起動する。
- reload 中も既存 Event / Delivery は維持される。削除した Destination を参照する
  pending Delivery は `unknown destination` として retry ののち dead-letter に
  なる。destination を戻してから `vectum dead retry <delivery-id>` で再配送できる。
- NATS / MQTT Destination の永続 session は DestinationManager が 200ms 間隔で
  live config と照合する。subject / topic / QoS / retain / timeout の変更は再接続せず
  次の request から反映し、broker / auth / MQTT client_id / keepalive の変更は新しい
  session を起動して旧 session を retire する(受付済み in-flight は deadline まで完了、
  新規 request は retryable)。詳細は [delivery.md](./delivery.md#永続接続-session-の管理-107)。
- 変更可能な項目と既存 Delivery の意味論は
  [configuration.md](./configuration.md#configuration-hot-reload-40) を参照。
- reloader は RootSupervisor 配下の supervised actor として起動され、自身の
  subject/pid を persistent_term に登録する。異常終了や kill 時は Supervisor が
  再起動して登録を更新するため、SIGHUP による reload を継続できる。
- SIGHUP 経路は `request_reload_live` で生存確認し、`ReloadWithAck(reply)` を送って
  monitor 付きで最大 1000ms ack を待つ。reloader が未起動・停止中(起動直後や再起動中)・
  死亡済み(登録が終了済み reloader を指す場合を含む)、または生存確認後に ack 前に落ちた場合は
  50ms 待って現在登録されている reloader へ 1 回だけ再試行する。ack 待ちタイムアウトは
  再試行せず直ちに失敗し、再試行も含め ack を得られない場合は
  `config_reload_failed`(`reason = "reloader_unavailable"`) を出し、旧設定を
  維持してプロセスは継続する(クラッシュしない)。失敗した reload 要求は
  `config_reload_failures_total` に 1 回ずつ計上する(Metrics actor が無い場合は
  no-op、#111)。内部・テスト用の `request_reload` は従来どおり `Reload` を送るだけ。
- 監視木の起動に失敗した場合(設定ファイルは検証済みでも子プロセス起動に失敗した
  場合など)は `failed to start services: ...` で exit 1 する。
- shutdown 開始後の SIGHUP は無視される。SIGTERM / SIGINT の graceful shutdown は
  従来どおり。

## Graceful Shutdown

SIGTERM / SIGINT を受けると次の順で停止する。

1. 受付停止フラグを立てる。`POST /events` と `GET /ready` は `503` を返し、LB による drain が可能。HTTP の受付・source batch flush・source worker 起動は `with_accept_guard` を取得してから停止フラグを確認するため、guard 内で shutdown 中なら受付は `503` を返し、source batch は永続化・ACK せず drop し、source worker 起動は spawn せずスキップする(drain が `active_accepts` 0 を観測して終了する競合を防ぐ)
2. dispatcher は新しい Delivery の claim と reaper を止める(実行中の自動 prune はバッチ境界で中断する)。NATS / MQTT Source worker は新規受信を停止し、未 flush の source batch は永続化・ACK せず破棄する。NatsManager / MqttManager は次回の ≤200ms reconcile tick で shutdown を検知して live source worker に Stop を送り、worker は `with_accept_guard` 付きの guarded drop で元の受信順に `*_message_dropped` を記録して終了する(panic は adapter error として記録して抑止)
3. 実行中の配送ワーカーと spawn 予約 (`pending_spawns`)、非同期タスク (`active_tasks`。自動 prune ワーカーと live source worker を含む)、in-flight POST 受付の完了を待つ。source worker 起動は `with_accept_guard` 内で shutdown を再確認して許可し、起動時は worker より先に tracker を起動する。tracker が `task_started` で `active_tasks` を所有してから worker を spawn・worker/manager を監視し、spawn 失敗時は worker を残さず、monitor 失敗や manager 死亡時は worker を停止/kill したうえ guarded after で枠をちょうど 1 回解放する(manager の accept guard は tracker の枠確保まで保持)。`wait_for_drain` は source worker の drop ログ出力と終了を待つ。猶予は既定 10 秒(`VECTUM_SHUTDOWN_GRACE_MS` で変更可)。永続 destination session はこの間も開いたままで、drain 中ワーカーの配送を継続する
4. drain 完了後の post-drain hook で NATS / MQTT destination session(active + retiring)を残り猶予内に stop し、猶予超過分は kill する。未完了 Delivery は次回起動時の復旧で再開される
5. source worker の drop と終了を待った後に `shutdown_complete` を記録し、残り猶予の範囲(`min(remaining_ms, 2000)`)で非同期ログを flush してから `halt(0)` する

`shutdown_started` ログには `grace_ms` / `active_workers` / `pending_spawns` /
`active_accepts` / `active_tasks` を記録する。

in-flight の `POST /events` は受付時に数えられ、猶予内なら `call_accept` の commit まで待つ。猶予を過ぎた受付は中断され、書きかけの更新はジャーナルによりロールバックされ、次回起動時の復旧で再開される。

listen socket の明示 close はせず 503 応答で drain し、`shutdown_complete` とログ flush 後に `halt(0)` で即終了する。SQLite 接続の明示 close はしない。

SIGTERM / SIGINT の graceful shutdown と SIGHUP の reload に加え、OTP 標準の `SIGQUIT`(通常 `halt`、exit status 0、crash dump なし)と `SIGUSR1`(`Received SIGUSR1` を slogan とする crash dump を書いて `halt`、exit status 1)の挙動を維持する。

### ヘルスチェックの使い分け

| Endpoint | 意味 | shutdown / 依存障害時 |
| --- | --- | --- |
| `GET /health` | liveness。プロセス生存のみで config/store/metrics を解決しない | 常に `200` |
| `GET /ready` | readiness。shutdown フラグと live Store への ping のみ(metrics / config snapshot 非依存) | shutdown 中・Store 不在/無応答は `503`、Store 生存なら `200` |

`/metrics` と `POST /events` は従来どおり config/store/metrics の生存が必要(準備中・不在は `503`)。LB や orchestrator は `/ready` を drain・再起動判定に使い、`/health` の失敗だけを異常終了の合図にする。

### 猶予時間とコンテナの stop timeout

既定の 10 秒は `docker stop` や Kubernetes の一般的な猶予(`terminationGracePeriodSeconds`)と同程度。ワーカー完了を確実に待つには `VECTUM_SHUTDOWN_GRACE_MS` を stop timeout より短く設定するか、逆に stop timeout を延長する。猶予内に終わらない配送は強制切断され、起動時復旧で再配送される(at-least-once のため重複は増える)。

## NATS Adapter の運用 (#34)

`type = "nats"` の Source / Destination を設定すると Core NATS と接続する。設定例は
`examples/nats.toml`、スキーマは [configuration.md](./configuration.md)、配送意味論は
[delivery.md](./delivery.md) を参照。

- 認証は `token_env` / `password_env` で環境変数から渡す。broker URL に credentials を
  埋め込む設定は拒否される。秘密値はログ・エラーに出力されない
- NATS source は broker 障害・切断時に capped backoff (500ms〜5000ms) で自動再接続し、
  同じ subject を再購読する。broker が起動する前から vectum を起動しておいても、
  broker 起動後に接続・処理を開始する
- `source_start` (FFI 接続プロセスの起動) が連続失敗した場合は 250ms〜5000ms の capped
  backoff で再試行し、成功で失敗状態をリセットする。確立済み接続プロセスの異常終了も同じ
  250ms〜5000ms の capped backoff で再起動し、接続プロセスが 10,000ms 以上生存していた場合は
  連続失敗回数を 1 に戻す。失敗・異常終了時は `nats_error` ログ(`connection process exited` を含む)を出し、
  `source_start` の失敗理由は型付き `source_error.SourceError` として扱い、ログの `reason` 文言と backoff は
  従来どおり(#99,#111)
- 送信側バックプレッシャー(#103): owner worker のメールボックス長が high=128 以上になると
  接続プロセスは `{active, once}` の再設定を止めてソケット読み取りを一時停止する。worker は
  各 Raw イベント処理後(デコード破棄を含む)に resume を送り、キューが low=64 以下になって
  から再開する。一時停止中もソケットバッファ/パーサ状態を保持して FIFO とメッセージ損失
  ゼロを維持し、stop / owner 死亡 / `max_bytes` 変更 / keepalive PING 送信は継続する。
  broker からの切断通知や PING/PONG 応答の処理は低水位到達まで遅延し得る。pause からの resume では待機中 PING の基準時刻を現在時刻へ更新し、遅延して読んだ応答で誤タイムアウトしない
- ソース接続の TCP/TLS には `send_timeout`(既定 5000ms)+ `send_timeout_close` を設定し、
  送信タイムアウト時は abortive close で接続を畳む(#103)
- 受信メッセージは source worker が最大 32 件 / 4 MiB / 2 ms にまとめて 1 トランザクションで
  永続化する(#109)。Stop / ManagerDown / shutdown 時は未 flush の pending を永続化せず
  破棄し、shutdown 中の Stop / ManagerDown(および shutdown drop)は元の受信順で項目ごとに `nats_message_dropped` を記録する(shutdown 外の reload / plain stop は記録しない)。NATS には ACK/再配信がないため、
  停止時に最大 2 ms 分の pending が失われ得る。Metrics actor 不在時も Store が生きていれば永続化は継続し、metrics 計測のみ省略する(拒否ログは維持)
- プロトコルの control line は 1 MiB(`MAX_LINE_BYTES`、CRLF を除く)以下。CRLF が
  バッファ済みでも分割到着でも同じ上限を適用し、ちょうど MAX の行は `\r`/`\n` が別到着して
  `\r` が MAX+1 byte 目で待機していても受理する。超過行は `protocol: control line too long` で
  切断・再接続し、one-shot publish は retryable、Destination session の該当 publish は
  retryable 失敗になる
- broker 障害や NATS worker の kill は HTTP Ingress / Dispatcher / Storage を止めない。
  NatsManager が worker を再起動し、`/health`・`/ready`・`/metrics` と HTTP POST は
  通常どおり応答する。NATS 接続状態は `/ready` には含めない(readiness は受付・DB のみ)
- NATS destination は接続 identity(`broker` / credentials のハッシュ key)ごとの永続
  session で配送する(#107)。broker URL の IPv6 literal host は `inet6` で接続する。最大 256 pending を多重化し、publish/PING 送信は per-request deadline の残り予算を socket `send_timeout` に都度使い、送信 timeout は該当 publish を `Timeout`、abortive close 後の残り pending を `connect: timeout` retryable にして backoff 再接続する(成功時は通常 5000ms に戻す)。500ms〜5000ms の capped
  backoff で再接続する。server `-ERR` の不正 UTF-8 は線形時間 sanitizer(valid run を slice、連続不正バイトをまとめて `?`、1 MiB line でも安全)で `?` に置換して分類する。handshake の認証失敗は `failed_permanent`、server `max_payload`
  超過は該当 publish を permanent 失敗にする。接続確立後の subject-scoped publish
  permission `-ERR` は最古の未確認 publish だけを permanent 失敗にし、session は active の
  まま他 subject の publish を継続できる。active 接続中の接続レベル認証エラーなどその他の active `-ERR` は
  retryable として切断・backoff 再接続し(資格情報が拒否され続ければ次の handshake で
  failed_permanent)、timeout・切断も retryable。server close 後は通常再接続。session は
  DestinationManager 配下で管理され、詳細は
  [delivery.md](./delivery.md#永続接続-session-の管理-107) を参照
- SIGHUP hot reload で NATS source を追加・削除・broker/subject/credentials 変更すると、
  NatsManager が 200ms 間隔の照合で worker を停止/再起動する。NATS destination は
  subject / timeout 変更では再接続せず、broker / credentials 変更では新しい session を
  起動して旧 session を retire する(受付済み in-flight は deadline まで完了、新規は
  retryable)。broker に到達できない状態でも reload は成功し、再接続は session / worker が
  継続する
- SIGTERM / SIGINT では shutdown フラグを立てて新規 NATS メッセージを受理せず、manager が次の ≤200ms reconcile tick で shutdown を検知して live worker に Stop を送る。worker は `with_accept_guard` 付きで未 flush pending を元順に `nats_message_dropped` として記録し(panic は adapter error として抑止)、接続を閉じて終了する。source worker 起動は `with_accept_guard` 内で shutdown を再確認し、worker より先に起動する tracker が `active_tasks` を所有する。`wait_for_drain` はその worker の終了を待ち、destination session は drain 完了後の post-drain hook で残り猶予内に閉じる。猶予超過時はプロセス終了とともに切断される
- 観測: `nats_worker_*` / `nats_connecting` / `nats_connected` / `nats_disconnected` /
  `nats_reconnecting` / `nats_error` / `nats_message_rejected` / `nats_message_dropped` /
  `nats_publish_failed` / `destination_session_started` / `destination_session_stopped` /
  `destination_session_exited` / `destination_session_restarting` /
  `destination_session_start_failed` ログと、共通の `events_received_total` /
  `events_rejected_total` / Delivery メトリクスを使う
- Core NATS に対応し、JetStream は使用しない。broker 側の永続化・Ack・consumer group・
  offset 管理はなく、配送保証は Vectum の SQLite 永続化 + 再試行による at-least-once
  (重複は Consumer が Envelope ID で冪等処理する)。NATS 障害中に sub がいないメッセージは
  broker に保持されないため、必要な場合は NATS 側の JetStream や別 Broker を併用する
- `tls://` はシステム CA での `verify_peer` + ホスト名検証を行い、テスト用 TLS 終端
  プロキシとテスト CA の一時注入で信頼できない証明書拒否・trusted CA 正常系・
  ホスト名不一致拒否を検証している(外部 broker 不要、本番検証設定は変更なし)

## MQTT Adapter の運用 (#33)

`type = "mqtt"` の Source / Destination を設定すると外部 MQTT Broker と接続する。設定例は
`examples/mqtt.toml`、スキーマは [configuration.md](./configuration.md)、配送意味論は
[delivery.md](./delivery.md) を参照。

- 対象は MQTT 3.1.1 の QoS 0/1 と `mqtt://` / `mqtts://`。MQTT 5、QoS 2、Will、
  MQTT プロトコルとしての persistent session (clean session=false) は使わない(Vectum
  側の宛先永続接続 session はこれと別物)。QoS 2 は設定エラー、購読後に QoS 2 / 予約
  QoS 3 PUBLISH を受けた場合はプロトコルエラーとして切断・再接続する
- 認証は `username` + `password` / `password_env` を環境変数から渡す。broker URL に
  credentials を埋め込む設定は拒否される。秘密値はログ・エラー・`last_error` に出力されない
- MQTT source は broker 障害・切断時に capped backoff (500ms〜5000ms) で自動再接続し、
  同じ topic filter を再購読する。handshake 中に SUBACK 前に届いた有効な PUBLISH は per-frame
  64 KiB(`HANDSHAKE_FRAME_LIMIT`)に加え aggregate で PUBLISH body 合計 64 KiB・最大 1024 frame に
  制限して順にバッファし、SUBACK 後に 1 回の iolist 結合で active parser へ replay する(aggregate
  超過は `protocol: pre-SUBACK buffer too large`、不正/per-frame 超過 frame は handshake error)。
  active の keepalive は絶対 deadline で管理し、連続受信や queued ACK で
  PINGREQ 送信・PINGRESP timeout が遅延しない。PINGRESP が返らなければ再接続する。broker が
  起動する前から vectum を起動しておいても、broker 起動後に接続・処理を開始する
- `source_start` (FFI 接続プロセスの起動) が連続失敗した場合は 250ms〜5000ms の capped
  backoff で再試行し、成功で失敗状態をリセットする。確立済み接続プロセスの異常終了も同じ
  250ms〜5000ms の capped backoff で再起動し、10,000ms 以上生存していた場合は連続失敗回数を
  1 に戻す。失敗・異常終了時は `mqtt_error` ログ(`connection process exited` を含む)を出し、
  `source_start` の失敗理由は型付き `source_error.SourceError` として扱い、ログの `reason` 文言と backoff は
  従来どおり(#99,#111)
- 送信側バックプレッシャー(#103): owner worker のメールボックス長が high=128 以上になると
  接続プロセスは `{active, once}` の再設定を止めてソケット読み取りを一時停止する。worker は
  各 Raw イベント処理後(デコード破棄を含む)に resume を送り、キューが low=64 以下になって
  から再開する。一時停止中もソケットバッファ/パーサ状態を保持して FIFO とメッセージ損失
  ゼロを維持し、stop / owner 死亡 / `max_bytes` 変更 / `mqtt_ack` / keepalive タイマーは
  処理する。broker からの切断通知や PINGRESP の処理は低水位到達まで遅延し得る。一時停止中も
  keepalive 間隔ごとに未読 PINGRESP の有無に関わらず `PINGREQ` を送り続け、PONG タイムアウト
  判定は抑止する。resume 時に待機中 `PINGREQ` の送信時刻基準を現在時刻へリセットし、遅延して
  読んだ応答で即時再接続しない
- ソース接続の TCP/TLS には `send_timeout`(既定 5000ms)+ `send_timeout_close` を設定し、
  送信タイムアウト時は abortive close で接続を畳む(#103)
- 受信メッセージは source worker が最大 32 件 / 4 MiB / 2 ms にまとめて 1 トランザクションで
  永続化する(#109)。Stop / ManagerDown / shutdown 時は未 flush の pending を永続化せず
  破棄し、shutdown 中の Stop / ManagerDown(および shutdown drop)は元の受信順で項目ごとに `mqtt_message_dropped` を記録する(shutdown 外の reload / plain stop は記録しない)。clean session では broker が
  再接続後に未 ACK メッセージを再配信する保証がないため、Stop / ManagerDown / hot reload /
  shutdown / storage 利用不可 / persist 失敗で ACK しなかった QoS 1 PUBLISH や pending
  batch は失われ得る(at-most-once 的な既知の制限、graceful shutdown では最大 2 ms の
  wait window 分)。Metrics actor 不在時も Store が生きていれば永続化と QoS 1 ACK を継続し、metrics 計測のみ省略する(拒否ログは維持)。MQTT プロトコルとしての persistent session (clean session=false) は
  現行機能に含まれない
- broker 障害や MQTT worker の kill は HTTP Ingress / Dispatcher / Storage / NATS Adapter を
  止めない。MqttManager が worker を再起動し、`/health`・`/ready`・`/metrics` と HTTP POST は
  通常どおり応答する。MQTT 接続状態は `/ready` には含めない(readiness は受付・DB のみ)
- MQTT destination は接続 identity(`broker` / credentials / client_id / keepalive のハッシュ
  key)ごとの永続 session で配送する(#107)。broker URL の IPv6 literal host は `inet6` で接続する。topic / client_id / username / password は UTF-8 65535 bytes 以下。最大 256 pending を多重化し、publish/PUBLISH+PINGREQ 送信は per-request deadline の残り予算を socket `send_timeout` に都度使い、送信 timeout は該当 publish を `Timeout`、abortive close 後の残り pending を `connect: timeout` retryable にして backoff 再接続する(成功時は通常 5000ms に戻す)。500ms〜5000ms の
  capped backoff で再接続する。client_id 未指定時は session ごとに 1 回 `vectum-dst-*` を
  生成して再接続でも維持する。QoS 1 は PUBACK、QoS 0 は PINGREQ/PINGRESP を確認し、
  `CONNACK` の認証・権限エラー(4/5)は permanent、その他は retryable。session は
  DestinationManager 配下で管理され、詳細は [delivery.md](./delivery.md#永続接続-session-の管理-107)
  を参照
- SIGHUP hot reload で MQTT source を追加・削除・broker/topic/qos/credentials 変更すると、
  MqttManager が 200ms 間隔の照合で worker を停止/再起動する。MQTT destination は
  topic / qos / retain / timeout 変更では再接続せず、broker / credentials / client_id /
  keepalive 変更では新しい session を起動して旧 session を retire する(受付済み in-flight は
  deadline まで完了、新規は retryable)。broker に到達できない状態でも reload は成功し、
  再接続は session / worker が継続する
- SIGTERM / SIGINT では shutdown フラグを立てて新規 MQTT メッセージを受理せず
  (QoS 1 は ack しない)、manager が次の ≤200ms reconcile tick で shutdown を検知して live worker に Stop を送る。worker は `with_accept_guard` 付きで未 flush pending を元順に `mqtt_message_dropped` として記録し(panic は adapter error として抑止)、接続を閉じて終了する。source worker 起動は `with_accept_guard` 内で shutdown を再確認し、worker より先に起動する tracker が `active_tasks` を所有する。`wait_for_drain` はその worker の終了を待ち、destination
  session は drain 完了後の post-drain hook で残り猶予内に閉じる。猶予超過時はプロセス
  終了とともに切断される
- QoS 1 source メッセージの PUBACK は永続化成功、または invalid JSON / missing type /
  no route / transform 失敗 / oversize の恒久的な拒否の確定後に返す。batch では
  正規化拒否は即時 ACK、commit 成功項目は commit 後に ACK、制約エラーで隔離された一部
  失敗は成功項目のみ ACK(失敗項目は ACK しない)、外側 storage 障害・panic・shutdown 時は
  ACK しない。QoS 0 は ack しない。clean session のため ACK しなかった項目が broker に
  保持・再配信されることは保証されず、永続化に失敗した取り込みは at-most-once の既知の
  制限を持つ
- payload 上限は `[server].max_body_bytes`。上限超過の PUBLISH は payload をバッファせず
  読み捨てて拒否し、adapter は生き続ける。上限を超える remaining length の非 PUBLISH
  フレームはプロトコルエラーとして切断・再接続する
- `retain` は PUBLISH フラグへ反映するが、retained message の保存・配信・削除は broker の
  仕様に従う
- MQTT 3.1.1 の clean session で接続するため、切断中のメッセージを broker が保持することは
  前提にしない。Vectum の配信保証は SQLite 永続化 + 再試行による at-least-once で、
  QoS 1 の timeout / retry による重複は Consumer が Envelope ID で冪等処理する。
  QoS 0 destination は broker 層で at-most-once。broker 側の永続化は前提にしない
- 観測: `mqtt_worker_*` / `mqtt_connected` / `mqtt_disconnected` / `mqtt_reconnecting` /
  `mqtt_error` / `mqtt_message_rejected` / `mqtt_message_dropped` / `mqtt_publish_failed` /
  `destination_session_started` / `destination_session_stopped` /
  `destination_session_exited` / `destination_session_restarting` /
  `destination_session_start_failed` ログと、共通の `events_received_total` /
  `events_rejected_total` / Delivery メトリクスを使う。再接続待ちは最大 5 秒の backoff のため、
  障害中もログは最大でも約 5 秒間隔に抑えられる
- `mqtts://` はシステム CA での `verify_peer` + ホスト名検証を行う。テスト用 TLS 終端
  プロキシとテスト CA の一時注入により、信頼できない証明書拒否・trusted CA 正常系・
  ホスト名不一致拒否を自動テストで検証している(外部 broker 不要、本番検証設定は変更なし)

## スケール境界

正式サポートは単一ノード。巨大 Streaming Platform は目的にしない。次が主要件なら Kafka 等を推奨する。

- 数百 MB/s 級の Event Stream
- 数億 Event の長期保持
- Partition Ordering
- Consumer Groups
- Offset Management
- Stream Processing
- Distributed Log

NATS Adapter は Core NATS の pub/sub を接続するだけで、JetStream の永続化・Ack・
consumer group・offset 管理・範囲 replay は提供しない。MQTT Adapter も MQTT 3.1.1 の
pub/sub を接続するだけで、Broker の代替や retained message 管理、MQTT プロトコルとしての
persistent session (clean session=false)、QoS 2 は提供しない。
