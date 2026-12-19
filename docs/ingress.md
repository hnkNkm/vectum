# Ingress と Source

受信は HTTP Ingress、NATS Source Adapter (#34)、MQTT Source Adapter (#33) に対応する。
SQS / Kafka / WebSocket は将来 Adapter。どの経路も受理後の Event 正規化、
`route.plan_deliveries`(transform 含む)、SQLite 永続化、metrics / ログは共通の
`accept` / `ingest` を使う。

NATS / MQTT Source の接続プロセスは、オーナー worker のメールボックス長による送信側バックプレッシャーを持つ(#103)。ウォーターマークは high=128 / low=64 で固定。`{active, once}` を再設定する前に worker の `message_queue_len` を確認し、high 以上ならソケット読み取りを一時停止する。worker は各 Raw イベントを処理した後(厳密デコードで破棄された不正イベントを含む)に `source_resume` で `resume` を送り、キューが low 以下(または境界付きタイマー確認で低水位を確認)のときだけ再開する。一時停止中もソケットバッファとパーサ状態(NATS の `buf` / `discard`、MQTT の `buf` / `discard` / `pending`)を保持し、FIFO 順序とメッセージ損失ゼロを維持する。一時停止中も stop、owner の DOWN、`max_bytes` 変更、MQTT の `mqtt_ack`、keepalive タイマーは処理するため、停止・設定変更・owner 死亡で大量バックログを待たない。broker からの切断通知や PING/PONG 応答の処理は低水位到達まで遅延し得る(NATS の keepalive PING 送信は継続する。MQTT は一時停止中も keepalive 間隔ごとに未読の PINGRESP があっても `PINGREQ` を送り続け、PONG タイムアウト判定は抑止する。resume 時は待機中の `PINGREQ` の送信時刻基準を現在時刻へリセットし、低水位到達まで読めなかった応答で即座に誤タイムアウト再接続しない)。NATS の pause からの resume でも待機中 PING の基準時刻を現在時刻へ更新する。active の MQTT keepalive は絶対 deadline で管理し、連続受信や queued ACK で遅延しない。ソース接続の TCP/TLS には `{send_timeout, 5000}` と `{send_timeout_close, true}` を設定し、エラー終了時は abortive close でソケットを閉じる。

### Source batching (#109)

NATS / MQTT Source worker は受信メッセージを最大 32 件 / 4 MiB / 2 ms の batch にまとめ、`ingest.persist_many` → `storage.call_accept_many` で 1 トランザクション永続化する。1 件目は上限を超えても受理し、追加直後に flush する。2 件目以降は item / byte 上限を超える前に pending を flush してから新 batch を開始する。item 上限、byte 上限、2 ms wait deadline、selector timeout、非 batchable event(control event)、decode エラーでは pending を flush する。control event(connected / disconnected / reconnecting / error / oversize / invalid 等)は pending を flush してから即時処理し、順序を保つ。Stop / ManagerDown では pending を永続化・ACK せず破棄する。`flush_batch` は停止フラグ確認より先に `shutdown.with_accept_guard` を取得し、guard 内で shutdown 中なら pending を永続化・ACK せず drop する(shutdown drain が `active_accepts` 0 を観測して終了する競合を防ぐ)。各 Raw 処理後(デコード破棄を含む)には従来どおり `source_resume` を呼ぶ。

- pending batch は Stop / ManagerDown / shutdown では永続化も ACK もせず破棄する(no-ACK-on-shutdown を維持)。shutdown 中の Stop / ManagerDown では元の受信順で `drop_batch` を呼び、項目ごとに `nats_message_dropped` / `mqtt_message_dropped` を記録する(shutdown 外の hot reload / plain stop は drop ログなしで破棄)。graceful shutdown では NatsManager / MqttManager が次の ≤200ms reconcile tick で shutdown を検知して live worker に Stop を送り、worker は `with_accept_guard` 付きの guarded drop(panic は adapter error として抑止)後に終了する。source manager の worker 起動は `with_accept_guard` 内で shutdown を再確認してから許可し、起動時は worker より先に tracker を起動して `task_started` で `active_tasks` を所有する(guarded after で 1 回解放、manager 死亡時は worker を停止/kill)。`wait_for_drain` は worker の終了を待ってから `shutdown_complete` に進む。**MQTT Source は clean session のため、未 ACK の QoS 1 メッセージや pending batch を broker が再接続後に再配信する保証はない**。Stop / ManagerDown / hot reload による worker 停止、shutdown、storage 利用不可、persist 失敗で ACK しなかった項目は失われ得る。graceful shutdown では flush 前の pending(最大 2 ms の wait window 分)が破棄され、commit 完了後の shutdown では ACK を抑制する。NATS にも ACK/再配信はない。したがって MQTT/NATS Source の受理から永続化までは at-most-once の既知の制限を持ち、Vectum の at-least-once は SQLite に永続化された Event / Delivery の再試行から先を保証する。MQTT プロトコルとしての persistent session (clean session=false) は現行機能に含まれない。
- flush は `run_guarded_value` 内で `shutdown.with_accept_guard` を取得してから停止フラグを確認し、停止中なら `drop_batch`、そうでなければ `handle_batch` を実行する。in-flight commit を shutdown drain が待ち、panic 時は guard を解放し adapter error をログする。
- NATS は項目ごとに live config / source 存在 / oversize / `accept.normalize_nats` を処理し、正常項目を `persist_many` に渡す。ログ・metrics・拒否は従来どおり項目ごとに 1 回。Metrics actor 不在時は永続化を継続して計測だけ省略し、拒否ログは項目ごとに維持する。
- MQTT は項目ごとに `accept.normalize_mqtt` と packet metadata(gen / packet_id / qos)を処理する。QoS 1 ACK は次の matrix に従う: 正規化拒否(invalid JSON / missing type / no route / transform / oversize)は拒否直後に ACK、batch commit 成功項目は commit 後に ACK、制約で隔離された一部失敗は成功項目のみ ACK(失敗項目は ACK せず、clean session のため broker 再配信は保証されない)、外側 storage failure / timeout は全項目 ACK なし、panic 時は ACK なし、flush 前 shutdown は破棄して persist / ACK なし、commit 中 shutdown は commit 完了後に ACK を抑制する。QoS 0 は ACK なし。接続 gen / packet_id guard は維持する。Metrics actor 不在時は永続化と QoS 1 ACK を継続して計測だけ省略する(拒否ログは維持)。

## HTTP Ingress

### エンドポイント

Source は `path`(未指定時は `/events/<name>`)で HTTP POST を受ける。

```http
POST /events/:source
```

`:source` は設定上の Event Source 名。Source に `path` を明示すると、そのパス
(例 `POST /hooks/github`) が受信パスになる。照合はパス文字列の完全一致
(大文字小文字区別あり)。`Content-Type` はパラメータを除いたメディア型が
`application/json` と完全一致する必要がある(`+json` サフィックスは不可)。
受理した場合は `202 Accepted`。永続化完了前に 202 を返してはならない。

| 状況 | 応答 |
| --- | --- |
| 未知の Source / 受信パス | `404` |
| Event Type 不明、JSON 不正 / body が読めない | `400` |
| `Content-Length` 欠落 | `411` (`length required`) |
| `Content-Length` が不正(空・非数値・負数・0・カンマ区切り複数値・宣言長超過バッファ) | `400` (`invalid content-length`) |
| HMAC / Bearer 検証失敗 | `401` |
| Payload 上限超過 / 単一の `chunked` `Transfer-Encoding` | `413` (`payload size exceeded`) |
| 単一の `Transfer-Encoding` があり `chunked` を含まない | `400` (`invalid transfer-encoding`) |
| 重複 `Content-Length` / `Transfer-Encoding`(HTTP/1) | `400` + `connection: close` + `content-length: 0`(Mist 解析段階。HTTP/2 は `RST_STREAM PROTOCOL_ERROR`、reset 済み stream の後続 in-flight frame は接続維持で無視) |
| `Content-Type` が `application/json` でない | `415` |
| Event Transformation 失敗 / 異なる変換結果の destination 衝突(#35) | `422` |

### HTTP ボディフレーミング

- vendored Mist 6.0.3 のフレーミング層(HTTP/1 `parse_headers` / HTTP/2 handler)は、同名ヘッダの Dict 畳み込み前に重複した `Content-Length` / `Transfer-Encoding` を大文字小文字非区別・等値/衝突を問わず拒否する。HTTP/1 は即時 `400 Bad Request` + `connection: close` + `content-length: 0` を返し、body 読み取り・handler 実行を行わず遅延・pipelined リクエストも処理しない(重複 framing header はすべて拒否される)。HTTP/2 は HPACK decode 後に検出して `RST_STREAM PROTOCOL_ERROR` を返し、HPACK dynamic-table context を更新して stream を作らず handler を呼ばない(send 失敗は既存の connection error 経路)。ローカルで `RST_STREAM` を送った直近最大 256 stream ID を保持し、その stream に後から届く in-flight の `DATA` / `WINDOW_UPDATE` / `HEADERS` は接続を維持するため無視する(`HEADERS` は HPACK dynamic table を同期するため decode するが stream を作らず handler を呼ばない。無視した `DATA` も接続レベルの receive window 更新と必要な connection `WINDOW_UPDATE` は処理する)。`RST_STREAM` を送っていない未知 stream への `DATA` / `WINDOW_UPDATE` は従来どおり protocol error として接続を閉じ、256 件から追い出された古い reset stream ID は未知 stream 扱いになる。vendored HTTP/2 request 解析は標準の leading-colon pseudo-header(`:method` / `:scheme` / `:path` / `:authority`)と bare 名の両方を受け付け、準拠したリクエストをルーティングする。
- 重複でない `Transfer-Encoding` ヘッダが ingress に届いた場合は body 読み取り前に拒否する。値に `chunked` を含む場合は `413 payload size exceeded`、含まない場合は `400 invalid transfer-encoding`。Mist の `read_body` は Content-Length 無しを 0 とみなし chunked を無制限に読むため、この経路で chunked を迂回しない。
- それ以外の `POST` は `Content-Length` が必須。ヘッダ名は大文字小文字を区別せず、trim 後の値が 10 進数字のみで 0 より大きく `[server].max_body_bytes` 以下であることを検証する。空・非数値・負数・0・カンマ区切りの複数値は `400 invalid content-length`、欠落は `411 length required`、上限超過は `413 payload size exceeded`。重複 `Content-Length` ヘッダは vendored Mist の解析段階で 400 になるため ingress には到達しない。`validate_content_length` 自体も複数ヘッダ値を `400` として拒否する。
- ボディは Mist の Connection body と内部バッファを使って宣言長ちょうどだけを読む bounded reader(`read_body_exact`)で処理する。ヘッダと一緒に既にバッファ済みの body が宣言長より長い場合や、宣言長を超えて読めた場合は `400 invalid content-length`(負の remaining による 500 を起こさない)。切り詰め・body 読み取りタイムアウト(Stream はチャンク受信ごとに 15 秒)・読み取りエラーは `400 invalid json`、UTF-8/JSON 不正も従来どおり `400 invalid json` になる。HTTP/2 Stream 分岐の `read_stream_body` は ingress の selector seam で単体テストし、HTTP/2 は必須の空 client `SETTINGS` を preface 後に送る prior-knowledge raw wire テストで、重複 framing header 拒否・reset 済み stream の後続 `DATA` / `WINDOW_UPDATE` 無視と同一接続上の有効 POST(`DATA` body)受理・未知 stream への `DATA` の接続エラーを確認する。HTTP/1 の重複 framing header 拒否も raw wire テストで確認する。フレーミング段階のエラー応答(HTTP/1 の Mist 重複 framing 400 / 411 / 400 invalid content-length / 400 invalid transfer-encoding / 413 / 400 invalid json)は `connection: close` を付けて返し、Mist が接続を閉じるため未読 body や遅延・pipelined な次リクエストを処理しない。
- 受理 guard(`shutdown.with_accept_guard`)を取得した後に shutdown フラグを確認する。guard 内で shutdown 中なら `503 shutting down` を返し、guard を解放する。`persist_event` と source worker の batch flush も同じ順序で、drain が `active_accepts` 0 を観測して終了する直前に受付処理が始まる競合を防ぐ。

永続化失敗時は `500`。`POST` は起動準備中(actor 未登録)や shutdown 中に `503` を返し、
`GET /ready` も shutdown 中は `503` になる。`GET /health` はプロセス生存のみを見て config/store/metrics を解決せず常に `200` を返す。`GET /ready` は shutdown フラグと live Store への ping だけで判定し、metrics actor や config snapshot が不在でも Store が生きていれば `200`、shutdown 中・Store 不在/無応答なら `503` を返す。`/metrics` と POST は従来どおり config/store/metrics の生存が必要。マッチする Route がなくても Source と
Event Type が取れれば `202` を返し、Delivery 件数は 0 になる。

Storage actor は単発の `Accept` に続く mailbox 内の連続 `Accept` を、追加タイマーなしで
最大 32 件まで非ブロッキングに取り込み、1 回の `accept_many` で commit して各 caller に
位置対応で reply する(#109)。非 `Accept` メッセージに当たった場合は batch commit 後に
処理して到着順を保つ。単発 POST の追加レイテンシはなく、`202` は durable commit 後、
shutdown 中は `503`、400 / 413 / 422 などの応答は従来どおり。

### HTTP Source 設定

`type` は省略可で既定 `"http"`。

```toml
[[sources]]
name = "github"
type = "http"
path = "/hooks/github"
type_from_header = "X-GitHub-Event"
hmac_secret_env = "GITHUB_WEBHOOK_SECRET"
hmac_header = "X-Hub-Signature-256"
```

| フィールド | 説明 |
| --- | --- |
| `name` | Source 識別子。受信パスの既定値 `/events/<name>` を決める |
| `type` | `"http"`(既定)。`"nats"` / `"mqtt"` は専用の Source 設定を参照 |
| `path` | 受信パス。既定は `/events/<name>`。`/` で始まり `/` 単独でなく、`?` `#`・C0/DEL/C1/Unicode whitespace を含まないこと。HTTP Source 間で重複不可。`/health` `/ready` `/metrics` と衝突不可 |
| `type_from_header` | HTTP ヘッダから Event Type を取る。RFC 7230 の HTTP header field-name (`tchar` のみ、空・空白・colon・制御文字・非 ASCII は不可) |
| `type_from_json` | Payload の dotted path から Event Type を取る |
| `type_fixed` | 固定の Event Type |
| `hmac_secret` / `hmac_secret_env` | 設定されていれば受信時に HMAC 検証する |
| `hmac_header` | 既定 `X-Hub-Signature-256`。RFC 7230 token のみ(空・空白・colon・制御文字・非 ASCII は不可)。HMAC と Bearer の両方が有効で `Authorization`(大小文字無視)の場合は設定エラー |
| `auth_bearer` / `auth_bearer_env` | 設定されていれば受信時に `Authorization: Bearer <token>` を検証する(欠落・不一致は `401`)。HMAC と併用時は両方の合格が必要(#38) |

Event Type の決定順は header → JSON フィールド → 固定値。`type_from_header` / `type_from_json` / `type_fixed` のいずれかが設定されていないと設定エラーになる。header / JSON の値が空・空白のみの場合は未取得扱いで次の設定へフォールバックし、いずれも取れない場合は受理しない。

未知 Source / 受信パスは受理しない。未知 Event Type でも、Type 自体が抽出できれば受理する。Route にマッチしなければ Delivery は作らない。

## NATS Source (#34)

```toml
[[sources]]
name = "nats-events"
type = "nats"
broker = "nats://127.0.0.1:4222"
subject = "events.>"
queue_group = "vectum-workers"
type_from_json = "type"
token_env = "NATS_TOKEN"
```

- `broker` へ接続し、`subject` を購読する。切断時は capped backoff で再接続し、自動で
  再購読する。`queue_group` 指定時は `SUB <subject> <queue_group> <sid>` で登録する
- 受信 payload は JSON 必須。Content-Type / HMAC / Bearer の HTTP 検証は行わない
  (NATS ではこれらを設定すると設定エラー)。認証は NATS の `CONNECT`
  (`token` / `token_env` または `username` + `password` / `password_env`) で行う
- Event Type は `type_from_json` → `type_fixed` の順で抽出する。`type_from_header` は不可
- プロトコルの control line は 1,048,576 bytes(`MAX_LINE_BYTES`、CRLF を除く)以下。CRLF が既にバッファにある場合も分割受信した場合も同じ上限を適用し、ちょうど MAX の行は `\r` と `\n` が別到着して `\r` が MAX+1 byte 目で一時待機していても受理する。MAX を超える行は `protocol: control line too long` として切断・再接続する(one-shot publish は retryable、Destination session は該当 publish を retryable 失敗にする)
- Payload 上限は `[server].max_body_bytes` と server の `max_payload` の小さい方。
  超過メッセージは payload を破棄して拒否し、接続は維持する
- 生成される Event の `source` は Source 名、`metadata` は小文字キーで
  `nats.subject`(実 subject)、`nats.reply`(reply がある場合)、
  `nats.queue_group`(設定時)を持つ。`metadata.nats.subject` のようにフィルタできる
- 受理時は HTTP と同じ `route.plan_deliveries`(transform 含む)と
  `ingest.persist` / `ingest.persist_many`(元 Event + 最大 1 Delivery/destination の同一 SQLite transaction、batch 時は複数項目をまとめて group commit)を通る。項目ごとに normalize / 拒否 / ログ / metrics を行い、batch 永続化でも各項目の結果は個別に扱う(#109)
- 受理前の拒否時は Event を永続化せず、`nats_message_rejected` と `event_rejected` をログし、
  `events_rejected_total` を加算する。adapter は落ちず次のメッセージを処理し続ける。
  永続化失敗時は `persist_failed` と `nats_message_rejected` をログして
  `events_rejected_total` を加算する。storage 利用不可時は `nats_message_rejected` のみログする

| 状況 | 扱い |
| --- | --- |
| JSON 不正 / UTF-8 不正 | 拒否 (`400`, `invalid json`) |
| Event Type 不明 | 拒否 (`400`, `missing event type`) |
| Payload 上限超過 | 拒否 (`413`, `payload size exceeded`) |
| Transform 失敗 / destination 衝突 | 拒否 (`422`、HTTP と同じメッセージ) |
| マッチする Route がない | 拒否 (`422`, `no matching routes`)。HTTP の「0 Delivery で受理」とは異なる |

NATS Source の worker は `NatsManager` 配下で source ごとに起動され、live config の
変更(追加・削除・broker/subject 変更)に追従する。worker や接続が落ちても HTTP
Ingress / Dispatcher / Storage には影響せず、manager が再起動する。

## MQTT Source (#33)

```toml
[[sources]]
name = "mqtt-sensors"
type = "mqtt"
broker = "mqtt://127.0.0.1:1883"
topic = "sensors/+/telemetry"
qos = 1
keepalive = 60
type_from_json = "type"
username = "vectum"
password_env = "MQTT_PASSWORD"
```

- MQTT 3.1.1 で `broker` へ接続し (clean session)、`topic` を設定 `qos` (0/1) で購読する。
  切断時は capped backoff (500ms〜5000ms) で再接続し、自動で再購読する。handshake(CONNECT/CONNACK/SUBSCRIBE) 中に SUBACK 前に届いた有効な PUBLISH は per-frame 上限 64 KiB(`HANDSHAKE_FRAME_LIMIT`)に加え、pre-SUBACK aggregate で PUBLISH body 合計 64 KiB・最大 1024 frame に制限して順にバッファし、SUBACK 後に元の順序で active parser へ 1 回の iolist 結合で replay する(MQTT 3.1.1 は SUBACK 前の retained/queued 配信を許す)。aggregate 上限超過は `protocol: pre-SUBACK buffer too large`、不正な pre-SUBACK frame / per-frame 64 KiB 超は `protocol: frame too large` 等の handshake error として切断・再接続する。active 中の keepalive は絶対 deadline で管理し、連続受信や queued ACK 処理で PINGREQ 送信・PONG timeout が遅延しない。PINGRESP が返らなければ再接続する
- `topic` は wildcard (`+` 単一 level、`#` 最終 level かつ level 全体)を許可する。
  `qos = 2` / MQTT 5 はスコープ外で、`qos = 2` は設定エラー
- 受信 payload は JSON 必須。Content-Type / HMAC / Bearer の HTTP 検証は行わない
  (MQTT source ではこれらを設定すると設定エラー)。認証は MQTT `CONNECT` の
  `username` + `password` / `password_env` で行う
- Event Type は `type_from_json` → `type_fixed` の順で抽出する(`type_from_header` は不可)
- Payload 上限は `[server].max_body_bytes`。上限超過の PUBLISH は payload をバッファせず
  読み捨てて拒否し、接続は維持する(フレーム全体のメモリ使用量は上限 + topic ヘッダ長に有界)。
  上限を超える remaining length の非 PUBLISH フレームはプロトコルエラーとして切断・再接続する
- 生成される Event の `source` は Source 名、`metadata` は小文字キーで
  `mqtt.topic`、`mqtt.qos`(`"0"` / `"1"`)、`mqtt.retain`(`"true"` / `"false"`)を持つ。
  `metadata.mqtt.topic` のようにフィルタできる
- 受理時は HTTP / NATS と同じ `route.plan_deliveries`(transform 含む)と
  `ingest.persist` / `ingest.persist_many`(元 Event + 最大 1 Delivery/destination の同一 SQLite transaction、batch 時は複数項目をまとめて group commit)を通る(#109)
- 受理前の拒否時は Event を永続化せず、`mqtt_message_rejected` と `event_rejected` をログし、
  `events_rejected_total` を加算する。adapter は落ちず次のメッセージを処理し続ける。
  永続化失敗時は `persist_failed` と `mqtt_message_rejected` をログして
  `events_rejected_total` を加算し、ack しない。storage 利用不可時は
  `mqtt_message_rejected` のみログして ack しない
- QoS 1 の PUBACK は永続化成功、または下記の恒久的な拒否が確定してから返す
  (恒久的な拒否を即 ACK することで poison メッセージの反復処理を避ける)。batch では正規化拒否は即時 ACK、commit 成功項目は
  commit 後に ACK、制約エラーで隔離された一部失敗は成功項目のみ ACK(失敗項目は ACK せず、clean session のため broker 再配信は保証されない)、外側 storage 障害・
  panic・shutdown 時は ACK しない。flush 前の pending は shutdown で破棄する。QoS 0 は
  ack しない(#109)
- active の keepalive は絶対 deadline で管理し、連続した受信フレームや queued ACK 処理で `PINGREQ` 送信や `PINGRESP` timeout 判定が遅延しない。一時停止中も keepalive タイマーは処理し、keepalive 間隔ごとに未読 PINGRESP の有無に関わらず `PINGREQ` を送り続ける。PONG タイムアウト判定は一時停止中抑止し、resume 時に待機中 `PINGREQ` の基準時刻をリセットする
- `client_id` 未指定時は接続ごとに一意な `vectum-src-*` を生成する。明示 `client_id` は正規化した同じ broker(scheme/host を小文字化、既定 port は mqtt 1883 / mqtts 8883 を補完、許容される末尾 `/` を無視、`mqtt` と `mqtts` は区別)上の他 MQTT source / destination と重複できない(client_id は大文字小文字区別、未指定同士は複数可)。MQTT プロトコルとしての
  persistent session (clean session=false) は使わないため、切断中のメッセージを broker が
  保持することは前提にしない
- **既知の制限(clean session)**: MQTT Source は未 ACK の QoS 1 PUBLISH / pending batch を Stop / ManagerDown / hot reload による worker 停止、shutdown、storage 利用不可、persist 失敗で失い得る。clean session では broker による再接続後の再配信は保証されないため、受理から永続化までの MQTT Source 取り込みは at-most-once 的であり、Vectum の at-least-once は SQLite 永続化後の Event / Delivery に適用される。graceful shutdown では 2 ms wait window 内の pending が破棄され(最大 2 ms 分)、commit 完了後の shutdown では ACK を抑制する。MQTT プロトコルとしての persistent session (clean session=false) は現行機能に含まれない

| 状況 | 扱い |
| --- | --- |
| JSON 不正 / UTF-8 不正 | 拒否 (`400`, `invalid json`) |
| Event Type 不明 | 拒否 (`400`, `missing event type`) |
| Payload 上限超過 | 拒否 (`413`, `payload size exceeded`) |
| Transform 失敗 / destination 衝突 | 拒否 (`422`、HTTP と同じメッセージ) |
| マッチする Route がない | 拒否 (`422`, `no matching routes`)。HTTP の「0 Delivery で受理」とは異なる |
| 購読後に QoS 2 / 予約 QoS 3 PUBLISH を受信 | プロトコルエラーとして切断・再接続(QoS 2 は対象外、QoS 3 は予約値) |
| 上限超過の非 PUBLISH フレームを受信 | プロトコルエラー(`protocol: frame too large`)として切断・再接続 |

MQTT Source の worker は `MqttManager` 配下で source ごとに起動され、live config の
変更(追加・削除・broker/topic/qos/credentials 変更)に追従する。worker や接続が
落ちても HTTP Ingress / Dispatcher / Storage / NATS Adapter には影響せず、manager が
capped backoff で再起動する。shutdown 時は新規メッセージを受理せず、manager が次の
≤200ms reconcile tick で Stop を送り、worker は `with_accept_guard` 付きで未 flush pending を
元順に `mqtt_message_dropped` として記録して接続を閉じ、終了する(panic は adapter error として
抑止)。`wait_for_drain` は worker より先に起動する tracker が `active_tasks` を所有する worker の終了を待つ。
