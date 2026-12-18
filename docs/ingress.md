# Ingress と Source

受信は HTTP Ingress、NATS Source Adapter (#34)、MQTT Source Adapter (#33) に対応する。
SQS / Kafka / WebSocket は将来 Adapter。どの経路も受理後の Event 正規化、
`route.plan_deliveries`(transform 含む)、SQLite 永続化、metrics / ログは共通の
`accept` / `ingest` を使う。

NATS / MQTT Source の接続プロセスは、オーナー worker のメールボックス長による送信側バックプレッシャーを持つ(#103)。ウォーターマークは high=128 / low=64 で固定。`{active, once}` を再設定する前に worker の `message_queue_len` を確認し、high 以上ならソケット読み取りを一時停止する。worker は各 Raw イベントを処理した後(厳密デコードで破棄された不正イベントを含む)に `source_resume` で `resume` を送り、キューが low 以下(または境界付きタイマー確認で低水位を確認)のときだけ再開する。一時停止中もソケットバッファとパーサ状態(NATS の `buf` / `discard`、MQTT の `buf` / `discard` / `pending`)を保持し、FIFO 順序とメッセージ損失ゼロを維持する。一時停止中も stop、owner の DOWN、`max_bytes` 変更、MQTT の `mqtt_ack`、keepalive タイマーは処理するため、停止・設定変更・owner 死亡で大量バックログを待たない。broker からの切断通知や PING/PONG 応答の処理は低水位到達まで遅延し得る(NATS の keepalive PING 送信は継続し、MQTT は一時停止中に outstanding PINGREQ のタイムアウトを抑止する)。ソース接続の TCP/TLS には `{send_timeout, 5000}` と `{send_timeout_close, true}` を設定し、エラー終了時は abortive close でソケットを閉じる。

### Source batching (#109)

NATS / MQTT Source worker は受信メッセージを最大 32 件 / 4 MiB / 2 ms の batch にまとめ、`ingest.persist_many` → `storage.call_accept_many` で 1 トランザクション永続化する。1 件目は上限を超えても受理し、追加直後に flush する。2 件目以降は item / byte 上限を超える前に pending を flush してから新 batch を開始する。item 上限、byte 上限、2 ms wait deadline、selector timeout、非 batchable event(control event)、decode エラーでは pending を flush する。control event(connected / disconnected / reconnecting / error / oversize / invalid 等)は pending を flush してから即時処理し、順序を保つ。Stop / ManagerDown では pending を永続化・ACK せず破棄する。各 Raw 処理後(デコード破棄を含む)には従来どおり `source_resume` を呼ぶ。

- pending batch は Stop / ManagerDown / shutdown では永続化も ACK もせず破棄する(at-least-once の no-ACK-on-shutdown を維持)。shutdown 時は項目ごとに `nats_message_dropped` / `mqtt_message_dropped` を記録する。MQTT QoS 1 は broker が再配信するが、NATS は停止時に最大 2 ms 分の pending が失われ得る。
- flush は既存の `run_admitted`(`run_guarded_value` + `shutdown.with_accept_guard`)で実行し、in-flight commit を shutdown drain が待つ。panic 時は guard を解放し adapter error をログする。
- NATS は項目ごとに live config / source 存在 / oversize / `accept.normalize_nats` を処理し、正常項目を `persist_many` に渡す。ログ・metrics・拒否は従来どおり項目ごとに 1 回。
- MQTT は項目ごとに `accept.normalize_mqtt` と packet metadata(gen / packet_id / qos)を処理する。QoS 1 ACK は次の matrix に従う: 正規化拒否(invalid JSON / missing type / no route / transform / oversize)は拒否直後に ACK、batch commit 成功項目は commit 後に ACK、制約で隔離された一部失敗は成功項目のみ ACK(失敗項目は再配信)、外側 storage failure / timeout は全項目 ACK なし、panic 時は ACK なし、flush 前 shutdown は破棄して persist / ACK なし、commit 中 shutdown は commit 完了後に ACK を抑制する。QoS 0 は ACK なし。接続 gen / packet_id guard は維持する。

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
| Event Type 不明、JSON 不正 | `400` |
| HMAC / Bearer 検証失敗 | `401` |
| Payload 上限超過 | `413` |
| `Content-Type` が `application/json` でない | `415` |
| Event Transformation 失敗 / 異なる変換結果の destination 衝突(#35) | `422` |

永続化失敗時は `500`。`POST` は起動準備中(actor 未登録)や shutdown 中に `503` を返し、
`GET /ready` も shutdown 中は `503` になる。マッチする Route がなくても Source と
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
| `path` | 受信パス。既定は `/events/<name>`。`/` で始まり `/` 単独でなく、`?` `#` 空白を含まないこと。HTTP Source 間で重複不可。`/health` `/ready` `/metrics` と衝突不可 |
| `type_from_header` | HTTP ヘッダから Event Type を取る |
| `type_from_json` | Payload の dotted path から Event Type を取る |
| `type_fixed` | 固定の Event Type |
| `hmac_secret` / `hmac_secret_env` | 設定されていれば受信時に HMAC 検証する |
| `hmac_header` | 既定 `X-Hub-Signature-256`。空・空白は設定不可 |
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
  切断時は capped backoff (500ms〜5000ms) で再接続し、自動で再購読する。keepalive
  間隔で PINGREQ を送り、PINGRESP が返らなければ再接続する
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
  (拒否メッセージの無限再配信を防ぐ)。batch では正規化拒否は即時 ACK、commit 成功項目は
  commit 後に ACK、制約エラーで隔離された一部失敗は成功項目のみ ACK、外側 storage 障害・
  panic・shutdown 時は ACK しない。flush 前の pending は shutdown で破棄する。QoS 0 は
  ack しない(#109)
- `client_id` 未指定時は接続ごとに一意な `vectum-src-*` を生成する。MQTT プロトコルとしての
  persistent session (clean session=false) は使わないため、切断中のメッセージを broker が
  保持することは前提にしない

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
capped backoff で再起動する。shutdown 時は新規メッセージを受理せず接続を閉じる。
