# Event Model

Transport 非依存の共通 Event Envelope。HTTP Webhook も NATS / MQTT Message も、内部では同じ形に正規化する。

## Envelope

```json
{
  "id": "01JXYZABCDEFGHJKMNPQRSTUVW",
  "source": "github",
  "type": "push",
  "time": "2026-08-23T00:00:00Z",
  "data": {},
  "metadata": {}
}
```

| フィールド | 必須 | 説明 |
| --- | --- | --- |
| `id` | はい | 内部採番。外部の Event ID は使わない |
| `source` | はい | Event Source 名 |
| `type` | はい | Event Type |
| `time` | はい | 受信時刻（UTC）。内部 Record 名は `timestamp` |
| `data` | はい | 正規化後の Payload |
| `metadata` | いいえ | HTTP headers、NATS subject / reply / queue_group (`nats.subject` / `nats.reply` / `nats.queue_group`)、MQTT topic / qos / retain (`mqtt.topic` / `mqtt.qos` / `mqtt.retain`)。いずれも小文字キー |

`id` は UUID v7。仕様は ULID も候補としていたが、v0.1 では UUID v7 に固定した。`vectum events replay` で作られた Event の `metadata` には元 Event ID を `replayed_from` として記録する。

## Event Type の決定順

- HTTP Source: `type_from_header`（HTTP Header）→ `type_from_json`（JSON フィールド）→ `type_fixed`
- NATS / MQTT Source: `type_from_json` → `type_fixed`（`type_from_header` は使えない）

HTTP の header 値や JSON 値が空・空白のみの場合は未取得として次の設定にフォールバックする。いずれも取れない場合は受理しない。

## Event Data と JSON 値

v0.1 の Payload は JSON Object または JSON Array を想定する。内部表現は再帰的な `EventValue`。

- `Null`
- `Bool`
- `Int`
- `Float`
- `String`
- `Array`
- `Object`

フィルタは object の dotted path を辿る。配列要素への添字アクセスは v0.1 対象外。Filter path(legacy filters / grouped condition leaf)は非空の dotted path で、`metadata.` プレフィックス時も remainder が同じ規則を満たす必要がある。

数値の等価・順序比較は `Int` / `Float` を正確に扱う。`Int` と `Float` の混在比較では `Int` を `Float` へ変換せず整数部と小数部で比較するため、2^53 を超える整数でも精度を失わない(例: `Int 9007199254740993` と `Float 9007199254740992.0` は等しくない)。配列の `contains` は同じ exact な等価比較を使い、JSON 由来の `Float` は有限値(NaN / Infinity を除く)を前提とする。`gt` / `gte` / `lt` / `lte` は両辺が `Int` / `Float` の場合のみ比較し、Data の `String` 値や文字列のフィルタ値を数値へは変換しない(`eq` / `neq` の型をまたぐ挙動も不変)。Metadata の文字列値はフィルタ `value` が数値のときだけ Metadata 比較層で数値化される(詳細は [routing.md](./routing.md))。

## Event Transformation (#35)

Route ごとに宣言的な変換を設定できる。任意コードやスクリプトは実行しない。

- **対象**: Event `data`(JSON Object)の field 操作と、Envelope `type` の差し替え
- **対象外**: Envelope `id` / `source` / `time` / `metadata` は変更しない。Metadata は受信ヘッダ由来の値をそのまま保持する
- **タイミング**: 受理時(および `vectum events replay` 時)に Routing Core の純関数として適用する。Transport Adapter には依存しない。ルートのフィルタ評価は変換前の Event に対して行う
- **保持**: SQLite の `events` には元の Event をそのまま保存し、変換後の送信 Envelope JSON は Delivery ごとに `deliveries.payload` へ snapshot として保存する。`deliveries.payload` が NULL の Delivery は、新規 Event では保存済み `events.envelope` をそのまま使い、legacy 行(`events.envelope IS NULL`)では元 Event から Envelope を組み立てる(変換なし / 変換結果が元 Envelope と同一 / 旧行)
- **操作順**: `select` → `drop` → `rename` → `map` → `set` → `type`。詳細は [routing.md](./routing.md#event-transformation-35)
- **path**: object の dotted path(空でない segment を `.` で連結)。配列添字は扱わない。`data` が object でない場合、field 操作を設定していると変換失敗になる(`type` のみの変換は配列などでも適用可能)
- **欠損と null**: 参照元 path が存在しない `rename` / `map` は何も書かずにスキップする。値が `Null` の場合は存在する値として移動・コピーする
- **衝突と型**: `rename` / `map` の書き込み先が既に存在する場合は上書きせず衝突エラー。書き込み先の途中が object でない場合もエラー。`set` は既存値を上書きする
- **失敗時**: 設定検証で検出できる不正(未知キー・不正 path・競合・型不正)は起動時 / `validate` で失敗する。実行時の変換失敗や同一 destination への異なる変換結果の衝突は、Event を永続化する前に `422` で拒否し、`event_rejected` ログと `events_rejected_total` で観測できる。変換失敗は dead letter や retry にはしない
- **replay**: `events replay` は現行ルートの変換を再評価し、新しい Event と変換後 payload の Delivery を作る。変換失敗・destination 衝突時は何も書き込まずエラー終了する


## Envelope Snapshot の永続化 (#108)

- `events` に nullable な `envelope` 列、`deliveries` に nullable な `claim_deadline_ms` 列を追加する。起動時の migrate が `deliveries.payload` と共通の `storage.ensure_column`(テキスト列用の薄いラッパー `ensure_text_column` を含む)で `pragma table_info(events)` を確認し、列が無ければ `ALTER TABLE events ADD COLUMN envelope text` を実行する。並行 migrate で ALTER がエラーになった場合は `pragma table_info` を再確認し、対象列が存在すれば冪等成功、存在しなければ元の ALTER エラーを返す(再確認失敗も元エラー、メッセージ・ロケール非依存、#111)。既存行は NULL のままバックフィルしない。
- 新規受理(HTTP / NATS / MQTT / replay)では Event ごとに 1 回だけ Envelope JSON を生成し、`events.envelope` に保存する。Delivery ごとには保存しない。
- `storage.get_event_body` / `call_get_event_body` は配送用の Envelope 本文を返す。`envelope` が non-null なら保存済み文字列をそのまま返し、payload/metadata を parse しない。legacy 行(`envelope IS NULL`)は従来どおり `get_event` + Envelope 再構成を使い、payload/metadata 破損時は `EventCorrupt(detail)` を返す。行欠損は `EventNotFound`、SQLite/actor 障害は `EventUnavailable`。
- `deliveries.payload` がある配送は自己完結した snapshot を使うため、Event row の読み出し・解析を一切行わず、Event row が欠損・破損していても配送できる。`deliveries.payload` が NULL の配送は `get_event_body` を使う。
- 新規 row では保存済み Envelope snapshot が配送の正となる。payload/metadata 列が後から破損しても保存済み Envelope で配送を継続する。保存済み Envelope が非 JSON の場合はその文字列をそのまま送り、列の型として decode できない場合は `EventUnavailable` として retry 対象にする(成功扱いにしない)。
- ディスク使用量は Event ごとに約 1 つの Envelope JSON 分増える(1KB Event のベンチマークで DB サイズ約 2.1x、accept 中央値 +6.5%、dispatch は約 2.3x 高速)。
