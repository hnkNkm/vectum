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

フィルタは object の dotted path を辿る。配列要素への添字アクセスは v0.1 対象外。

## Event Transformation (#35)

Route ごとに宣言的な変換を設定できる。任意コードやスクリプトは実行しない。

- **対象**: Event `data`(JSON Object)の field 操作と、Envelope `type` の差し替え
- **対象外**: Envelope `id` / `source` / `time` / `metadata` は変更しない。Metadata は受信ヘッダ由来の値をそのまま保持する
- **タイミング**: 受理時(および `vectum events replay` 時)に Routing Core の純関数として適用する。Transport Adapter には依存しない。ルートのフィルタ評価は変換前の Event に対して行う
- **保持**: SQLite の `events` には元の Event をそのまま保存し、変換後の送信 Envelope JSON は Delivery ごとに `deliveries.payload` へ snapshot として保存する。`deliveries.payload` が NULL の Delivery は元 Event から Envelope を組み立てる(変換なし / 変換結果が元 Envelope と同一 / 旧行)
- **操作順**: `select` → `drop` → `rename` → `map` → `set` → `type`。詳細は [routing.md](./routing.md#event-transformation-35)
- **path**: object の dotted path(空でない segment を `.` で連結)。配列添字は扱わない。`data` が object でない場合、field 操作を設定していると変換失敗になる(`type` のみの変換は配列などでも適用可能)
- **欠損と null**: 参照元 path が存在しない `rename` / `map` は何も書かずにスキップする。値が `Null` の場合は存在する値として移動・コピーする
- **衝突と型**: `rename` / `map` の書き込み先が既に存在する場合は上書きせず衝突エラー。書き込み先の途中が object でない場合もエラー。`set` は既存値を上書きする
- **失敗時**: 設定検証で検出できる不正(未知キー・不正 path・競合・型不正)は起動時 / `validate` で失敗する。実行時の変換失敗や同一 destination への異なる変換結果の衝突は、Event を永続化する前に `422` で拒否し、`event_rejected` ログと `events_rejected_total` で観測できる。変換失敗は dead letter や retry にはしない
- **replay**: `events replay` は現行ルートの変換を再評価し、新しい Event と変換後 payload の Delivery を作る。変換失敗・destination 衝突時は何も書き込まずエラー終了する
