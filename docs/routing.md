# ルーティングとフィルタ

## ルール

```toml
[[routes]]
name = "github-push"
source = "github"
event = "push"
destinations = ["ci", "audit"]
```

複数 Destination への fan-out は `destinations` に列挙するか、複数ルールで書く。

```toml
[[routes]]
name = "order-to-inventory"
source = "sales"
event = "order.created"
destinations = ["inventory"]

[[routes]]
name = "order-to-crm"
source = "sales"
event = "order.created"
destinations = ["crm"]
```

`event = "*"` は当該 Source の全 Event Type にマッチする。

同一 Event が複数ルールにマッチした場合、マッチしたすべての Destination へ配送する。同一 Destination が複数ルールで重複した場合は 1 回だけ配送する。

## フィルタ

```toml
[[routes]]
name = "critical-alerts"
source = "monitor"
event = "alert"
destinations = ["pager"]

[[routes.filters]]
path = "severity"
op = "eq"
value = "critical"
```

| 演算子 | 意味 |
| --- | --- |
| `eq` | 等しい |
| `neq` | 等しくない |
| `gt` / `gte` / `lt` / `lte` | 数値比較(左辺・右辺とも `Int` / `Float` のときのみ有効) |
| `contains` | 文字列包含、または配列に値が含まれる |
| `exists` | フィールドが存在する |
| `not_exists` | フィールドが存在しない |

複数フィルタは AND。OR が必要な場合は下記の grouped condition(`[routes.condition]`)を使う。object の dotted path(例: `repository.name`)はサポートする。配列添字は対象外。任意コード実行はしない。

Filter の `path`(legacy `[[routes.filters]]` と grouped condition の leaf 共通)は非空の dotted path 規則に従う。空文字列・先頭/末尾/連続する `.` を含む path は設定エラーになり、`metadata.` プレフィックスを使う場合も remainder は同じ規則を満たす必要がある(有効な `metadata.x-github-event` などの扱いは不変)。

`path` に `metadata.` プレフィックスを付けると、Event Data ではなく **Metadata(HTTP ヘッダ由来)** を条件にできる。

```toml
[[routes.filters]]
path = "metadata.x-github-event"
op = "eq"
value = "push"
```

プレフィックスがない場合は従来どおり Data の dotted path を解釈する。Metadata のキーは大小文字を区別しない(`X-GitHub-Event` と `x-github-event` は同じヘッダにマッチ)。Metadata の値は文字列として保持するが、フィルタの `value` が数値の場合は数値として解釈して比較する。この Metadata の数値化は従来どおりで、Data の文字列値やフィルタの文字列 `value` を数値へ変換するものではない。

数値比較(`gt` / `gte` / `lt` / `lte`)は Event 側の解決値とフィルタ `value` の両方が `Int` または `Float` の場合だけ比較し、それ以外(String など)は False になる。`eq` / `neq` も型をまたいだ数値化はせず、`Int` と `Float` の混合比較は 2^53 を超える整数でも精度を落とさない exact 比較(整数部と小数部の比較)を行う。例: `9007199254740993` と `9007199254740992.0` は等しくない。配列要素の `contains` も同じ exact な等価比較を継承する。JSON 由来の `Float` は有限値(NaN / Infinity を除く)を前提とする。

`eq` / `neq` / 比較演算子 / `contains` は、対象 path が存在しない場合 False になる。フィールドが存在しないことは `not_exists` で表現する。

## Grouped condition(AND / OR)

`[[routes.filters]]` の代わりに `[routes.condition]` を使うと、AND / OR をネストして任意の組み合わせを表現できる。`filters` と `condition` は排他で、両方書くと設定エラーになる。

ルートは常に group ノードで、`op` に `all`(AND)または `any`(OR)を持つ。`filters` には leaf(下記の従来どおりの filter 形)か group ノードを並べる。

```toml
[[routes]]
name = "critical-or-emergency"
source = "github"
event = "push"
destinations = ["pager"]

[routes.condition]
op = "any"
filters = [
  # (severity == "critical" AND region == "jp")
  { op = "all", filters = [
    { path = "severity", op = "eq", value = "critical" },
    { path = "region", op = "eq", value = "jp" },
  ] },
  # OR source == "emergency"
  { path = "source", op = "eq", value = "emergency" },
]
```

group ノードの `filters` には leaf または group を並べられる。ネストする group は
インライン table(`{ op = "all", filters = [...] }`)で書く。leaf の `op` / `value` は
`[[routes.filters]]` と同じ規則(`exists` / `not_exists` では `value` 省略可)。
`path` は非空 dotted path(空 segment 不可)で、`metadata.` プレフィックス時も remainder が同じ規則を満たす。

制約:

- group のネストは root を 1 段として最大 4 段。超えると設定エラー
- group の `filters` を空にすると設定エラー
- group の `op` は `all` / `any` のみ。他は設定エラー
- 評価は設定順(ドキュメント順)で行い、`all` は最初の偽、`any` は最初の真で短絡する

Metadata フィルタを group に混ぜることもできる。

```toml
[routes.condition]
op = "all"
filters = [
  { path = "repository.name", op = "eq", value = "backend" },
  { path = "metadata.x-github-event", op = "eq", value = "push" },
]
```

## Event Transformation (#35)

Route ごとに `[routes.transform]` を 1 つ書ける。任意コードは実行せず、宣言的な操作だけを提供する。フィルタは変換前の Event に対して評価され、変換は受理時(および replay 時)に Routing Core で適用される。

```toml
[[routes]]
name = "order-to-erp"
source = "shop"
event = "order.created"
destinations = ["erp"]

[routes.transform]
# field rename: source の値を target へ移動する(source は削除)
rename."orderNo" = "order_id"
rename."customer.id" = "customer_id"

# mapping / copy: source の値を target へコピーする(source は残る)
map."customer.email" = "contact.email"

# select: 指定した dotted path だけを残す(空配列なら空 object になる)
select = ["orderNo", "customer", "internal"]

# drop: 指定した dotted path を削除する
drop = ["internal.debug"]

# static value: 静的な値を追加・上書きする(string / int / float / bool / array / table)
set."channel" = "erp"
set."flags.priority" = 1

# event type mapping: 送信 Envelope の type を差し替える
type = "order.synced"
```

### 対象と適用順

変換対象は Event `data`(JSON Object)と Envelope `type` のみ。`id` / `source` / `time` / `metadata` は変更しない。適用順は固定:

1. `select` — 指定 path だけを残す(未指定ならそのまま)。存在しない path は無視し、値が `Null` の path は保持する
2. `drop` — 指定 path を削除する。存在しない path は無視する。空になった祖先 Object は連鎖的に削除する
3. `rename` — 変換前の data から全 source を読み、source を削除して target へ書く。欠損 source はスキップし、対応する target も書かない。値が `Null` なら `Null` として移動する
4. `map` — 変換前(rename 後)の data から全 source を読み、target へコピーする。欠損 source はスキップする
5. `set` — 静的な値を書く。既存の最終値は上書きし、途中の object が無ければ作成する。途中が object でない場合は失敗する
6. `type` — 設定時は Envelope の `type` をその値に差し替える。空・空白のみ・`*` は設定エラー

path は object の dotted path(空でない segment を `.` で連結)。配列添字は扱わない。`select` / `drop` / `rename` / `map` / `set` のいずれかを設定している場合、Event `data` は JSON Object である必要がある。`type` だけの変換は配列などの data にも適用できる。

### 衝突・設定検証

- `rename` / `map` の target が書き込み時点で既に存在する場合は上書きせず変換失敗(`TargetCollision`)。途中の値が object でない場合は `PathConflict`
- `set` は明示的な上書き操作。`rename` / `map` とは異なり既存の最終値を置き換える
- 同じ path への複数書き込み、prefix が重なる書き込み target(例 `a` と `a.b`)、同一 operation 内の source/target の prefix 衝突、`rename` / `map` の source と target の衝突、`select` / `drop` の重複 path、不正な path は設定エラー
- `[routes.transform]` 内の未知キー・型不正・未対応の `set` 値(TOML の日時など)も設定エラー。他の未知キーの warning とは異なり起動を止める
- `[routes.transform]` は route に 1 つだけ。同じルートで複数の transform は書けない

### 同一 Destination に複数 Route がマッチする場合

既存どおり destination は 1 件に重複排除される。transform がある場合も、マッチした全 route が同じ destination に対して**同一の outbound Envelope JSON** を生成するときだけ 1 件にまとめる。異なる結果になる transform(例: 同じフィールドを別名へ rename する 2 ルート)が同じ destination に届く場合は曖昧な配送を避けるため、受理時に `422` で拒否する。route に transform がある場合とない場合でも、結果の Envelope が異なれば衝突になる。

### 変換失敗の扱い

- 設定不正: 起動時 / `vectum validate` でエラーになり起動しない
- 実行時失敗(`DataNotObject` / `TargetCollision` / `PathConflict`)または destination 衝突: Event を永続化・Delivery 作成する前に `422` で拒否する。`event_rejected` ログと `events_rejected_total` で観測できる。dead letter や retry にはしない(受理されていないため)
- 変換結果は受理時に Delivery ごとの payload として保存され、retry / `dead retry` でも同じ body を再送する。元 Event は `events` に変換前のまま残る。詳細は [event-model.md](./event-model.md) / [delivery.md](./delivery.md) / [persistence.md](./persistence.md)

### 将来拡張

現在の transform は route 単位。将来 destination ごとに異なる transform を設定できるよう、`route.plan_deliveries` が destination ごとの変換結果を返す構造にしている。metadata の変換や event type の複数マッピングは v0.1 では対象外。
