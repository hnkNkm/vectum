# 設定

設定は TOML。起動時に検証し、不正なら起動しない。ホットリロードはしない。変更後はプロセスを再起動する。

## ファイルの探し方

1. `--config <path>`
2. 環境変数 `VECTUM_CONFIG`
3. カレントディレクトリの `router.toml`

## 全体例

秘密を含まない最小例は `examples/minimal.toml`。HMAC 付きの例は `examples/router.toml`。

```toml
[server]
host = "0.0.0.0"
port = 8080
max_body_bytes = 1048576

[storage]
path = "./router.db"

[[sources]]
name = "github"
path = "/events/github"
type_from_header = "X-GitHub-Event"
hmac_secret_env = "GITHUB_WEBHOOK_SECRET"
hmac_header = "X-Hub-Signature-256"

[[destinations]]
name = "ci-webhook"
type = "http"
url = "https://ci.internal/hooks/github"
timeout_ms = 5000

[[routes]]
name = "github-to-ci"
source = "github"
event = "push"
destinations = ["ci-webhook"]

[delivery]
max_attempts = 8
initial_backoff_ms = 1000
max_backoff_ms = 60000
timeout_ms = 10000
jitter = true
concurrency = 8

[retention]
succeeded_days = 7
dead_letter_days = 90
events_days = 30
```

`[retention]` は完了済みデータの保持日数(整数・日)を設定する(#30)。
未設定または 0 の区分は無期限保持(従来どおり)。

- `succeeded_days`: `succeeded` の Delivery を `updated_at` から何日残すか
- `dead_letter_days`: `dead_letter` の Delivery を `updated_at` から何日残すか
- `events_days`: 参照する Delivery が残っていない Event(孤児)を
  `received_at` から何日残すか

0 より大きい値が 1 つでもあると、dispatcher が起動後の最初の tick で 1 回、
以降 1 時間に最大 1 回の頻度で有界バッチに分けて自動削除をおこなう。
手動実行は `vectum prune [--dry-run]`。削除の意味論は
[persistence.md](./persistence.md)、運用は [operations.md](./operations.md)。

`[[routes]]` のフィルタ条件には、従来の AND 専用 `[[routes.filters]]` のほか、
AND / OR をネストできる `[routes.condition]` を 1 つ書ける。両方は併設できない。

```toml
[[routes]]
name = "critical-or-emergency"
source = "github"
event = "push"
destinations = ["pager"]

[routes.condition]
op = "any"
filters = [
  { op = "all", filters = [
    { path = "severity", op = "eq", value = "critical" },
    { path = "region", op = "eq", value = "jp" },
  ] },
  { path = "source", op = "eq", value = "emergency" },
]
```

group ノードは `op`(`all` / `any`)と `filters`(leaf または group の配列)を持つ。
構文・制約(ネスト最大 4 段、空 group 禁止など)の詳細は [routing.md](./routing.md)。

ログは常に構造化 JSON を標準出力へ出す。`[log]` セクションは未実装(指定すると未知キー warning になる)。

## Event Transformation (`[routes.transform]`)

Route に宣言的な変換を 1 つ設定できる(#35)。完全な例は `examples/transform.toml`、
`examples/router.toml` にも例がある。

```toml
[[routes]]
name = "order-to-erp"
source = "shop"
event = "order.created"
destinations = ["erp"]

[routes.transform]
rename."orderNo" = "order_id"
map."customer.email" = "contact.email"
select = ["orderNo", "customer", "internal"]
drop = ["internal.debug"]
set."channel" = "erp"
set."flags.priority" = 1
type = "order.synced"
```

- `rename` / `map`: table。キーが source dotted path、値が target dotted path(文字列)。`rename` は移動、`map` はコピー
- `select` / `drop`: 文字列配列。dotted path を残す / 削除する
- `set`: table。キーが target dotted path、値は TOML の string / int / float / bool / array / inline table(JSON 互換値のみ。日時などは不可)
- `type`: 送信 Envelope `type` の差し替え(文字列・非空白・`*` 不可)
- 操作順、欠損/null/衝突/非 object の挙動、destination 衝突の扱いは [routing.md](./routing.md#event-transformation-35) と [event-model.md](./event-model.md) を参照
- 変換は Event `data` と Envelope `type` のみ対象。`metadata` や Envelope の `id` / `source` / `time` は変更しない

## 認証（HMAC / Bearer Token）

Source / Destination には認証用の秘密を設定できる。検証規則はすべて同じ:

- `hmac_secret` / `hmac_secret_env` — HMAC 署名鍵（Source は受信検証、Destination は署名付与）
- `auth_bearer` / `auth_bearer_env` — Bearer Token。Source は受信時に `Authorization: Bearer <token>` を検証し、Destination は配送時に同ヘッダを付与する

インライン（`hmac_secret` / `auth_bearer`）と環境変数参照（`*_env`）は**併設できない**。値が空・空白のみの場合も設定エラー。`*_env` が指す環境変数が存在しない場合も起動時エラーになる。どちらも未設定なら検証・付与しない。

`auth_bearer` / `auth_bearer_env` の値は RFC 6750 の `b64token` として検証する。前後・内部の空白、タブ、CR/LF、制御文字を含む場合はインライン・環境変数とも設定エラーになり、エラー文言に値は含めない。Destination で `hmac_header = "Authorization"`（大小文字無視）と Bearer を併用すると `Authorization` が重複するため設定エラーになる。

HMAC と Bearer は同時に設定できる。Source は両方の検証に合格しないと受理しない（AND）。Destination は両方のヘッダを送る（ただし `hmac_header` は `Authorization` 以外）。

```toml
[[sources]]
name = "internal-api"
type_from_json = "type"
auth_bearer_env = "VECTUM_SOURCE_TOKEN"

[[destinations]]
name = "notify-api"
type = "http"
url = "https://example.invalid/events"
auth_bearer_env = "NOTIFY_API_TOKEN"
```

## 起動時検証

- Source / Destination / Route 名の重複、Source の受信パス重複・予約パス衝突
- `sources.path` が `/` で始まり `/` 単独でなく、`?` `#` 空白を含まないこと
- Route が未知の Source または Destination を参照していないこと
- 未知のフィルタ演算子がないこと
- Route が `filters` と `condition` を併設していないこと
- condition の group `op` が `all` / `any` であること、group が空でないこと、
  ネストが 4 段以内であること、leaf の `value` が `exists` / `not_exists`
  以外では必須であること
- `[routes.transform]` が table であること、未知キーがないこと、各 operation の型が正しいこと
- transform の dotted path が空 segment を含まないこと、`select` / `drop` に重複がないこと、
  source/target の prefix 衝突や書き込み target 同士の重複・prefix 衝突がないこと、
  `type` が空・空白のみ・`*` でないこと、`set` の値が JSON 互換の TOML 値であること
- Destination URL が http(s) であること
- timeout / retry が正の値であること
- `[retention]` の値が 0 以上の整数であること(負数はエラー)
- `hmac_secret_env` が指す環境変数が存在する（validate / run 時）
- `hmac_header` が空・空白でないこと（Source / Destination とも）
- `auth_bearer` / `auth_bearer_env` の併設、空・空白のみの値、`auth_bearer_env` が指す環境変数の欠落は設定エラー（`hmac_secret` と同じ規則）。値が RFC 6750 `b64token` に反する（空白・タブ・CR/LF・制御文字など）場合も設定エラー
- Destination で `hmac_header = "Authorization"`（大小文字無視）と Bearer Token を併用すると設定エラー（Authorization 重複防止）
- Destination `type` が `http` であること

`vectum events replay` はルーティング評価に必要な `[storage] path`・source / destination 名・`[[routes]]` だけを読み、HMAC / Bearer secret と env 参照は検証しない(prune / dead 系と同じ)。

検証に失敗すると起動しない。一方、未知のトップレベルセクション/キー
(例: `[log]`, `[servr]`) や既知セクション内の未知キーは、`warning:` として
stderr へ出力するだけで失敗させない (validate / run の続行)。
ただし `[routes.transform]` 内の未知キーは例外で、変換の誤設定を黙って無視しないよう
設定エラーとして扱う。
