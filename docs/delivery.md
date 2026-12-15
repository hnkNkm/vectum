# Destination と配送

## Destination

```toml
[[destinations]]
name = "ci"
type = "http"
url = "https://ci.internal/events"
timeout_ms = 5000
```

v0.1 の `type` は `http` のみ。配送は `POST`。

付与するヘッダ:

- `Content-Type: application/json`
- `User-Agent: vectum/0.1.0`
- `X-Event-Id`
- `Idempotency-Key`（Event ID と同じ値）
- Destination に HMAC がある場合は `hmac_header`（既定 `X-Vectum-Signature`）
- Destination に Bearer Token がある場合は `authorization: Bearer <token>`（RFC 6750、#38）

`timeout_ms` を省略すると `[delivery].timeout_ms`（既定 10000）を使う。

## Event Transformation と配送 (#35)

`[routes.transform]` がある Event は、受理時に変換済みの outbound Envelope JSON を生成し、Delivery ごとに `deliveries.payload` へ保存する。Dispatcher はその snapshot をそのまま POST body として使う。

- `deliveries.payload` が NULL の Delivery(transform なし / 既存 DB の旧行)は、保存済み Event から Envelope を組み立てる
- 同じ Delivery の retry / `dead retry` は保存済み payload を再送する。受理後に設定を変更・再起動しても、pending の Delivery の body は変わらない(snapshot 固定)
- `X-Event-Id` / `Idempotency-Key` は元 Event の ID のまま。Destination HMAC は変換後の body に対して計算する
- Envelope の `type` は transform の `type` で差し替えられ得る。`id` / `source` / `time` / `metadata` は変わらない
- 元 Event は `events` に変換前のまま保存され、replay や監査に使える
- 変換失敗・同一 destination への異なる変換結果の衝突は配送失敗ではない。Event 受理前に `422` で拒否され、Event / Delivery は作られないため retry や dead letter にはならない。詳細は [routing.md](./routing.md#event-transformation-35)

## Delivery 意味論

- 保証は **at-least-once**。exactly-once は提供しない
- Destination は `X-Event-Id` で冪等に処理することを推奨する
- タイムアウトしたリクエストは成功扱いにしない
- 2xx のみ成功。3xx はリダイレクトせず失敗
- 接続失敗、DNS 失敗、TLS 失敗は retry 対象

## Retry

```toml
[delivery]
max_attempts = 8
initial_backoff_ms = 1000
max_backoff_ms = 60000
timeout_ms = 10000
jitter = true
concurrency = 8
```

| 条件 | 扱い |
| --- | --- |
| HTTP 2xx | success |
| HTTP 408 / 429 / 5xx | retry |
| timeout / connection error | retry |
| その他 4xx / 3xx | fail（dead letter へ） |

Backoff は exponential + equal jitter。上限は `max_backoff_ms`(既定 60s)。

### Retry-After(#37)

retry 対象 (408 / 429 / 5xx) の応答に有効な `Retry-After` ヘッダがある場合、次回試行は **backoff / jitter を使わずサーバ指定の時刻** (`next_attempt_at = 現在時刻 + Retry-After`、jitter なし) に予約する。サーバが指定した時刻より早く retry することはない。優先順位は `Retry-After` > exponential backoff で、`max_attempts` の数え方と dead letter への遷移は変わらない。

- `Retry-After: <delta-seconds>` と HTTP-date の両形式に対応。HTTP-date は RFC 9110 の形式 (例: `Sun, 06 Nov 1994 08:49:37 GMT`) を inets でパースし、現在時刻からの待ち ms に換算する。過去の日時は 0 ms(即時)として扱う
- obsolete な RFC 850 形式 (2 桁年、例: `Sunday, 06-Nov-94 08:49:37 GMT`) と asctime 形式も受け付ける。RFC 850 の 2 桁年が現在より 50 年を超えて未来に見える場合は、RFC 9110 5.6.7 に従い同じ下 2 桁の直近過去年として解釈する
- 上限は `retry_after_max_ms` = 86_400_000 ms (24 時間)。これを超える有効値は 24h にクランプされ、クランプの事実は `last_error` の説明文に残る
- ヘッダなし・空/空白のみ・不正・形式不明 (malformed) は従来どおり exponential backoff + equal jitter にフォールバックする (FFI はクラッシュせず `None` を返す)
- httpc の透過リトライ (autoretry) は無効のまま (F1)。Retry-After の再送判断はすべて vectum のポリシー層に一元化されている

並列数は `concurrency`(既定 8)。実行中ワーカー数がこの上限を超えないよう、dispatcher は空き枠分だけ SQLite から due Delivery を claim する(Destination 単位の Supervisor ではなく共有 worker pool)。

## Dead Letter

最大 retry 後も成功しない Delivery は `dead_letter` に移す。CLI で一覧、再試行、削除できる。自動再配送はしない。`vectum dead retry` は `attempts` を 0 に戻し、backoff サイクルを最初からやり直す。

## 状態

```text
pending → delivering → success
                   ├→ retry_scheduled → pending
                   └→ dead_letter
```

起動時は `delivering` を `pending` に戻す。加えて実行中も dispatcher が定期的に滞留 `delivering` を掃す(reaper)。`updated_at` が「実効タイムアウトの最大値 ×2(最低 10 秒)」より古い delivering は `pending` に戻り、自動的に再配送される。ワーカーのクラッシュ等で失われた配送の検出手段。再開された数は `deliveries_reaped_total` メトリクスと `delivery_reaped` ログで観測できる。
