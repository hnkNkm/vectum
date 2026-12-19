# セキュリティ

## HMAC

Source 受信と Destination 配送の両方で HMAC-SHA256 を使える。

```text
X-Hub-Signature-256: sha256=<hex>
```

Source 検証は `sha256=<hex>` のほか bare hex digest も受理する。Destination への署名は `sha256=<hex>` 形式で付与する。比較は定数時間。設定は `hmac_secret` または `hmac_secret_env`。秘密を TOML に直書きせず環境変数を使うことを推奨する。`hmac_secret_env` が指す変数が無いと `validate` / `run` は失敗する。

| 用途 | 既定ヘッダ |
| --- | --- |
| Source | `X-Hub-Signature-256` |
| Destination | `X-Vectum-Signature` |

`hmac_header` で変更できる。`hmac_header` と Source の `type_from_header` は RFC 7230 の HTTP header field-name (`tchar`: ALPHA / DIGIT / `!#$%&'*+-.^_`|~`) のみ許可し、空・空白・colon・制御文字・非 ASCII を含む値は設定エラー(エラー文言に秘密値は含めない)。受信時の Metadata からは HMAC ヘッダ、`Authorization`、`Cookie` を除外する。

## Bearer Token

Source 受信と Destination 配送の両方で `Authorization: Bearer <token>` を使える。

```text
Authorization: Bearer <token>
```

設定は `auth_bearer`（インライン）または `auth_bearer_env`（環境変数参照）。規則は HMAC secret と同じ: 併設は拒否、空・空白のみの値は拒否、`auth_bearer_env` が指す変数が無いと `validate` / `run` は失敗する。さらに値は RFC 6750 の `b64token`（`1*( ALPHA / DIGIT / "-" / "." / "_" / "~" / "+" / "/" ) *"="`）として検証し、前後・内部の空白、タブ、CR/LF、制御文字を含む場合はインライン・環境変数の双方で設定エラーにする。エラー文言に値は含めない。秘密を TOML に直書きせず環境変数を使うことを推奨する。

| 用途 | 挙動 |
| --- | --- |
| Source | `Authorization` の scheme を大小文字非依存で解釈し、scheme と token の区切りは RFC 7235 の `1*SP`（1 つ以上の半角スペース）を許容する（タブは拒否）。token は SHA-256 ダイジェスト同士を `crypto.secure_compare` で定数時間比較する。`secure_compare` は長さ不一致で即 false になるため、生トークンではなく固定長ダイジェストを比較して長さの漏洩を避ける。欠落・不一致は `401` で拒否 |
| Destination | 設定されていれば配送リクエストに常に `Authorization: Bearer <token>` を付与する。HMAC と Bearer の両方が有効な場合に `hmac_header` を `Authorization`（大小文字無視）にすると Authorization が重複するため設定エラー。片方のみ有効なら `hmac_header = "Authorization"` を許可 |

HMAC と Bearer は併用できる。両方設定した Source は**両方の検証に合格しないと受理しない（AND）**。Destination は両方設定していれば署名ヘッダと Authorization の両方を送る（HMAC と Bearer の両方が有効な場合に `hmac_header` が Authorization だと設定エラー。この検証は Source / Destination 双方に適用する）。

token は構造化ログ・Event Metadata・エラー文言・`last_error` に一切載せない。受信 Metadata は `Authorization` ヘッダを設定の有無にかかわらず常に除外する。非同期ログ(#110)も同じフィールドを出力し、`log_dropped` は件数のみ、`destination_session_*` はハッシュ key のみを含む。ログ設定・キューの変更で secret が追加されることはない。

## TLS

Destination への HTTPS は inets httpc 経由の FFI (`vectum_httpc_ffi`) で送る。
https URL (スキームの大小文字は無視するため `HTTPS://` も含む) には明示的に `{ssl, [{verify, verify_peer}, {cacerts, cacerts_or_empty()}, {depth, 3}, {customize_hostname_check, [...]}]}`(try/catch で `cacerts_get()` を保護し取得不能時は `[]`)を渡すため、
Destination のサーバ証明書は**システム CA ストアに対して検証され、ホスト名も検証される**。
自己署名や未知の CA の証明書は接続失敗 (ConnectFailed) になり、retry 対象になる。
(OTP 28 の httpc は ssl オプション無しでも検証が既定だが、バージョンに依存しないよう明示している。)
`public_key:cacerts_get()` は try/catch で保護し、OS CA ストアが欠落・取得不能な場合は空リスト `[]` にフォールバックする。この場合も `verify_peer` とホスト名検証は有効なままなので証明書検証は通常の `FailedToConnect`(retry 対象)になり、配送ワーカーを panic させない。検証を無効化するフォールバックは行わない。

配送 POST は httpc の透過リトライ (`autoretry`) を無効化している。OTP の httpc 既定
(autoretry = infinity) では 503 + `Retry-After` をタイムアウト内に 1 回透過再送し、
vectum のリトライ勘定・backoff から隠れるため。503 はそのまま返り、次の試行タイミングは
vectum のポリシー層が決める: 有効な `Retry-After` があればその指定時刻 (上限 24h)、
無ければ exponential backoff(#37)。`Retry-After` のヘッダ名照合は ASCII の大小文字非区別で行い、不正 UTF-8 や不正名の HTTP レスポンスヘッダは無視して走査を継続する(httpc プロセスを落とさない)。

Ingress の TLS 終端は reverse proxy に委譲する。プロセス自体は HTTP で待つ。

NATS `tls://` 接続は FFI (`vectum_nats_ffi`) で `ssl:connect` を使い、`verify_peer` +
システム CA (`public_key:cacerts_get()`) + ホスト名検証 (HTTPS と同様の match_fun) を
設定する(IP アドレス指定時は SNI/hostname check を省略。IPv6 literal host は `inet6` を指定して接続する)。自己署名 / 未知 CA は接続失敗
になる。MQTT `mqtts://` 接続も FFI (`vectum_mqtt_ffi`) で同じ `ssl:connect` の検証設定を
使う(IP アドレス指定時は SNI/hostname check を省略。IPv6 literal host は `inet6` を指定して接続する)。

NATS `tls://` / MQTT `mqtts://` の TLS 検証は自動テストでカバーしている。テストは
TLS 終端プロキシ (`test/tls_proxy_ffi.erl`) 経由で既存の fake NATS / MQTT broker を再利用し、
信頼できない自己署名証明書の拒否(source / destination 双方、対象 broker へ平文が届かないこと、
destination では retry 可能な `ConnectFailed`、source では `disconnected` / `reconnecting` ログ、
secret がログ・エラーに漏れないこと)、テスト用 CA を `public_key:cacerts_load/1` で一時注入した
信頼済み CA の正常系、trusted CA でもホスト名不一致を拒否することを検証する
(テスト CA はテスト専用で、注入後は元の CA ストアへ復元する。本番の検証設定は
`verify_peer` + `public_key:cacerts_get()` のままで、自己署名証明書は信頼しない)。

NATS / MQTT の TCP / TLS 接続は `{send_timeout, ...}` と `{send_timeout_close, true}` を設定し、
宛先 publish / 永続 session の publish・PING/PUBLISH 送信は呼び出し元の `timeout_ms` の残り予算で各送信を都度制限する(#103)。固定 5000ms ではなく per-request の残り deadline を使うため、遅い session の 1 publish が他 request を head-of-line block し続けない。送信タイムアウトは既存の型付きエラー(`Timeout` / `Retryable`)へ分類され、該当 publish は `Timeout`、残りの pending は `connect: timeout` の retryable として abortive close 後に backoff 再接続する。送信成功時は通常の 5000ms `send_timeout` へ戻す(Source 接続の既定送信タイムアウトは 5000ms)。エラー終了時は送信タイムアウト/エラー経路に限り、`linger {true, 0}` + 短い `send_timeout` で abortive close して未送信バッファ待ちによる close ハングを避ける(成功時の close は従来どおり graceful)。

NATS / MQTT Destination は production では接続 identity ごとの永続 session で配送する(#107)。
identity key は `protocol + broker URL + credentials`(+ MQTT の client_id 指定有無/値と keepalive)を
SHA-256 でハッシュ化した不透明値で、`persistent_term` の session map の key や
`destination_session_*` ログの `key` フィールドに使う。credentials の生値は key・ログ・診断へ
出力しない。session は同じ identity の複数 request を多重化し(最大 256 pending)、
`subject` / `topic` / QoS / retain / timeout は per-request として key に含めない。
`destination_session_started` / `destination_session_stopped` / `destination_session_exited` /
`destination_session_restarting` / `destination_session_start_failed` は `protocol` / `broker` /
`key` と理由・失敗回数・delay のみを記録する。publish 失敗ログ(`nats_publish_failed` /
`mqtt_publish_failed`)の名前・フィールド・文言は従来どおりで credentials を含まない。
TLS 検証(`verify_peer` + システム CA + ホスト名検証)は session の再接続でも同じ設定を使う。

## NATS 認証情報 (#34)

NATS Adapter の認証は `token` / `token_env`、または `username` + `password` /
`password_env` で設定する(どちらも未設定なら認証なし)。inline と env 参照の併設、空値、
`*_env` が指す変数欠落、token と user/password の併設は設定エラー。broker URL に `user:pass@` を埋め込む設定は
拒否する(エラー文言に値を含めない)。秘密値は構造化ログ・エラー・metrics に出力せず、
`CONNECT` の `auth_token` / `user` / `pass` にのみ載せる。Source 側で HTTP の HMAC /
Bearer は使えない(設定エラー)。NATS Destination にも HMAC / Bearer は付与しない。

NATS Source の受信 payload 上限は `[server].max_body_bytes` と server の `max_payload`
の小さい方。超過メッセージは payload を読み捨てて拒否し(`413`)、接続は維持する。
NATS 接続プロセスは server の `max_payload` と `max_body_bytes` を超える `MSG` を
バッファせず破棄する。プロトコルの control line は 1 MiB (`MAX_LINE_BYTES`、CRLF を除く)を上限とし、
CRLF がバッファ済みでも分割でも超過行は `protocol: control line too long` として拒否する
(Source / one-shot publish / Destination session の全パーサ)。ちょうど MAX の行は `\r` と `\n` が
別到着し `\r` が MAX+1 byte 目で一時待機していても受理する。NATS Destination の永続
session では handshake の認証失敗が `failed_permanent` 状態になり、設定/key の変更または
session 再作成まで新規 request を permanent として拒否するが、接続確立後の subject-scoped
publish permission `-ERR` は最古の未確認 publish だけを permanent 失敗にし、session/socket は
active のまま他 subject の publish を継続できる。active 接続中の接続レベル認証エラーなど
その他の active `-ERR` は session を poison せず retryable として切断・backoff 再接続し、
資格情報が依然拒否なら次の handshake で `failed_permanent` になる。server close 後は通常の
backoff 再接続。server `max_payload` 超過は従来どおり permanent。server `-ERR` の不正 UTF-8 は不正バイトを `?` に置換して分類しパーサを落とさない。sanitizer は valid run を segment としてコピーし連続不正バイトをまとめて `?` を生成する線形時間・入力サイズ比例メモリで、1 MiB の `-ERR` line でも安全に処理する。session の receive timeout は OTP 最大 4,294,967,295ms に clamp する。

## MQTT 認証情報 (#33)

MQTT Adapter の認証は `username` + `password` / `password_env` のみをサポートする。
認証を設定する場合は username と password の両方が必須で(どちらも未設定なら認証なし)、
inline と env 参照の併設、空値・空白のみ、`*_env` が指す変数の欠落は設定エラー。username / password はそれぞれ 65535 UTF-8 bytes 以下で、超過は秘密値を文言に含めない設定/FFI エラーになる。broker URL に `user:pass@` を埋め込む設定は拒否する(エラー
文言に値を含めない)。秘密値は構造化ログ・エラー・metrics・`last_error` に出力せず、
MQTT `CONNECT` の username/password にのみ載せる。Source 側で HTTP の HMAC / Bearer は
使えない(設定エラー)。MQTT Destination にも HMAC / Bearer は付与しない。

MQTT Source の受信 payload 上限は `[server].max_body_bytes`。接続プロセスは上限を超える
PUBLISH フレームの payload をバッファせず読み捨てて拒否し(`413`)、接続は維持する。
MQTT の topic / client_id も UTF-8 で 65535 bytes 以下に制限し、超過は設定検証・FFI で拒否する。MQTT Source handshake の pre-SUBACK 有効 PUBLISH 保持は per-frame 64 KiB に加え aggregate 64 KiB(PUBLISH body 合計)・最大 1024 frame に制限し、aggregate 超過は `protocol: pre-SUBACK buffer too large` で切断・再接続、受理 frame は 1 回の iolist 結合で順序 replay する。
QoS 1 の PUBACK は永続化成功または恒久的な拒否の確定後にのみ返し、shutdown / storage
障害 / panic 時は返さない。batch 永続化では正規化拒否は即時 ACK、commit 成功項目は
commit 後に ACK、制約隔離された一部失敗は成功項目のみ ACK、外側障害・panic・shutdown は
ACK しない(#109)。受信した QoS 2 / 予約 QoS 3 の PUBLISH はプロトコルエラーとして
切断する。上限を超える remaining length の非 PUBLISH フレームも `protocol: frame too large`
として拒否・再接続する。MQTT Source は clean session のため、Stop / ManagerDown /
hot reload / shutdown / storage 利用不可 / persist 失敗で ACK しなかった QoS 1 PUBLISH や
pending batch は失われ得、broker 再配信は保証されない(at-most-once 的な既知の制限。
MQTT プロトコルとしての persistent session (clean session=false) は対象外)。受理後の配送保証は
at-least-once。MQTT Destination の永続 session では CONNACK 4/5(認証・権限)を
受けると failed_permanent 状態になり、設定/key の変更または session 再作成まで新規 request
を permanent として拒否する。client_id 未指定時は session ごとに 1 回 `vectum-dst-*` を生成し、
再接続でも同じ ID を使う。

## Payload 上限

既定は 1 MiB。HTTP/2 request 解析は leading-colon pseudo-header(`:method` / `:scheme` / `:path` / `:authority`)と bare 名の両方を受理する。重複した `Content-Length` / `Transfer-Encoding` は vendored Mist 6.0.3 が解析段階で拒否する(HTTP/1 は 400 + `connection: close` + `content-length: 0`、HTTP/2 は `RST_STREAM PROTOCOL_ERROR`)。HTTP/2 handler はローカルで `RST_STREAM` を送った直近最大 256 stream ID への後続 `DATA` / `WINDOW_UPDATE` / `HEADERS` を接続維持のため無視する(`HEADERS` は HPACK dynamic-table context を維持するため decode するが stream を作らず handler を呼ばない。無視した `DATA` も接続 receive window 更新と必要な connection `WINDOW_UPDATE` を処理する)。`RST_STREAM` 未送信の未知 stream への `DATA` / `WINDOW_UPDATE` は protocol error で接続を閉じ、256 件から追い出された ID は未知 stream 扱いになる(状態量を有界にするトレードオフ)。重複でない `Transfer-Encoding` ヘッダがあるリクエストは ingress が body 読み取り前に拒否し、値に `chunked` を含む場合は `413 payload size exceeded`、含まない場合は `400 invalid transfer-encoding` にする。
それ以外の `POST` は `Content-Length` が必須(ヘッダ名は大小文字非区別)。trim 後の値が 10 進数字のみで 0 より大きく `[server].max_body_bytes` 以下であることを検証し、欠落は `411 length required`、空・非数値・負数・0・カンマ区切り複数値・宣言長超過の事前バッファは `400 invalid content-length`、上限超過は `413 payload size exceeded` にする。vendored Mist 6.0.3 の HTTP/1 `parse_headers` は重複した `Content-Length` / `Transfer-Encoding` を大文字小文字非区別・等値/衝突を問わず Dict 畳み込み前に拒否し、即時 `400 Bad Request` + `connection: close` + `content-length: 0` を返して body 読み取り・handler 実行を行わない。HTTP/2 handler は HPACK decode 後に重複を検出して `RST_STREAM PROTOCOL_ERROR` を返し、HPACK dynamic-table context を更新して stream を作らず handler を呼ばない(send 失敗は既存 connection error 経路)。これにより重複 framing header も拒否される。重複でない `Transfer-Encoding` は ingress が body 読み取り前に `chunked` なら `413 payload size exceeded`、それ以外は `400 invalid transfer-encoding` で拒否する。
ボディは Mist の Connection body と内部バッファを使う bounded exact reader で宣言長ちょうどだけを読む(Stream body は selector でチャンク受信ごとに 15 秒の読み取りタイムアウト付き)。Mist 6 の `read_body` は `Content-Length` 無しを 0 とみなし chunked を無制限に読むうえ、宣言長が実バッファより短いと負の remaining で 500 になるため、その経路を通らず上限チェックの迂回・メモリ枯渇・500 を防ぐ。切り詰め・読み取りエラー・不正 UTF-8 は `400 invalid json`。フレーミング段階のエラー応答(411 / 400 invalid content-length / 400 invalid transfer-encoding / 413 / 400 invalid json)は `connection: close` を付けて接続を閉じ、未読 body や遅延・pipelined な次リクエストを処理しない。`[server].max_body_bytes` で上限を変更できる。HTTP/2 Stream body reader(`ingress.read_stream_body`)は selector seam の単体テストで検証し、HTTP/2 は必須の空 client `SETTINGS` を preface 後に送る prior-knowledge raw wire テストでも、重複 framing header 拒否・reset 済み stream の後続 frame 無視と同一接続上の有効 POST `DATA` 受理・未知 stream `DATA` の接続エラーを確認する。HTTP/1 の重複 framing header 拒否も raw wire テストで確認する。

## 認証モデル

Source 認証は Source ごとの設定による。`hmac_secret` / `hmac_secret_env` が無ければ HMAC は検証せず、`auth_bearer` / `auth_bearer_env` が無ければ Bearer は検証しない。両方設定した場合は両方の合格が必要（AND）。NATS Source / Destination は NATS の `CONNECT` 認証(token / user+password)を、MQTT Source / Destination は MQTT の `CONNECT` 認証(username / password)を使い、HTTP の HMAC / Bearer とは排他。mTLS、IP allowlist は将来候補。
