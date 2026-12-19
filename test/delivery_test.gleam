import gleam/dict
import gleam/dynamic.{type Dynamic}
import gleam/erlang/process
import gleam/int
import gleam/list
import gleam/option.{type Option, None, Some}
import gleam/string
import vectum/config.{
  type Destination, HttpDestination, MqttDestination, MqttNoAuth,
  NatsDestination, NatsNoAuth,
}
import vectum/delivery
import vectum/event
import vectum/hmac
import vectum/retry.{type Policy, Policy}

fn ev() -> event.Event {
  event.Event(
    id: "evt",
    source: "github",
    event_type: "push",
    timestamp: "t",
    data: event.Object(dict.new()),
    metadata: dict.new(),
  )
}

fn policy() -> Policy {
  Policy(8, 1000, 60_000, 10_000, False)
}

pub fn outgoing_includes_idempotency_headers_test() {
  let dest =
    HttpDestination(
      name: "audit",
      url: "http://127.0.0.1:9/events",
      timeout_ms: Some(1234),
      hmac_secret: Some("out"),
      hmac_header: "X-Vectum-Signature",
      bearer_token: None,
    )
  let outgoing = delivery.build_outgoing(dest, ev(), 9999)
  let assert delivery.HttpOutgoing(url:, headers:, timeout_ms:, ..) = outgoing
  assert url == "http://127.0.0.1:9/events"
  assert timeout_ms == 1234
  assert list.key_find(headers, "x-event-id") == Ok("evt")
  assert list.key_find(headers, "idempotency-key") == Ok("evt")
  assert list.key_find(headers, "content-type") == Ok("application/json")
  assert list.key_find(headers, "user-agent") == Ok("vectum/0.1.0")
  let assert Ok(_) = list.key_find(headers, "x-vectum-signature")
}

// ---- Bearer Token 認証 (#38) ----

/// ヘッダ名は小文字 (`authorization`)、値は RFC 6750 どおり `Bearer <token>`。
pub fn outgoing_attaches_bearer_header_test() {
  let dest =
    HttpDestination(
      name: "audit",
      url: "http://127.0.0.1:9/events",
      timeout_ms: None,
      hmac_secret: None,
      hmac_header: "X-Vectum-Signature",
      bearer_token: Some("tok-out"),
    )
  let outgoing = delivery.build_outgoing(dest, ev(), 9999)
  let assert delivery.HttpOutgoing(headers:, ..) = outgoing
  assert list.key_find(headers, "authorization") == Ok("Bearer tok-out")
  assert list.key_find(headers, "Authorization") == Error(Nil)
  // token は authorization の値以外のヘッダに漏れない
  let leaked =
    headers
    |> list.filter(fn(pair) {
      pair.0 != "authorization" && string.contains(pair.1, "tok-out")
    })
  assert leaked == []
}

/// HMAC と Bearer を両方設定した Destination は両方のヘッダを付与する。
pub fn outgoing_attaches_hmac_and_bearer_together_test() {
  let dest =
    HttpDestination(
      name: "audit",
      url: "http://127.0.0.1:9/events",
      timeout_ms: None,
      hmac_secret: Some("out"),
      hmac_header: "X-Vectum-Signature",
      bearer_token: Some("tok-out"),
    )
  let outgoing = delivery.build_outgoing(dest, ev(), 9999)
  let assert delivery.HttpOutgoing(headers:, ..) = outgoing
  assert list.key_find(headers, "authorization") == Ok("Bearer tok-out")
  let assert Ok(signature) = list.key_find(headers, "x-vectum-signature")
  assert string.starts_with(signature, "sha256=")
}

/// 送信ヘッダ名は全て小文字 (httpc 経由の配送と Metadata 正規化に合わせる)。
pub fn outgoing_header_names_are_lowercase_test() {
  let dest =
    HttpDestination(
      name: "audit",
      url: "http://127.0.0.1:9/events",
      timeout_ms: None,
      hmac_secret: Some("out"),
      hmac_header: "X-Vectum-Signature",
      bearer_token: Some("tok-out"),
    )
  let outgoing = delivery.build_outgoing(dest, ev(), 9999)
  let assert delivery.HttpOutgoing(headers:, ..) = outgoing
  let names = list.map(headers, fn(pair) { pair.0 })
  assert list.all(names, fn(name) { name == string.lowercase(name) })
}

pub fn decide_success_retry_and_dead_test() {
  let p = policy()
  let assert delivery.Succeeded(1) =
    delivery.decide(p, 0, delivery.Status(204, None), 0, 0.0)
  let assert delivery.RetryScheduled(1, 1000, "http 500") =
    delivery.decide(p, 0, delivery.Status(500, None), 0, 0.0)
  let assert delivery.DeadLettered(1, "http 400") =
    delivery.decide(p, 0, delivery.Status(400, None), 0, 0.0)
  let assert delivery.DeadLettered(8, "timeout") =
    delivery.decide(p, 7, delivery.TimedOut, 0, 0.0)
}

/// #37: 429 + `Retry-After: 2` (delta-seconds) が届いたら、exponential
/// backoff でなくサーバ指定どおり now + 2000ms に次回試行を予約する。
/// jitter は適用しない。試行回数が進んでもサーバ指定が優先する。
pub fn decide_retry_after_delta_seconds_test() {
  let p = policy()
  let assert delivery.RetryScheduled(1, 2000, "http 429") =
    delivery.decide(p, 0, delivery.Status(429, Some(2000)), 0, 0.0)
  let assert delivery.RetryScheduled(3, 8000, "http 429") =
    delivery.decide(p, 2, delivery.Status(429, Some(2000)), 6000, 0.5)
}

/// #37: ヘッダなし・不正・形式不明 (FFI が None に正規化) は従来の
/// exponential backoff のまま。
pub fn decide_retry_after_absent_falls_back_to_backoff_test() {
  let p = policy()
  let assert delivery.RetryScheduled(1, 1000, "http 429") =
    delivery.decide(p, 0, delivery.Status(429, None), 0, 0.0)
  let assert delivery.RetryScheduled(2, 2000, "http 503") =
    delivery.decide(p, 1, delivery.Status(503, None), 0, 0.0)
}

/// #37: HTTP-date が過去 (FFI が Some(0) に正規化) なら即時 (now + 0)。
pub fn decide_retry_after_past_date_is_immediate_test() {
  let assert delivery.RetryScheduled(1, 0, "http 429") =
    delivery.decide(policy(), 0, delivery.Status(429, Some(0)), 0, 0.0)
}

/// #37: 過大な Retry-After は retry_after_max_ms (24h) にクランプされる。
/// クランプの事実は last_error になる error 文字列に残る。
pub fn decide_retry_after_clamped_to_24h_test() {
  let assert delivery.RetryScheduled(1, next, error) =
    delivery.decide(
      policy(),
      0,
      delivery.Status(429, Some(999_999_999_999_000)),
      0,
      0.0,
    )
  assert next == retry.retry_after_max_ms
  assert error == "http 429 retry-after 999999999999000ms clamped to 86400000ms"
}

/// #37: 上限ちょうどの値はクランプされない (説明文も通常のまま)。
pub fn decide_retry_after_exactly_at_cap_is_not_clamped_test() {
  let assert delivery.RetryScheduled(1, next, "http 429") =
    delivery.decide(
      policy(),
      0,
      delivery.Status(429, Some(retry.retry_after_max_ms)),
      0,
      0.0,
    )
  assert next == retry.retry_after_max_ms
}

pub fn decide_internal_error_uses_backoff_then_dead_test() {
  let p = policy()
  let assert delivery.RetryScheduled(1, 1000, "unknown destination ci") =
    delivery.decide(
      p,
      0,
      delivery.ConnectFailed("unknown destination ci"),
      0,
      0.0,
    )
  let assert delivery.RetryScheduled(3, 4000, "db locked") =
    delivery.decide(p, 2, delivery.ConnectFailed("db locked"), 0, 0.0)
  let assert delivery.DeadLettered(8, "unknown destination ci") =
    delivery.decide(
      p,
      7,
      delivery.ConnectFailed("unknown destination ci"),
      0,
      0.0,
    )
}

/// build_outgoing_snapshot は変換済み payload を本文とし、ヘッダ・HMAC・
/// Bearer・タイムアウト解決を従来 builder とバイト単位で一致させる。
pub fn build_outgoing_snapshot_matches_legacy_builders_test() {
  let http_dest =
    HttpDestination(
      name: "erp",
      url: "http://127.0.0.1:9/erp",
      timeout_ms: Some(1234),
      hmac_secret: Some("erp-secret"),
      hmac_header: "X-Erp-Signature",
      bearer_token: Some("erp-token"),
    )
  let nats_dest =
    NatsDestination(
      name: "nats",
      broker: "nats://127.0.0.1:4222",
      subject: "out.events",
      timeout_ms: Some(2222),
      auth: NatsNoAuth,
    )
  let mqtt_dest =
    MqttDestination(
      name: "mqtt",
      broker: "mqtt://127.0.0.1:1883",
      topic: "out/events",
      qos: 1,
      retain: True,
      client_id: Some("client-1"),
      keepalive: 30,
      timeout_ms: None,
      auth: MqttNoAuth,
    )
  let destinations: List(Destination) = [http_dest, nats_dest, mqtt_dest]
  let body = "{\"transformed\":true,\"n\":1}"
  let envelope = event.envelope_string(ev())
  list.each(destinations, fn(dest) {
    assert delivery.build_outgoing_snapshot(dest, "evt", body, 9999)
      == delivery.build_outgoing_payload(dest, ev(), Some(body), 9999)
    assert delivery.build_outgoing_snapshot(dest, "evt", body, 9999)
      == delivery.build_outgoing_body(dest, ev(), body, 9999)
    assert delivery.build_outgoing_snapshot(dest, "evt", envelope, 4321)
      == delivery.build_outgoing(dest, ev(), 4321)
  })
}

pub fn build_outgoing_snapshot_headers_hmac_bearer_and_timeout_test() {
  let dest =
    HttpDestination(
      name: "erp",
      url: "http://127.0.0.1:9/erp",
      timeout_ms: None,
      hmac_secret: Some("erp-secret"),
      hmac_header: "X-Erp-Signature",
      bearer_token: Some("erp-token"),
    )
  let body = "{\"snapshot\":true}"
  let outgoing = delivery.build_outgoing_snapshot(dest, "evt-snap", body, 4321)
  let assert delivery.HttpOutgoing(url:, headers:, body: out_body, timeout_ms:) =
    outgoing
  assert url == "http://127.0.0.1:9/erp"
  assert out_body == body
  assert timeout_ms == 4321
  assert list.key_find(headers, "x-event-id") == Ok("evt-snap")
  assert list.key_find(headers, "idempotency-key") == Ok("evt-snap")
  assert list.key_find(headers, "content-type") == Ok("application/json")
  assert list.key_find(headers, "user-agent") == Ok("vectum/0.1.0")
  assert list.key_find(headers, "authorization") == Ok("Bearer erp-token")
  let assert Ok(signature) = list.key_find(headers, "x-erp-signature")
  assert hmac.verify_string("erp-secret", body, signature)
}

pub fn default_timeout_used_when_destination_omits_it_test() {
  let dest =
    HttpDestination(
      name: "audit",
      url: "http://127.0.0.1:9/events",
      timeout_ms: None,
      hmac_secret: None,
      hmac_header: "X-Vectum-Signature",
      bearer_token: None,
    )
  let assert delivery.HttpOutgoing(timeout_ms:, ..) =
    delivery.build_outgoing(dest, ev(), 4321)
  assert timeout_ms == 4321
}

/// #54-2: 接続失敗の詳細(DNS/TLS/posix 原因)を捨てずに残す。
pub fn connect_failed_preserves_detail_test() {
  let outgoing =
    delivery.HttpOutgoing(
      url: "http://127.0.0.1:9/events",
      headers: [],
      body: "{}",
      timeout_ms: 2000,
    )
  let result = delivery.send_http(outgoing)
  case result {
    delivery.ConnectFailed(reason) -> {
      assert reason != "connection error"
      assert string.contains(reason, "FailedToConnect")
      let assert delivery.RetryScheduled(_, _, error) =
        delivery.decide(policy(), 0, result, 0, 0.0)
      assert string.contains(error, "FailedToConnect")
    }
    _ -> panic as "expected ConnectFailed for closed port"
  }
}

@external(erlang, "retry_after_ffi", "start")
fn retry_after_server_start() -> Int

@external(erlang, "retry_after_ffi", "start")
fn retry_after_server_start_scenario(scenario: String) -> Int

@external(erlang, "retry_after_ffi", "request_count")
fn retry_after_server_count(port: Int) -> Int

@external(erlang, "retry_after_ffi", "stop")
fn retry_after_server_stop(port: Int) -> Nil

/// F1: httpc の透過リトライ (autoretry) を無効化している。
/// 503 + `Retry-After: 1` に 1 回だけ POST が届き、503 がそのまま
/// Status(503, Some(1000)) として返る。以降の再送タイミングは vectum の
/// ポリシー層 (decide) が決める (#37): このポリシーでは 1 回目の backoff
/// も 1000ms のため、予約時刻は同じ値になる。
pub fn no_hidden_autoretry_on_503_retry_after_test() {
  let port = retry_after_server_start()
  let outgoing =
    delivery.HttpOutgoing(
      url: "http://127.0.0.1:" <> int.to_string(port) <> "/events",
      headers: [#("content-type", "application/json")],
      body: "{}",
      timeout_ms: 5000,
    )
  let result = delivery.send_http(outgoing)
  // Retry-After: 1 の再送窓 (1 秒) を空けてから数える。透過リトライが
  // 生きていたらここで 2 回目の POST が届いている。
  process.sleep(1500)
  let count = retry_after_server_count(port)
  retry_after_server_stop(port)
  let assert delivery.Status(503, Some(1000)) = result
  let assert 1 = count
  let assert delivery.RetryScheduled(1, 1000, "http 503") =
    delivery.decide(policy(), 0, result, 0, 0.0)
}

/// シナリオ応答を返すローカルサーバに 1 回だけ POST し、結果を返す。
/// サーバは必ず閉じる。POST が 2 回以上届いたら (httpc の透過リトライ
/// など) assert で失敗する。
fn scenario_result(scenario: String) -> delivery.SendResult {
  let port = retry_after_server_start_scenario(scenario)
  let outgoing =
    delivery.HttpOutgoing(
      url: "http://127.0.0.1:" <> int.to_string(port) <> "/events",
      headers: [#("content-type", "application/json")],
      body: "{}",
      timeout_ms: 5000,
    )
  let result = delivery.send_http(outgoing)
  let count = retry_after_server_count(port)
  retry_after_server_stop(port)
  let assert 1 = count
  result
}

/// #37: 実 HTTP 配送で 429 + `Retry-After: 2` を受けると FFI が
/// Some(2000) を返し、decide が now + 2000ms に次回試行を予約する。
pub fn send_http_honors_retry_after_delta_test() {
  let result = scenario_result("ra2")
  let assert delivery.Status(429, Some(2000)) = result
  let assert delivery.RetryScheduled(1, 2000, "http 429") =
    delivery.decide(policy(), 0, result, 0, 0.0)
}

/// #37: malformed な Retry-After (delta-seconds でも HTTP-date でもない)
/// は None に正規化され、従来の exponential backoff にフォールバックする。
pub fn send_http_malformed_retry_after_falls_back_test() {
  let result = scenario_result("malformed")
  let assert delivery.Status(429, None) = result
  let assert delivery.RetryScheduled(1, 1000, "http 429") =
    delivery.decide(policy(), 0, result, 0, 0.0)
}

/// #78: 空の Retry-After ヘッダでも FFI がクラッシュせず None になり、
/// exponential backoff にフォールバックする。
pub fn send_http_empty_retry_after_falls_back_test() {
  let result = scenario_result("empty")
  let assert delivery.Status(429, None) = result
  let assert delivery.RetryScheduled(1, 1000, "http 429") =
    delivery.decide(policy(), 0, result, 0, 0.0)
}

/// #78: 空白・タブのみの Retry-After ヘッダでも None になり backoff へ。
pub fn send_http_whitespace_retry_after_falls_back_test() {
  let result = scenario_result("whitespace")
  let assert delivery.Status(429, None) = result
  let assert delivery.RetryScheduled(1, 1000, "http 429") =
    delivery.decide(policy(), 0, result, 0, 0.0)
}

/// #78: ヘッダ名が mixed-case (`rEtRy-AfTeR`) でも大文字小文字を無視して読む。
pub fn send_http_retry_after_mixed_case_header_test() {
  let result = scenario_result("mixed_case")
  let assert delivery.Status(503, Some(3000)) = result
  let assert delivery.RetryScheduled(1, 3000, "http 503") =
    delivery.decide(policy(), 0, result, 0, 0.0)
}

/// 不正な UTF-8 バイトを含むヘッダ名があっても Retry-After 走査が
/// クラッシュせず、該当ヘッダなしとして backoff にフォールバックする。
pub fn send_http_invalid_header_name_without_retry_after_test() {
  let result = scenario_result("invalid_header_name")
  let assert delivery.Status(429, None) = result
  let assert delivery.RetryScheduled(1, 1000, "http 429") =
    delivery.decide(policy(), 0, result, 0, 0.0)
}

/// 不正なヘッダ名の後にある有効な Retry-After は正しく読む。
pub fn send_http_retry_after_after_invalid_header_name_test() {
  let result = scenario_result("invalid_header_before_ra")
  let assert delivery.Status(429, Some(2000)) = result
  let assert delivery.RetryScheduled(1, 2000, "http 429") =
    delivery.decide(policy(), 0, result, 0, 0.0)
}

/// #37: HTTP-date 形式の Retry-After が過去の日時 (固定の過去 GMT) なら
/// delay 0ms に正規化され、即時 (now + 0) に次回試行が予約される。
/// 固定文字列なので TZ=America/Los_Angeles でも成功する (#78)。
pub fn send_http_retry_after_past_http_date_is_immediate_test() {
  let result = scenario_result("past_date")
  let assert delivery.Status(429, Some(0)) = result
  let assert delivery.RetryScheduled(1, 0, "http 429") =
    delivery.decide(policy(), 0, result, 0, 0.0)
}

/// #78: 未来の HTTP-date は正の delay (2 分前後) になり、backoff ではなく
/// サーバ指定時刻に次回試行が予約される。日時は UTC から組み立てるため
/// ホストの TZ に依存しない。
pub fn send_http_retry_after_future_http_date_test() {
  let result = scenario_result("future_date")
  let assert delivery.Status(429, Some(delay_ms)) = result
  assert delay_ms > 60_000
  assert delay_ms <= 120_000
  let assert delivery.RetryScheduled(1, next, "http 429") =
    delivery.decide(policy(), 0, result, 0, 0.0)
  assert next == delay_ms
}

/// #78: obsolete RFC 850 形式の 2 桁年 (94) は RFC 9110 に従い 2094 では
/// なく 1994 として解釈され、過去日時 (即時 0ms) になる。
pub fn send_http_retry_after_obsolete_rfc850_past_date_test() {
  let result = scenario_result("rfc850_past")
  let assert delivery.Status(429, Some(0)) = result
  let assert delivery.RetryScheduled(1, 0, "http 429") =
    delivery.decide(policy(), 0, result, 0, 0.0)
}

/// #78: obsolete asctime 形式 (4 桁年) も RFC 9110 の HTTP-date として
/// パースでき、過去日時は即時 (0ms) になる。
pub fn send_http_retry_after_obsolete_asctime_past_date_test() {
  let result = scenario_result("asctime_past")
  let assert delivery.Status(429, Some(0)) = result
  let assert delivery.RetryScheduled(1, 0, "http 429") =
    delivery.decide(policy(), 0, result, 0, 0.0)
}

/// #37: 過大な Retry-After (delta-seconds) は 24h 上限にクランプされ、
/// last_error の説明文にその事実が残る。
pub fn send_http_retry_after_huge_value_is_clamped_test() {
  let result = scenario_result("huge")
  let assert delivery.Status(429, Some(999_999_999_999_000)) = result
  let assert delivery.RetryScheduled(1, next, error) =
    delivery.decide(policy(), 0, result, 0, 0.0)
  assert next == retry.retry_after_max_ms
  assert error == "http 429 retry-after 999999999999000ms clamped to 86400000ms"
}

/// #37: 2xx は従来どおり success (Retry-After は読まれない)。
pub fn send_http_ok_is_success_test() {
  let result = scenario_result("ok200")
  let assert delivery.Status(200, None) = result
  let assert delivery.Succeeded(1) =
    delivery.decide(policy(), 0, result, 0, 0.0)
}

/// #37: retry 対象外の 4xx は従来どおり dead letter。
pub fn send_http_bad_request_is_dead_letter_test() {
  let result = scenario_result("bad400")
  let assert delivery.Status(400, None) = result
  let assert delivery.DeadLettered(1, "http 400") =
    delivery.decide(policy(), 0, result, 0, 0.0)
}

@external(erlang, "tls_ffi", "start")
fn tls_server_start() -> Int

@external(erlang, "tls_ffi", "request_count")
fn tls_server_count(port: Int) -> Int

@external(erlang, "tls_ffi", "stop")
fn tls_server_stop(port: Int) -> Nil

@external(erlang, "tls_ffi", "control_get")
fn tls_control_get(port: Int) -> Int

/// F1: https 配送は自己署名証明書のサーバを拒否する (verify_peer +
/// システム CA ストア)。TLS ハンドシェイクが届かないためサーバ側の
/// HTTP リクエスト数は 0 のまま。
pub fn https_rejects_self_signed_cert_test() {
  let port = tls_server_start()
  let outgoing =
    delivery.HttpOutgoing(
      url: "https://127.0.0.1:" <> int.to_string(port) <> "/events",
      headers: [#("content-type", "application/json")],
      body: "{}",
      timeout_ms: 3000,
    )
  let result = delivery.send_http(outgoing)
  let count = tls_server_count(port)
  tls_server_stop(port)
  case result {
    delivery.ConnectFailed(reason) -> {
      assert string.contains(reason, "FailedToConnect")
      let assert delivery.RetryScheduled(1, 1000, _) =
        delivery.decide(policy(), 0, result, 0, 0.0)
    }
    _ -> panic as "expected ConnectFailed for self-signed https server"
  }
  let assert 0 = count
}

/// F1 control: 検証を無効化した (verify_none) リクエストは同じ自己署名
/// サーバに届く。テストサーバ自体は健全で、拒否が証明書検証によるもの
/// だと確認する。
pub fn https_self_signed_server_reachable_without_verification_test() {
  let port = tls_server_start()
  let assert 200 = tls_control_get(port)
  let assert 1 = tls_server_count(port)
  tls_server_stop(port)
}

@external(erlang, "vectum_httpc_ffi", "tls_options")
fn httpc_tls_options(url: String) -> List(Dynamic)

@external(erlang, "tls_proxy_ffi", "with_missing_cacerts")
fn with_missing_cacerts(fun: fn() -> Nil) -> Nil

@external(erlang, "vectum_httpc_ffi", "post")
fn httpc_post(
  url: String,
  headers: List(#(String, String)),
  content_type: String,
  body: String,
  timeout_ms: Int,
) -> Result(#(Int, Option(Int)), String)

/// F1 follow-up: URL スキームの大小文字に関わらず https なら明示 TLS オプションを
/// 適用する。スキームが小文字の "https" でないと http 扱いでオプションが
/// 空になっていた回帰を検出する。
pub fn tls_options_applied_for_uppercase_https_scheme_test() {
  let assert [_] = httpc_tls_options("https://example.com/events")
  let assert [_] = httpc_tls_options("HTTPS://example.com/events")
  assert httpc_tls_options("http://example.com/events") == []
}

/// A missing/invalid OS CA store must not raise out of tls_options/post:
/// tls_options falls back to an empty CA list (verify_peer + hostname check
/// remain), and post returns a normal httpc connect error.
pub fn https_missing_cacerts_returns_normal_httpc_error_test() {
  let port = tls_server_start()
  let url = "https://127.0.0.1:" <> int.to_string(port) <> "/events"
  let observed = process.new_subject()
  with_missing_cacerts(fn() {
    let assert [_] = httpc_tls_options(url)
    let result =
      httpc_post(
        url,
        [#("content-type", "application/json")],
        "application/json",
        "{}",
        1000,
      )
    process.send(observed, result)
    Nil
  })
  let count = tls_server_count(port)
  tls_server_stop(port)
  let assert Ok(result) = process.receive(observed, 1000)
  case result {
    Error(reason) -> {
      assert string.length(reason) > 0
    }
    Ok(_) -> panic as "expected httpc error when CA store is missing"
  }
  assert count == 0
}
