import gleam/http/request
import gleam/int
import gleam/list
import gleam/option.{type Option, None, Some}
import gleam/result
import gleam/string
import vectum/config.{
  type Destination, type MqttAuth, type NatsAuth, HttpDestination,
  MqttDestination, NatsDestination,
}
import vectum/event.{type Event}
import vectum/hmac
import vectum/log
import vectum/mqtt_ffi
import vectum/nats_ffi
import vectum/publish_error
import vectum/retry.{type Policy}

/// gleam_httpc は per-request HTTP options に {autoretry, 0} を渡せないため、
/// 配送 POST は直接 httpc を呼ぶ Erlang FFI を使う。OTP の httpc 既定は
/// autoretry = infinity で、503 + Retry-After をタイムアウト内に透過再送する
/// (F1)。vectum のリトライ勘定・backoff から隠れる再送を防ぐため無効化し、
/// 503 を Status(503) として表面化させる。透過リトライの代わりに、
/// Retry-After は vectum のポリシー層で尊重する (#37): FFI が応答ヘッダを
/// 解釈し、有効なら Status に delay (ms) のヒントを載せて返す。
/// https は FFI 側でサーバ証明書をシステム CA ストアに対して検証する。
@external(erlang, "vectum_httpc_ffi", "post")
fn post(
  url: String,
  headers: List(#(String, String)),
  content_type: String,
  body: String,
  timeout_ms: Int,
) -> Result(#(Int, Option(Int)), String)

pub type Outgoing {
  HttpOutgoing(
    url: String,
    headers: List(#(String, String)),
    body: String,
    timeout_ms: Int,
  )
  NatsOutgoing(
    broker: String,
    subject: String,
    auth: NatsAuth,
    body: String,
    timeout_ms: Int,
  )
  MqttOutgoing(
    broker: String,
    topic: String,
    qos: Int,
    retain: Bool,
    client_id: Option(String),
    keepalive: Int,
    auth: MqttAuth,
    body: String,
    timeout_ms: Int,
  )
}

pub type SendResult {
  /// HTTP 応答。`retry_after_ms` は FFI が retry 対象 (408/429/5xx) の
  /// 応答ヘッダ Retry-After から解釈した delay (ms)。有効なときのみ
  /// `Some` で、`None` はヘッダなし・不正・形式不明・非 retry 対象を表す。
  Status(status: Int, retry_after_ms: Option(Int))
  TimedOut
  ConnectFailed(String)
  /// NATS publish は PONG、MQTT publish は QoS1 の PUBACK / QoS0 の PINGRESP で確認された。
  Published
  /// 認証・権限など再試行で回復しないエラー(即 dead-letter)。
  PermanentFailure(String)
}

pub type Update {
  Succeeded(attempts: Int)
  RetryScheduled(attempts: Int, next_attempt_at: Int, error: String)
  DeadLettered(attempts: Int, error: String)
}

pub fn build_outgoing(
  destination: Destination,
  event: Event,
  default_timeout_ms: Int,
) -> Outgoing {
  let body = event.envelope_string(event)
  build_outgoing_body_for_id(destination, event.id, body, default_timeout_ms)
}

/// 変換済み payload(#35)を本文として Outgoing を組み立てる。
/// `payload` が None なら Event の Envelope をそのまま使う。
pub fn build_outgoing_payload(
  destination: Destination,
  event: Event,
  payload: Option(String),
  default_timeout_ms: Int,
) -> Outgoing {
  let body = case payload {
    Some(body) -> body
    None -> event.envelope_string(event)
  }
  build_outgoing_body_for_id(destination, event.id, body, default_timeout_ms)
}

/// 変換済み payload や保存済み Event Envelope など、送信本文が確定して
/// いる場合に Outgoing を組み立てる。Event 全体は要求せず、ヘッダと
/// HMAC は渡された `event_id` と `body` から作る。
pub fn build_outgoing_snapshot(
  destination: Destination,
  event_id: String,
  body: String,
  default_timeout_ms: Int,
) -> Outgoing {
  build_outgoing_body_for_id(destination, event_id, body, default_timeout_ms)
}

/// 変換済み payload(#35)を本文として Outgoing を組み立てる。
/// HMAC 署名は渡された `body` に対して計算する。
pub fn build_outgoing_body(
  destination: Destination,
  event: Event,
  body: String,
  default_timeout_ms: Int,
) -> Outgoing {
  build_outgoing_body_for_id(destination, event.id, body, default_timeout_ms)
}

fn build_outgoing_body_for_id(
  destination: Destination,
  event_id: String,
  body: String,
  default_timeout_ms: Int,
) -> Outgoing {
  case destination {
    HttpDestination(
      url:,
      timeout_ms:,
      hmac_secret:,
      hmac_header:,
      bearer_token:,
      ..,
    ) -> {
      let timeout = option.unwrap(timeout_ms, default_timeout_ms)
      let headers = [
        #("content-type", "application/json"),
        #("user-agent", "vectum/0.1.0"),
        #("x-event-id", event_id),
        #("idempotency-key", event_id),
      ]
      let headers = case hmac_secret {
        None -> headers
        Some(secret) -> [
          #(string.lowercase(hmac_header), hmac.sign_string(secret, body)),
          ..headers
        ]
      }
      // ヘッダ名は他と同様に小文字で送る。値は `Bearer <token>` (RFC 6750)。
      let headers = case bearer_token {
        None -> headers
        Some(token) -> [#("authorization", "Bearer " <> token), ..headers]
      }
      HttpOutgoing(url:, headers:, body:, timeout_ms: timeout)
    }
    NatsDestination(broker:, subject:, timeout_ms:, auth:, ..) ->
      NatsOutgoing(
        broker:,
        subject:,
        auth:,
        body:,
        timeout_ms: option.unwrap(timeout_ms, default_timeout_ms),
      )
    MqttDestination(
      broker:,
      topic:,
      qos:,
      retain:,
      client_id:,
      keepalive:,
      timeout_ms:,
      auth:,
      ..,
    ) ->
      MqttOutgoing(
        broker:,
        topic:,
        qos:,
        retain:,
        client_id:,
        keepalive:,
        auth:,
        body:,
        timeout_ms: option.unwrap(timeout_ms, default_timeout_ms),
      )
  }
}

pub fn decide(
  policy: Policy,
  previous_attempts: Int,
  result: SendResult,
  now_ms: Int,
  jitter_unit: Float,
) -> Update {
  let attempts = previous_attempts + 1
  let outcome = retry.classify(to_attempt(result))
  let error = describe(result)
  case outcome {
    retry.Success -> Succeeded(attempts)
    retry.Fail -> DeadLettered(attempts, error)
    retry.Retry ->
      case retry.is_exhausted(policy, attempts) {
        True -> DeadLettered(attempts, error)
        False ->
          RetryScheduled(
            attempts,
            now_ms
              + retry.next_delay_ms(
              policy,
              attempts,
              jitter_unit,
              retry_after_ms(result),
            ),
            error,
          )
      }
  }
}

/// 応答に載っている Retry-After delay (ms)。タイムアウト・接続失敗や
/// ヒントの無いステータスは None。decide の Retry 分岐でのみ参照される。
fn retry_after_ms(result: SendResult) -> Option(Int) {
  case result {
    Status(_, retry_after_ms) -> retry_after_ms
    TimedOut | ConnectFailed(_) | Published | PermanentFailure(_) -> None
  }
}

/// Destination 種別に応じて HTTP POST または NATS publish を実行する。
pub fn send(outgoing: Outgoing) -> SendResult {
  case outgoing {
    HttpOutgoing(..) -> send_http(outgoing)
    NatsOutgoing(..) -> send_nats(outgoing)
    MqttOutgoing(..) -> send_mqtt(outgoing)
  }
}

pub fn send_http(outgoing: Outgoing) -> SendResult {
  case outgoing {
    HttpOutgoing(url:, headers:, body:, timeout_ms:) ->
      case request.to(url) {
        Error(_) -> ConnectFailed("invalid destination url")
        Ok(_) -> {
          let content_type =
            headers
            |> list.key_find("content-type")
            |> result.unwrap("application/json")
          case post(url, headers, content_type, body, timeout_ms) {
            Ok(#(status, retry_after_ms)) -> Status(status, retry_after_ms)
            Error("timeout") -> TimedOut
            Error(reason) -> ConnectFailed(reason)
          }
        }
      }
    NatsOutgoing(..) -> ConnectFailed("not an http outgoing")
    MqttOutgoing(..) -> ConnectFailed("not an http outgoing")
  }
}

/// 1 回の publish ごとに接続し、CONNECT → PUB → PING/PONG 確認で閉じる。
/// connect/timeout/protocol エラーは retry 対象、認証・権限エラーは即 dead letter。
pub fn send_nats(outgoing: Outgoing) -> SendResult {
  case outgoing {
    NatsOutgoing(broker:, subject:, auth:, body:, timeout_ms:) -> {
      let #(token, username, password) = nats_ffi.auth_parts(auth)
      nats_ffi.publish(
        broker,
        token,
        username,
        password,
        subject,
        body,
        timeout_ms,
      )
      |> nats_send_result(broker, subject)
    }
    HttpOutgoing(..) -> ConnectFailed("not a nats outgoing")
    MqttOutgoing(..) -> ConnectFailed("not a nats outgoing")
  }
}

/// 1 回の publish ごとに接続し、CONNECT → PUBLISH の後に QoS 1 は PUBACK、
/// QoS 0 は PING/PONG 確認で閉じる。connect/timeout/protocol エラーは retry
/// 対象、認証・権限エラーは permanent として即 dead-letter にする。
pub fn send_mqtt(outgoing: Outgoing) -> SendResult {
  case outgoing {
    MqttOutgoing(
      broker:,
      topic:,
      qos:,
      retain:,
      client_id:,
      keepalive:,
      auth:,
      body:,
      timeout_ms:,
    ) -> {
      let #(username, password) = mqtt_ffi.auth_parts(auth)
      let client = case client_id {
        None -> ""
        Some(id) -> id
      }
      mqtt_ffi.publish(
        broker,
        username,
        password,
        client,
        topic,
        body,
        qos,
        retain,
        keepalive,
        timeout_ms,
      )
      |> mqtt_send_result(broker, topic)
    }
    HttpOutgoing(..) -> ConnectFailed("not an mqtt outgoing")
    NatsOutgoing(..) -> ConnectFailed("not an mqtt outgoing")
  }
}

/// NATS publish FFI 結果を既存の SendResult / ログ契約へ変換する。
/// 1 回接続の one-shot と永続 session の両方で同じ契約を共有する。
pub fn nats_send_result(
  result: Result(Nil, publish_error.PublishError),
  broker: String,
  subject: String,
) -> SendResult {
  case result {
    Ok(_) -> Published
    Error(publish_error.Timeout) -> {
      log.error([
        #("msg", "nats_publish_failed"),
        #("broker", broker),
        #("subject", subject),
        #("error", "timeout"),
      ])
      TimedOut
    }
    Error(publish_error.Permanent(reason)) -> {
      let message = "permanent: " <> reason
      log.error([
        #("msg", "nats_publish_failed"),
        #("broker", broker),
        #("subject", subject),
        #("error", message),
      ])
      PermanentFailure("nats publish failed: " <> message)
    }
    Error(publish_error.Retryable(reason)) -> {
      log.error([
        #("msg", "nats_publish_failed"),
        #("broker", broker),
        #("subject", subject),
        #("error", reason),
      ])
      ConnectFailed("nats publish failed: " <> reason)
    }
  }
}

/// MQTT publish FFI 結果を既存の SendResult / ログ契約へ変換する。
pub fn mqtt_send_result(
  result: Result(Nil, publish_error.PublishError),
  broker: String,
  topic: String,
) -> SendResult {
  case result {
    Ok(_) -> Published
    Error(publish_error.Timeout) -> {
      log.error([
        #("msg", "mqtt_publish_failed"),
        #("broker", broker),
        #("topic", topic),
        #("error", "timeout"),
      ])
      TimedOut
    }
    Error(publish_error.Permanent(reason)) -> {
      let message = "permanent: " <> reason
      log.error([
        #("msg", "mqtt_publish_failed"),
        #("broker", broker),
        #("topic", topic),
        #("error", message),
      ])
      PermanentFailure("mqtt publish failed: " <> message)
    }
    Error(publish_error.Retryable(reason)) -> {
      log.error([
        #("msg", "mqtt_publish_failed"),
        #("broker", broker),
        #("topic", topic),
        #("error", reason),
      ])
      ConnectFailed("mqtt publish failed: " <> reason)
    }
  }
}

fn to_attempt(result: SendResult) -> retry.AttemptResult {
  case result {
    Status(status, _) -> retry.HttpStatus(status)
    TimedOut -> retry.Timeout
    ConnectFailed(_) -> retry.ConnectionError
    Published -> retry.Delivered
    PermanentFailure(_) -> retry.Permanent
  }
}

fn describe(result: SendResult) -> String {
  case result {
    // クランプが起きたことは last_error の説明文で分かるようにする (#37)。
    Status(status, Some(retry_after_ms))
      if retry_after_ms > retry.retry_after_max_ms
    ->
      "http "
      <> int.to_string(status)
      <> " retry-after "
      <> int.to_string(retry_after_ms)
      <> "ms clamped to "
      <> int.to_string(retry.retry_after_max_ms)
      <> "ms"
    Status(status, _) -> "http " <> int.to_string(status)
    TimedOut -> "timeout"
    ConnectFailed(reason) -> reason
    Published -> "published"
    PermanentFailure(reason) -> reason
  }
}
