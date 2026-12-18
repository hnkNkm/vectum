import gleam/erlang/process
import gleam/int
import gleam/list
import gleam/string
import vectum/nats_ffi
import vectum/publish_error

@external(erlang, "nats_ffi", "start")
fn server_start() -> Int

@external(erlang, "nats_ffi", "start_silent")
fn server_start_silent() -> Int

@external(erlang, "nats_ffi", "start_auth_error")
fn server_start_auth_error() -> Int

@external(erlang, "nats_ffi", "start_max_payload")
fn server_start_max_payload(limit: Int) -> Int

@external(erlang, "nats_ffi", "start_no_pong")
fn server_start_no_pong() -> Int

@external(erlang, "nats_ffi", "start_publish_error")
fn server_start_publish_error() -> Int

@external(erlang, "nats_ffi", "stop")
fn server_stop(port: Int) -> Nil

@external(erlang, "nats_ffi", "published")
fn server_published(port: Int) -> List(#(String, String))

@external(erlang, "nats_ffi", "connects")
fn server_connects(port: Int) -> List(String)

@external(erlang, "nats_ffi", "subscribes")
fn server_subscribes(port: Int) -> List(String)

@external(erlang, "nats_ffi", "connections")
fn server_connections(port: Int) -> Int

fn broker(port: Int) -> String {
  "nats://127.0.0.1:" <> int.to_string(port)
}

pub fn publish_sends_connect_pub_ping_and_captures_payload_test() {
  let port = server_start()
  let result =
    nats_ffi.publish(
      broker(port),
      "tok-secret",
      "alice",
      "pass-secret",
      "out.events",
      "{\"ok\":true}",
      3000,
    )
  assert result == Ok(Nil)
  assert server_published(port) == [#("out.events", "{\"ok\":true}")]
  let connects = server_connects(port)
  let assert [json] = connects
  assert string.contains(json, "\"verbose\":false")
  assert string.contains(json, "\"pedantic\":false")
  assert string.contains(json, "\"protocol\":1")
  assert string.contains(json, "\"auth_token\":\"tok-secret\"")
  assert string.contains(json, "\"user\":\"alice\"")
  assert string.contains(json, "\"pass\":\"pass-secret\"")
  server_stop(port)
}

pub fn publish_without_credentials_omits_auth_fields_test() {
  let port = server_start()
  let assert Ok(Nil) =
    nats_ffi.publish(broker(port), "", "", "", "out.events", "{\"n\":1}", 3000)
  let assert [json] = server_connects(port)
  assert !string.contains(json, "\"auth_token\"")
  assert !string.contains(json, "\"user\"")
  assert !string.contains(json, "\"pass\"")
  server_stop(port)
}

pub fn publish_to_unavailable_broker_returns_connect_error_test() {
  let port = server_start()
  server_stop(port)
  let assert Error(publish_error.Retryable(reason)) =
    nats_ffi.publish(broker(port), "", "", "", "out.events", "{}", 1000)
  assert string.starts_with(reason, "connect: ")
  assert !string.contains(reason, "secret")
}

pub fn publish_times_out_when_server_never_sends_info_test() {
  let port = server_start_silent()
  let result =
    nats_ffi.publish(broker(port), "", "", "", "out.events", "{}", 120)
  server_stop(port)
  assert result == Error(publish_error.Timeout)
}

pub fn publish_auth_error_is_classified_permanent_test() {
  let port = server_start_auth_error()
  let result =
    nats_ffi.publish(
      broker(port),
      "bad-token",
      "",
      "",
      "out.events",
      "{}",
      2000,
    )
  server_stop(port)
  let assert Error(publish_error.Permanent(reason)) = result
  assert string.contains(reason, "Authorization Violation")
  assert !string.contains(reason, "permanent:")
  assert !string.contains(reason, "bad-token")
}

pub fn publish_server_max_payload_no_pong_and_protocol_error_test() {
  // Server INFO max_payload is enforced before the payload is sent.
  let limit_port = server_start_max_payload(8)
  let too_big =
    nats_ffi.publish(
      broker(limit_port),
      "tok-secret",
      "",
      "",
      "out.events",
      "123456789",
      1000,
    )
  assert too_big
    == Error(publish_error.Permanent("payload exceeds server max_payload"))
  assert server_published(limit_port) == []
  let at_limit =
    nats_ffi.publish(
      broker(limit_port),
      "tok-secret",
      "",
      "",
      "out.events",
      "12345678",
      1000,
    )
  assert at_limit == Ok(Nil)
  assert server_published(limit_port) == [#("out.events", "12345678")]
  server_stop(limit_port)

  // Server accepts INFO/PUB but never answers PING with PONG.
  let no_pong_port = server_start_no_pong()
  let no_pong =
    nats_ffi.publish(broker(no_pong_port), "", "", "", "out.events", "{}", 150)
  assert wait_until(
    fn() { server_published(no_pong_port) == [#("out.events", "{}")] },
    1000,
  )
  server_stop(no_pong_port)
  assert no_pong == Error(publish_error.Timeout)

  // Non-auth server -ERR is a retryable protocol error, not permanent.
  let error_port = server_start_publish_error()
  let error_result =
    nats_ffi.publish(
      broker(error_port),
      "tok-secret",
      "",
      "",
      "out.events",
      "{}",
      1000,
    )
  assert wait_until(
    fn() { server_published(error_port) == [#("out.events", "{}")] },
    1000,
  )
  server_stop(error_port)
  let assert Error(publish_error.Retryable(reason)) = error_result
  assert string.starts_with(reason, "protocol: ")
  assert string.contains(reason, "Unknown Protocol Operation")
  assert !string.contains(reason, "permanent:")
  assert !string.contains(reason, "tok-secret")
}

@external(erlang, "vectum_nats_ffi", "publish")
fn raw_publish(
  broker: Int,
  token: Int,
  username: Int,
  password: Int,
  subject: Int,
  payload: Int,
  timeout_ms: Int,
) -> Result(Nil, publish_error.PublishError)

@external(erlang, "vectum_nats_ffi", "source_start")
fn raw_source_start(
  broker: Int,
  token: Int,
  username: Int,
  password: Int,
  subject: Int,
  queue_group: Int,
  max_bytes: Int,
  owner: Int,
) -> Result(process.Pid, String)

pub fn ffi_invalid_arguments_return_errors_test() {
  assert raw_publish(1, 2, 3, 4, 5, 6, 7)
    == Error(publish_error.Retryable("invalid arguments"))
  assert raw_source_start(1, 2, 3, 4, 5, 6, 7, 8) == Error("invalid arguments")
}

pub fn source_process_connects_subscribes_and_replies_pong_test() {
  let port = server_start()
  let result =
    nats_ffi.source_start(
      broker(port),
      "",
      "",
      "",
      "events.>",
      "workers",
      1024,
      process.self(),
    )
  let assert Ok(pid) = result
  assert wait_until(
    fn() {
      server_connections(port) >= 1
      && list.any(server_subscribes(port), fn(line) {
        string.contains(line, "events.>") && string.contains(line, "workers")
      })
    },
    3000,
  )
  // server からの PING に client が PONG を返す。
  let _ = server_send_ping(port)
  assert wait_until(fn() { server_pongs(port) >= 1 }, 3000)
  nats_ffi.source_close(pid)
  assert wait_until(fn() { server_active_connections(port) == 0 }, 3000)
  server_stop(port)
}

pub fn ffi_rejects_broker_urls_config_rejects_test() {
  let invalid_urls = [
    "nats://secret-user:secret-pass@127.0.0.1:4222",
    "nats://127.0.0.1:4222/path",
    "nats://127.0.0.1:4222?x=1",
    "nats://127.0.0.1:4222#frag",
    "nats://",
    "nats://127.0.0.1:4222 bad",
  ]
  list.each(invalid_urls, fn(bad) {
    let result = nats_ffi.publish(bad, "", "", "", "out.events", "{}", 100)
    assert result == Error(publish_error.Retryable("invalid broker url"))
    assert nats_ffi.source_start(
        bad,
        "",
        "",
        "",
        "events",
        "",
        1024,
        process.self(),
      )
      == Error("invalid broker url")
  })

  assert nats_ffi.publish(
      "nats://127.0.0.1:0",
      "",
      "",
      "",
      "out.events",
      "{}",
      100,
    )
    == Error(publish_error.Retryable("invalid broker port"))
  assert nats_ffi.publish(
      "nats://127.0.0.1:70000",
      "",
      "",
      "",
      "out.events",
      "{}",
      100,
    )
    == Error(publish_error.Retryable("invalid broker port"))
  assert nats_ffi.publish(
      "http://127.0.0.1:4222",
      "",
      "",
      "",
      "out.events",
      "{}",
      100,
    )
    == Error(publish_error.Retryable("unsupported broker scheme"))

  // A single trailing slash is accepted (config allows path "" or "/").
  let port = server_start()
  let assert Ok(Nil) =
    nats_ffi.publish(broker(port) <> "/", "", "", "", "out.events", "{}", 3000)
  assert server_published(port) == [#("out.events", "{}")]
  server_stop(port)
}

@external(erlang, "nats_ffi", "send_ping")
fn server_send_ping(port: Int) -> Nil

@external(erlang, "nats_ffi", "active_connections")
fn server_active_connections(port: Int) -> Int

@external(erlang, "nats_ffi", "pongs")
fn server_pongs(port: Int) -> Int

fn wait_until(cond: fn() -> Bool, timeout_ms: Int) -> Bool {
  case cond() {
    True -> True
    False ->
      case timeout_ms <= 0 {
        True -> False
        False -> {
          process.sleep(25)
          wait_until(cond, timeout_ms - 25)
        }
      }
  }
}
