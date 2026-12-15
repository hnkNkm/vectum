import gleam/erlang/process
import gleam/int
import gleam/list
import gleam/string
import vectum/nats_ffi

@external(erlang, "nats_ffi", "start")
fn server_start() -> Int

@external(erlang, "nats_ffi", "start_silent")
fn server_start_silent() -> Int

@external(erlang, "nats_ffi", "start_auth_error")
fn server_start_auth_error() -> Int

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
  case nats_ffi.publish(broker(port), "", "", "", "out.events", "{}", 1000) {
    Error(reason) -> {
      assert string.starts_with(reason, "connect: ")
      assert !string.contains(reason, "secret")
    }
    Ok(_) -> panic as "expected connect failure"
  }
}

pub fn publish_times_out_when_server_never_sends_info_test() {
  let port = server_start_silent()
  let result =
    nats_ffi.publish(broker(port), "", "", "", "out.events", "{}", 120)
  server_stop(port)
  assert result == Error("timeout")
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
  case result {
    Error(reason) -> {
      assert string.starts_with(reason, "permanent: ")
      assert string.contains(reason, "Authorization Violation")
    }
    Ok(_) -> panic as "expected auth error"
  }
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
