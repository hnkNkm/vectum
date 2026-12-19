import gleam/erlang/process
import gleam/int
import gleam/list
import gleam/string
import vectum/nats_ffi
import vectum/publish_error
import vectum/source_error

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

@external(erlang, "nats_ffi", "start_ping_reply")
fn server_start_ping_reply(bin: String) -> Int

@external(erlang, "source_test_ffi", "bytes")
fn raw_bytes(bytes: List(Int)) -> String

@external(erlang, "source_test_ffi", "ipv6_tcp_roundtrip")
fn ipv6_tcp_roundtrip() -> Result(Nil, String)

@external(erlang, "nats_ffi", "start_ping_reply_parts")
fn server_start_ping_reply_parts(first: String, second: String) -> Int

@external(erlang, "nats_ffi", "start_ping_reply_parts")
fn server_start_ping_reply_parts3(
  first: String,
  second: String,
  third: String,
) -> Int

@external(erlang, "nats_ffi", "send_raw")
fn server_send_raw(port: Int, bin: String) -> Nil

@external(erlang, "nats_ffi", "stop")
fn server_stop(port: Int) -> Nil

@external(erlang, "nats_ffi", "published")
fn server_published(port: Int) -> List(#(String, String))

@external(erlang, "nats_ffi", "publish")
fn server_publish(port: Int, subject: String, payload: String) -> Nil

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
      == Error(source_error.InvalidBrokerUrl)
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
  assert nats_ffi.source_start(
      "nats://127.0.0.1:0",
      "",
      "",
      "",
      "events",
      "",
      1024,
      process.self(),
    )
    == Error(source_error.InvalidBrokerPort)
  assert nats_ffi.source_start(
      "http://127.0.0.1:4222",
      "",
      "",
      "",
      "events",
      "",
      1024,
      process.self(),
    )
    == Error(source_error.UnsupportedBrokerScheme)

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

@external(erlang, "nats_ffi", "start_no_read")
fn server_start_no_read() -> Int

@external(erlang, "source_test_ffi", "queue_len")
fn queue_len(pid: process.Pid) -> Int

@external(erlang, "source_test_ffi", "port_count")
fn port_count() -> Int

@external(erlang, "source_test_ffi", "now_ms")
fn now_ms() -> Int

@external(erlang, "source_test_ffi", "range")
fn int_range(from: Int, to: Int) -> List(Int)

@external(erlang, "source_test_ffi", "repeat_binary")
fn repeat_binary(chunk: String, times: Int) -> String

@external(erlang, "source_test_ffi", "flush_nats_events")
fn flush_nats_events() -> Nil

@external(erlang, "source_test_ffi", "receive_nats_event")
fn receive_nats_event(timeout_ms: Int) -> #(String, String, String, String, Int)

@external(erlang, "vectum_transport_ffi", "source_high_watermark")
fn high_watermark() -> Int

@external(erlang, "vectum_transport_ffi", "source_low_watermark")
fn low_watermark() -> Int

pub fn source_backpressure_bounds_owner_mailbox_and_preserves_order_test() {
  flush_nats_events()
  let high = high_watermark()
  let low = low_watermark()
  assert high > low
  assert high >= 100 && high <= 256
  assert low >= 32 && low <= 64
  let port = server_start()
  let assert Ok(pid) =
    nats_ffi.source_start(
      broker(port),
      "",
      "",
      "",
      "events.>",
      "",
      1024,
      process.self(),
    )
  assert wait_until(
    fn() {
      server_active_connections(port) == 1
      && list.any(server_subscribes(port), fn(line) {
        string.contains(line, "events.>")
      })
    },
    3000,
  )
  let assert #("connected", _broker, _, _, _) = receive_nats_event(3000)
  let total = 320
  // Publish from a separate process so the owner mailbox (this test process)
  // contains only source events. The watermark measures message_queue_len, and
  // synchronous fake-broker call replies here would transiently count toward it.
  let publisher = spawn_nats_burst(port, "events.burst", "m-", total)
  assert wait_until(fn() { !process.is_alive(publisher) }, 3000)
  assert wait_until(fn() { queue_len(process.self()) >= high }, 3000)
  process.sleep(150)
  let paused_len = queue_len(process.self())
  assert paused_len == high

  let #(max_seen, _count) =
    list.fold(int_range(1, total), #(paused_len, 0), fn(acc, n) {
      let assert #("message", subject, _reply, payload, size) =
        receive_nats_event(3000)
      let expected = "m-" <> int.to_string(n)
      assert subject == "events.burst"
      assert payload == expected
      assert size == string.byte_size(expected)
      nats_ffi.source_resume(pid)
      let len = queue_len(process.self())
      #(int.max(acc.0, len), acc.1 + 1)
    })
  assert max_seen <= high
  process.sleep(100)
  assert queue_len(process.self()) == 0

  // The connection remains usable after the backlog is drained.
  server_publish(port, "events.after", "after")
  let assert #("message", subject2, _reply2, payload2, _size2) =
    receive_nats_event(3000)
  assert subject2 == "events.after"
  assert payload2 == "after"
  nats_ffi.source_resume(pid)
  assert nats_ffi.source_is_alive(pid)
  assert server_active_connections(port) == 1
  nats_ffi.source_close(pid)
  assert wait_until(fn() { server_active_connections(port) == 0 }, 2000)
  server_stop(port)
  flush_nats_events()
}

/// Publishes the fake-broker burst in a linked helper so the test process's
/// owner mailbox contains only source events while backpressure is asserted.
fn spawn_nats_burst(
  port: Int,
  subject: String,
  prefix: String,
  total: Int,
) -> process.Pid {
  process.spawn(fn() {
    list.each(int_range(1, total), fn(n) {
      server_publish(port, subject, prefix <> int.to_string(n))
    })
  })
}

fn fill_paused_nats_owner(port: Int) -> Nil {
  let high = high_watermark()
  let publisher = spawn_nats_burst(port, "events.paused", "p-", 220)
  assert wait_until(fn() { !process.is_alive(publisher) }, 3000)
  assert wait_until(fn() { queue_len(process.self()) >= high }, 3000)
  process.sleep(100)
  assert queue_len(process.self()) == high
}

pub fn source_close_while_paused_exits_without_waiting_for_backlog_test() {
  flush_nats_events()
  let port = server_start()
  let assert Ok(pid) =
    nats_ffi.source_start(
      broker(port),
      "",
      "",
      "",
      "events.>",
      "",
      1024,
      process.self(),
    )
  assert wait_until(fn() { server_active_connections(port) == 1 }, 3000)
  let assert #("connected", _broker, _, _, _) = receive_nats_event(3000)
  fill_paused_nats_owner(port)
  assert queue_len(process.self()) > 0
  nats_ffi.source_close(pid)
  assert wait_until(
    fn() {
      !nats_ffi.source_is_alive(pid) && server_active_connections(port) == 0
    },
    1500,
  )
  flush_nats_events()
  server_stop(port)
}

pub fn source_owner_death_while_paused_closes_connection_test() {
  let high = high_watermark()
  let port = server_start()
  let ready = process.new_subject()
  let owner =
    process.spawn_unlinked(fn() {
      let assert Ok(pid) =
        nats_ffi.source_start(
          broker(port),
          "",
          "",
          "",
          "events.>",
          "",
          1024,
          process.self(),
        )
      process.send(ready, pid)
      process.sleep(60_000)
      Nil
    })
  let assert Ok(source_pid) = process.receive(ready, 3000)
  assert wait_until(fn() { server_active_connections(port) == 1 }, 3000)
  list.each(int_range(1, 220), fn(n) {
    server_publish(port, "events.paused", "p-" <> int.to_string(n))
  })
  assert wait_until(fn() { queue_len(owner) >= high }, 3000)
  process.sleep(100)
  assert queue_len(owner) == high
  process.kill(owner)
  assert wait_until(
    fn() {
      !nats_ffi.source_is_alive(source_pid)
      && server_active_connections(port) == 0
    },
    1500,
  )
  server_stop(port)
}

pub fn publish_send_timeout_is_bounded_when_broker_stops_reading_test() {
  let port = server_start_no_read()
  let payload = repeat_binary("0123456789", 800_000)
  let ports_before = port_count()
  let started = now_ms()
  let result =
    nats_ffi.publish(
      broker(port),
      "send-timeout-secret",
      "",
      "",
      "out.events",
      payload,
      250,
    )
  let elapsed = now_ms() - started
  server_stop(port)
  assert result == Error(publish_error.Timeout)
  assert elapsed >= 0 && elapsed < 2500
  assert port_count() == ports_before
}

pub fn transport_tcp_send_timeout_is_bounded_test() {
  let payload = repeat_binary("x", 8_000_000)
  let #(send_timeout, send_timeout_close, _first, second, elapsed, closed) =
    wait_tcp_send_timeout(150, payload)
  assert send_timeout == 150
  assert send_timeout_close
  assert second == "timeout"
  assert elapsed < 1500
  assert closed
}

@external(erlang, "source_test_ffi", "wait_tcp_send_timeout")
fn wait_tcp_send_timeout(
  send_timeout_ms: Int,
  payload: String,
) -> #(Int, Bool, String, String, Int, Bool)

pub fn source_control_line_size_limit_applies_when_crlf_buffered_test() {
  flush_nats_events()
  let port = server_start()
  let max_line = "INFO " <> repeat_binary("a", 1_048_576 - 5)
  let assert Ok(pid) =
    nats_ffi.source_start(
      broker(port),
      "",
      "",
      "",
      "events.>",
      "",
      1024,
      process.self(),
    )
  assert wait_until(fn() { server_active_connections(port) == 1 }, 3000)
  let assert #("connected", _broker, _, _, _) = receive_nats_event(3000)

  // Exactly MAX_LINE_BYTES is accepted even when CRLF arrives separately.
  let _ = server_send_raw(port, max_line)
  process.sleep(40)
  let _ = server_send_raw(port, "\r\n")
  let _ = server_send_ping(port)
  assert wait_until(fn() { server_pongs(port) >= 1 }, 3000)
  assert server_active_connections(port) == 1
  assert server_connections(port) == 1

  // One byte over with CRLF in the same parser buffer must be rejected.
  let _ = server_send_raw(port, max_line)
  process.sleep(40)
  let _ = server_send_raw(port, "x\r\n")
  let assert #("error", reason, _, _, _) = receive_nats_event(3000)
  assert reason == "protocol: control line too long"

  nats_ffi.source_close(pid)
  assert wait_until(fn() { !nats_ffi.source_is_alive(pid) }, 2000)
  server_stop(port)
  flush_nats_events()
}

pub fn publish_control_line_size_limit_applies_when_crlf_buffered_test() {
  let max_line = "INFO " <> repeat_binary("a", 1_048_576 - 5)

  let ok_port = server_start_ping_reply_parts(max_line, "\r\nPONG\r\n")
  let ok_result =
    nats_ffi.publish(broker(ok_port), "", "", "", "out.events", "{}", 3000)
  server_stop(ok_port)
  assert ok_result == Ok(Nil)

  let bad_port = server_start_ping_reply_parts(max_line, "x\r\nPONG\r\n")
  let bad_result =
    nats_ffi.publish(broker(bad_port), "", "", "", "out.events", "{}", 1000)
  server_stop(bad_port)
  assert bad_result
    == Error(publish_error.Retryable("protocol: control line too long"))
}

pub fn source_exact_max_control_line_with_split_crlf_is_accepted_test() {
  flush_nats_events()
  let port = server_start()
  let max_line = "INFO " <> repeat_binary("a", 1_048_576 - 5)
  let assert Ok(pid) =
    nats_ffi.source_start(
      broker(port),
      "",
      "",
      "",
      "events.>",
      "",
      1024,
      process.self(),
    )
  assert wait_until(fn() { server_active_connections(port) == 1 }, 3000)
  let assert #("connected", _broker, _, _, _) = receive_nats_event(3000)

  let _ = server_send_raw(port, max_line)
  process.sleep(40)
  let _ = server_send_raw(port, "\r")
  process.sleep(40)
  let _ = server_send_raw(port, "\n")
  let _ = server_send_ping(port)
  assert wait_until(fn() { server_pongs(port) >= 1 }, 3000)
  assert server_active_connections(port) == 1
  assert server_connections(port) == 1

  nats_ffi.source_close(pid)
  assert wait_until(fn() { !nats_ffi.source_is_alive(pid) }, 2000)
  server_stop(port)
  flush_nats_events()
}

pub fn publish_exact_max_control_line_with_split_crlf_is_accepted_test() {
  let max_line = "INFO " <> repeat_binary("a", 1_048_576 - 5)
  let port = server_start_ping_reply_parts3(max_line, "\r", "\nPONG\r\n")
  let result =
    nats_ffi.publish(broker(port), "", "", "", "out.events", "{}", 3000)
  server_stop(port)
  assert result == Ok(Nil)
}

pub fn source_invalid_utf8_server_err_reconnects_without_crash_test() {
  flush_nats_events()
  let port = server_start()
  let assert Ok(pid) =
    nats_ffi.source_start(
      broker(port),
      "",
      "",
      "",
      "events.>",
      "",
      1024,
      process.self(),
    )
  assert wait_until(fn() { server_active_connections(port) == 1 }, 3000)
  let assert #("connected", _broker, _, _, _) = receive_nats_event(3000)

  let raw = "-ERR 'Authorization " <> raw_bytes([0xff]) <> " Violation'\r\n"
  let _ = server_send_raw(port, raw)
  let assert #("error", reason, _, _, _) = receive_nats_event(3000)
  assert string.starts_with(reason, "permanent: ")
  assert string.contains(reason, "Authorization ? Violation")
  assert wait_until(
    fn() { server_connections(port) >= 2 && nats_ffi.source_is_alive(pid) },
    3000,
  )

  nats_ffi.source_close(pid)
  assert wait_until(fn() { !nats_ffi.source_is_alive(pid) }, 2000)
  server_stop(port)
  flush_nats_events()
}

pub fn source_large_valid_utf8_server_err_is_handled_linearly_test() {
  flush_nats_events()
  let port = server_start()
  let assert Ok(pid) =
    nats_ffi.source_start(
      broker(port),
      "",
      "",
      "",
      "events.>",
      "",
      1024,
      process.self(),
    )
  assert wait_until(fn() { server_active_connections(port) == 1 }, 3000)
  let assert #("connected", _broker, _, _, _) = receive_nats_event(3000)

  let length = 1_048_576 - 5
  let payload = repeat_binary("x", length)
  let raw = "-ERR " <> payload <> "\r\n"
  let started = now_ms()
  let _ = server_send_raw(port, raw)
  let assert #("error", reason, _, _, _) = receive_nats_event(5000)
  let elapsed = now_ms() - started
  assert reason == "protocol: " <> payload
  assert elapsed < 3000

  nats_ffi.source_close(pid)
  assert wait_until(fn() { !nats_ffi.source_is_alive(pid) }, 2000)
  server_stop(port)
  flush_nats_events()
}

pub fn source_large_invalid_utf8_server_err_is_handled_linearly_test() {
  flush_nats_events()
  let port = server_start()
  let assert Ok(pid) =
    nats_ffi.source_start(
      broker(port),
      "",
      "",
      "",
      "events.>",
      "",
      1024,
      process.self(),
    )
  assert wait_until(fn() { server_active_connections(port) == 1 }, 3000)
  let assert #("connected", _broker, _, _, _) = receive_nats_event(3000)

  let length = 1_048_576 - 5
  let payload = repeat_binary(raw_bytes([0xff]), length)
  let raw = "-ERR " <> payload <> "\r\n"
  let started = now_ms()
  let _ = server_send_raw(port, raw)
  let assert #("error", reason, _, _, _) = receive_nats_event(5000)
  let elapsed = now_ms() - started
  assert reason == "protocol: " <> repeat_binary("?", length)
  assert elapsed < 3000

  nats_ffi.source_close(pid)
  assert wait_until(fn() { !nats_ffi.source_is_alive(pid) }, 2000)
  server_stop(port)
  flush_nats_events()
}

pub fn publish_invalid_utf8_server_err_returns_protocol_error_test() {
  let raw = "-ERR 'bad " <> raw_bytes([0xff]) <> "'\r\n"
  let port = server_start_ping_reply(raw)
  let result =
    nats_ffi.publish(broker(port), "", "", "", "out.events", "{}", 1000)
  server_stop(port)
  let assert Error(publish_error.Retryable(reason)) = result
  assert string.contains(reason, "protocol: bad ?")
}

pub fn transport_ipv6_literal_connects_test() {
  assert ipv6_tcp_roundtrip() == Ok(Nil)
}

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
