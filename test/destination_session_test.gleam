//// Direct persistent-session tests for NATS / MQTT destination connections.
//// No external brokers: uses the existing local fake fixtures and bounded
//// polling, stopping sessions/servers before assertions.

import gleam/erlang/process
import gleam/int
import gleam/list
import gleam/option.{type Option, None, Some}
import gleam/string
import vectum/mqtt_ffi
import vectum/nats_ffi
import vectum/publish_error

type SessionResult =
  Result(Nil, publish_error.PublishError)

@external(erlang, "nats_ffi", "start")
fn nats_start() -> Int

@external(erlang, "nats_ffi", "start_auth_error")
fn nats_start_auth_error() -> Int

@external(erlang, "nats_ffi", "start_permission_error")
fn nats_start_permission_error(subject: String, close_after: Bool) -> Int

@external(erlang, "nats_ffi", "start_max_payload")
fn nats_start_max_payload(limit: Int) -> Int

@external(erlang, "nats_ffi", "start_no_pong")
fn nats_start_no_pong() -> Int

@external(erlang, "nats_ffi", "start_no_read_active")
fn nats_start_no_read_active() -> Int

@external(erlang, "nats_ffi", "handshakes")
fn nats_handshakes(port: Int) -> Int

@external(erlang, "nats_ffi", "stop")
fn nats_stop(port: Int) -> Nil

@external(erlang, "nats_ffi", "published")
fn nats_published(port: Int) -> List(#(String, String))

@external(erlang, "nats_ffi", "connections")
fn nats_connections(port: Int) -> Int

@external(erlang, "nats_ffi", "active_connections")
fn nats_active_connections(port: Int) -> Int

@external(erlang, "nats_ffi", "drop_connections")
fn nats_drop_connections(port: Int) -> Nil

@external(erlang, "nats_ffi", "set_mode")
fn nats_set_mode(port: Int, mode: String) -> Nil

@external(erlang, "nats_ffi", "send_raw")
fn nats_send_raw(port: Int, bin: String) -> Nil

@external(erlang, "nats_ffi", "send_ping")
fn nats_send_ping(port: Int) -> Nil

@external(erlang, "nats_ffi", "pongs")
fn nats_pongs(port: Int) -> Int

@external(erlang, "mqtt_ffi", "start")
fn mqtt_start() -> Int

@external(erlang, "mqtt_ffi", "start_auth_error")
fn mqtt_start_auth_error() -> Int

@external(erlang, "mqtt_ffi", "start_no_puback")
fn mqtt_start_no_puback() -> Int

@external(erlang, "mqtt_ffi", "start_silent")
fn mqtt_start_silent() -> Int

@external(erlang, "mqtt_ffi", "start_no_read")
fn mqtt_start_no_read() -> Int

@external(erlang, "mqtt_ffi", "handshakes")
fn mqtt_handshakes(port: Int) -> Int

@external(erlang, "source_test_ffi", "bytes")
fn raw_bytes(bytes: List(Int)) -> String

@external(erlang, "mqtt_ffi", "stop")
fn mqtt_stop(port: Int) -> Nil

@external(erlang, "mqtt_ffi", "published")
fn mqtt_published(port: Int) -> List(#(String, String, Int, Bool, Int))

@external(erlang, "mqtt_ffi", "connections")
fn mqtt_connections(port: Int) -> Int

@external(erlang, "mqtt_ffi", "active_connections")
fn mqtt_active_connections(port: Int) -> Int

@external(erlang, "mqtt_ffi", "drop_connections")
fn mqtt_drop_connections(port: Int) -> Nil

@external(erlang, "mqtt_ffi", "connects")
fn mqtt_connects(port: Int) -> List(#(String, String, String, Int, Bool))

@external(erlang, "mqtt_ffi", "pingreqs")
fn mqtt_pingreqs(port: Int) -> Int

@external(erlang, "mqtt_ffi", "send_puback")
fn mqtt_send_puback(port: Int, packet_id: Int) -> Nil

@external(erlang, "mqtt_ffi", "send_raw")
fn mqtt_send_raw(port: Int, bin: BitArray) -> Nil

@external(erlang, "mqtt_test_ffi", "hex_to_bin")
fn hex_to_bin(hex: String) -> BitArray

@external(erlang, "process_ffi", "message_queue_len")
fn mailbox_len(pid: process.Pid) -> Int

@external(erlang, "source_test_ffi", "repeat_binary")
fn repeat_binary(chunk: String, times: Int) -> String

fn nats_broker(port: Int) -> String {
  "nats://127.0.0.1:" <> int.to_string(port)
}

fn mqtt_broker(port: Int) -> String {
  "mqtt://127.0.0.1:" <> int.to_string(port)
}

fn wait_until(cond: fn() -> Bool, timeout_ms: Int) -> Bool {
  case cond() {
    True -> True
    False ->
      case timeout_ms <= 0 {
        True -> False
        False -> {
          process.sleep(20)
          wait_until(cond, timeout_ms - 20)
        }
      }
  }
}

fn is_ok(result: SessionResult) -> Bool {
  case result {
    Ok(Nil) -> True
    Error(_) -> False
  }
}

fn retryable_reason(result: SessionResult) -> Option(String) {
  case result {
    Error(publish_error.Retryable(reason)) -> Some(reason)
    _ -> None
  }
}

fn permanent_reason(result: SessionResult) -> Option(String) {
  case result {
    Error(publish_error.Permanent(reason)) -> Some(reason)
    _ -> None
  }
}

fn is_timeout(result: SessionResult) -> Bool {
  case result {
    Error(publish_error.Timeout) -> True
    _ -> False
  }
}

fn collect_nats_results(
  done: process.Subject(SessionResult),
  remaining: Int,
  acc: List(SessionResult),
) -> List(SessionResult) {
  case remaining <= 0 {
    True -> acc
    False -> {
      let assert Ok(result) = process.receive(done, 5000)
      collect_nats_results(done, remaining - 1, [result, ..acc])
    }
  }
}

fn collect_mqtt_results(
  done: process.Subject(SessionResult),
  remaining: Int,
  acc: List(SessionResult),
) -> List(SessionResult) {
  case remaining <= 0 {
    True -> acc
    False -> {
      let assert Ok(result) = process.receive(done, 5000)
      collect_mqtt_results(done, remaining - 1, [result, ..acc])
    }
  }
}

fn spawn_nats_queue_workers(
  session: process.Pid,
  remaining: Int,
  done: process.Subject(SessionResult),
) -> Nil {
  case remaining <= 0 {
    True -> Nil
    False -> {
      let _ =
        process.spawn_unlinked(fn() {
          let result =
            nats_ffi.session_publish(
              session,
              "queue." <> int.to_string(remaining),
              "body-" <> int.to_string(remaining),
              5000,
            )
          process.send(done, result)
          Nil
        })
      spawn_nats_queue_workers(session, remaining - 1, done)
    }
  }
}

fn spawn_mqtt_queue_workers(
  session: process.Pid,
  remaining: Int,
  done: process.Subject(SessionResult),
) -> Nil {
  case remaining <= 0 {
    True -> Nil
    False -> {
      let _ =
        process.spawn_unlinked(fn() {
          let result =
            mqtt_ffi.session_publish(
              session,
              "queue/" <> int.to_string(remaining),
              "body-" <> int.to_string(remaining),
              1,
              False,
              5000,
            )
          process.send(done, result)
          Nil
        })
      spawn_mqtt_queue_workers(session, remaining - 1, done)
    }
  }
}

// ---------------------------------------------------------------------------
// NATS sessions
// ---------------------------------------------------------------------------

pub fn nats_sequential_publishes_reuse_one_connection_test() {
  let port = nats_start()
  let assert Ok(session) =
    nats_ffi.session_start(nats_broker(port), "", "", "", process.self())
  let inputs = [
    #("out.one", "first-body"),
    #("out.two", "second-body"),
    #("out.three", "third-body"),
  ]
  let results =
    list.map(inputs, fn(input) {
      nats_ffi.session_publish(session, input.0, input.1, 2000)
    })
  let conns = nats_connections(port)
  let published = nats_published(port)
  nats_ffi.session_stop(session)
  nats_stop(port)
  assert list.all(results, is_ok)
  assert conns == 1
  assert published == inputs
}

pub fn nats_concurrent_eight_publishes_reuse_one_connection_test() {
  let port = nats_start()
  let assert Ok(session) =
    nats_ffi.session_start(nats_broker(port), "", "", "", process.self())
  let done = process.new_subject()
  list.each([1, 2, 3, 4, 5, 6, 7, 8], fn(i) {
    let subject = "concurrent." <> int.to_string(i)
    let body = "body-" <> int.to_string(i)
    let _ =
      process.spawn_unlinked(fn() {
        let result = nats_ffi.session_publish(session, subject, body, 3000)
        process.send(done, #(subject, body, result))
        Nil
      })
    Nil
  })
  let results = collect_nats_tuple_results(done, 8, [])
  let conns = nats_connections(port)
  let published = nats_published(port)
  nats_ffi.session_stop(session)
  nats_stop(port)
  assert list.length(results) == 8
  assert list.all(results, fn(item) { is_ok(item.2) })
  let expected = list.map(results, fn(item) { #(item.0, item.1) })
  assert list.length(published) == 8
  assert list.all(expected, fn(entry) { list.contains(published, entry) })
  assert conns == 1
}

fn collect_nats_tuple_results(
  done: process.Subject(#(String, String, SessionResult)),
  remaining: Int,
  acc: List(#(String, String, SessionResult)),
) -> List(#(String, String, SessionResult)) {
  case remaining <= 0 {
    True -> acc
    False -> {
      let assert Ok(result) = process.receive(done, 5000)
      collect_nats_tuple_results(done, remaining - 1, [result, ..acc])
    }
  }
}

/// Pipelined PUB+PING frames are correlated FIFO: releasing one PONG confirms
/// only the oldest request; the second stays pending until its PONG arrives.
pub fn nats_pipelined_pong_barrier_correlation_test() {
  let port = nats_start()
  let assert Ok(session) =
    nats_ffi.session_start(nats_broker(port), "", "", "", process.self())
  let assert Ok(Nil) = nats_ffi.session_publish(session, "pipe.pre", "0", 2000)
  nats_set_mode(port, "no_pong")
  let done = process.new_subject()
  let _ =
    process.spawn_unlinked(fn() {
      let result = nats_ffi.session_publish(session, "pipe.a", "a", 3000)
      process.send(done, #("a", result))
      Nil
    })
  assert wait_until(fn() { list.length(nats_published(port)) >= 2 }, 2000)
  let _ =
    process.spawn_unlinked(fn() {
      let result = nats_ffi.session_publish(session, "pipe.b", "b", 3000)
      process.send(done, #("b", result))
      Nil
    })
  assert wait_until(fn() { list.length(nats_published(port)) >= 3 }, 2000)
  // Neither barrier has received a PONG yet.
  assert process.receive(done, 80) == Error(Nil)
  nats_send_raw(port, "PONG\r\n")
  let assert Ok(#("a", first_result)) = process.receive(done, 2000)
  assert is_ok(first_result)
  assert process.receive(done, 80) == Error(Nil)
  nats_send_raw(port, "PONG\r\n")
  let assert Ok(#("b", second_result)) = process.receive(done, 2000)
  assert is_ok(second_result)
  let conns = nats_connections(port)
  let published = nats_published(port)
  nats_ffi.session_stop(session)
  nats_stop(port)
  assert conns == 1
  assert published
    == [
      #("pipe.pre", "0"),
      #("pipe.a", "a"),
      #("pipe.b", "b"),
    ]
}

pub fn nats_timeout_without_pong_is_timed_out_test() {
  let port = nats_start_no_pong()
  let assert Ok(session) =
    nats_ffi.session_start(nats_broker(port), "", "", "", process.self())
  let result = nats_ffi.session_publish(session, "out.events", "body", 150)
  let published = nats_published(port)
  let conns = nats_connections(port)
  nats_ffi.session_stop(session)
  nats_stop(port)
  assert is_timeout(result)
  assert published == []
  assert conns == 1
}

pub fn nats_active_barrier_timeout_fails_oldest_timeout_others_retryable_test() {
  let port = nats_start()
  let assert Ok(session) =
    nats_ffi.session_start(nats_broker(port), "", "", "", process.self())
  let assert Ok(Nil) =
    nats_ffi.session_publish(session, "active.pre", "0", 2000)
  nats_set_mode(port, "no_pong")
  let done = process.new_subject()
  let _ =
    process.spawn_unlinked(fn() {
      let result = nats_ffi.session_publish(session, "active.short", "1", 120)
      process.send(done, #("short", result))
      Nil
    })
  assert wait_until(fn() { list.length(nats_published(port)) >= 2 }, 2000)
  let _ =
    process.spawn_unlinked(fn() {
      let result = nats_ffi.session_publish(session, "active.long", "2", 2000)
      process.send(done, #("long", result))
      Nil
    })
  assert wait_until(fn() { list.length(nats_published(port)) >= 3 }, 2000)
  let assert Ok(#("short", short_result)) = process.receive(done, 2000)
  let assert Ok(#("long", long_result)) = process.receive(done, 2000)
  let conns_after_timeout = nats_connections(port)
  nats_ffi.session_stop(session)
  nats_stop(port)
  assert is_timeout(short_result)
  assert retryable_reason(long_result) == Some("connect: response timeout")
  assert conns_after_timeout >= 1
}

pub fn nats_reconnects_after_broker_drop_test() {
  let port = nats_start()
  let assert Ok(session) =
    nats_ffi.session_start(nats_broker(port), "", "", "", process.self())
  let assert Ok(Nil) =
    nats_ffi.session_publish(session, "reconnect.pre", "0", 2000)
  nats_drop_connections(port)
  assert wait_until(fn() { nats_active_connections(port) == 0 }, 2000)
  let gap_result =
    nats_ffi.session_publish(session, "reconnect.gap", "gap", 1000)
  let recovered =
    wait_until(
      fn() {
        case
          nats_ffi.session_publish(session, "reconnect.after", "after", 1000)
        {
          Ok(Nil) -> True
          Error(_) -> False
        }
      },
      5000,
    )
  let conns = nats_connections(port)
  let active = nats_active_connections(port)
  let published = nats_published(port)
  nats_ffi.session_stop(session)
  nats_stop(port)
  assert retryable_reason(gap_result) != None
  assert recovered
  assert conns == 2
  assert active == 1
  assert list.contains(published, #("reconnect.after", "after"))
}

pub fn nats_auth_error_is_permanent_and_fails_fast_afterwards_test() {
  let port = nats_start_auth_error()
  let secret = "nats-session-secret-token"
  let assert Ok(session) =
    nats_ffi.session_start(nats_broker(port), secret, "", "", process.self())
  let first = nats_ffi.session_publish(session, "out.events", "body", 1000)
  let second = nats_ffi.session_publish(session, "out.events", "body", 300)
  let conns = nats_connections(port)
  nats_ffi.session_stop(session)
  nats_stop(port)
  assert permanent_reason(first) == Some("Authorization Violation")
  assert permanent_reason(second) == Some("Authorization Violation")
  assert permanent_reason(first)
    |> option_map(fn(reason) { !string.contains(reason, secret) })
    |> option_unwrap(False)
  assert conns == 1
}

fn option_map(value: Option(a), f: fn(a) -> b) -> Option(b) {
  case value {
    Some(v) -> Some(f(v))
    None -> None
  }
}

fn option_unwrap(value: Option(a), default: a) -> a {
  case value {
    Some(v) -> v
    None -> default
  }
}

pub fn nats_active_protocol_error_attributes_oldest_unconfirmed_publish_test() {
  let port = nats_start()
  let assert Ok(session) =
    nats_ffi.session_start(nats_broker(port), "", "", "", process.self())
  let assert Ok(Nil) = nats_ffi.session_publish(session, "err.pre", "0", 2000)
  nats_set_mode(port, "no_pong")
  let done = process.new_subject()
  let _ =
    process.spawn_unlinked(fn() {
      let result = nats_ffi.session_publish(session, "err.first", "1", 2000)
      process.send(done, #("first", result))
      Nil
    })
  assert wait_until(
    fn() { list.contains(nats_published(port), #("err.first", "1")) },
    2000,
  )
  let _ =
    process.spawn_unlinked(fn() {
      let result = nats_ffi.session_publish(session, "err.second", "2", 2000)
      process.send(done, #("second", result))
      Nil
    })
  assert wait_until(
    fn() { list.contains(nats_published(port), #("err.second", "2")) },
    2000,
  )
  nats_send_raw(port, "-ERR 'Unknown Protocol Operation'\r\n")
  let assert Ok(#("first", first_result)) = process.receive(done, 2000)
  let assert Ok(#("second", second_result)) = process.receive(done, 2000)
  nats_ffi.session_stop(session)
  nats_stop(port)
  assert retryable_reason(first_result)
    == Some("protocol: Unknown Protocol Operation")
  assert retryable_reason(second_result) == Some("connect: connection closed")
}

pub fn nats_active_publish_permission_error_isolated_to_publish_test() {
  let port = nats_start_permission_error("denied", False)
  let assert Ok(session) =
    nats_ffi.session_start(nats_broker(port), "", "", "", process.self())
  let allowed_a = nats_ffi.session_publish(session, "allowed.a", "a", 2000)
  let denied = nats_ffi.session_publish(session, "denied", "d", 2000)
  let allowed_b = nats_ffi.session_publish(session, "allowed.b", "b", 2000)
  let conns = nats_connections(port)
  let active = nats_active_connections(port)
  let published = nats_published(port)
  nats_ffi.session_stop(session)
  nats_stop(port)
  assert is_ok(allowed_a)
  assert permanent_reason(denied)
    == Some("Permissions Violation for Publish to \"denied\"")
  assert is_ok(allowed_b)
  assert conns == 1
  assert active == 1
  assert published == [#("allowed.a", "a"), #("allowed.b", "b")]
}

pub fn nats_active_publish_permission_error_server_close_reconnects_test() {
  let port = nats_start_permission_error("denied", True)
  let assert Ok(session) =
    nats_ffi.session_start(nats_broker(port), "", "", "", process.self())
  let allowed_a = nats_ffi.session_publish(session, "allowed.a", "a", 2000)
  let denied = nats_ffi.session_publish(session, "denied", "d", 2000)
  let recovered =
    wait_until(
      fn() {
        case nats_ffi.session_publish(session, "allowed.b", "b", 1000) {
          Ok(Nil) -> True
          Error(_) -> False
        }
      },
      5000,
    )
  let conns = nats_connections(port)
  let active = nats_active_connections(port)
  let published = nats_published(port)
  nats_ffi.session_stop(session)
  nats_stop(port)
  assert is_ok(allowed_a)
  assert permanent_reason(denied)
    == Some("Permissions Violation for Publish to \"denied\"")
  assert recovered
  assert conns >= 2
  assert active == 1
  assert list.contains(published, #("allowed.b", "b"))
  assert !list.contains(published, #("denied", "d"))
}

pub fn nats_session_control_line_size_limit_applies_when_crlf_buffered_test() {
  let max_line = "INFO " <> repeat_binary("a", 1_048_576 - 5)
  let port = nats_start()
  let assert Ok(session) =
    nats_ffi.session_start(nats_broker(port), "", "", "", process.self())
  let assert Ok(Nil) = nats_ffi.session_publish(session, "pre.max", "0", 2000)

  // Exact max line accepted even when CRLF is delivered separately.
  let _ = nats_send_raw(port, max_line)
  process.sleep(40)
  let _ = nats_send_raw(port, "\r\n")
  let _ = nats_send_ping(port)
  assert wait_until(fn() { nats_pongs(port) >= 1 }, 3000)
  assert nats_active_connections(port) == 1
  let assert Ok(Nil) = nats_ffi.session_publish(session, "after.max", "1", 2000)
  assert nats_connections(port) == 1

  // Oversized line with CRLF buffered fails the pending publish with the
  // control-line-too-long reason instead of being parsed as a server line.
  nats_set_mode(port, "no_pong")
  let done = process.new_subject()
  let _ =
    process.spawn_unlinked(fn() {
      let result =
        nats_ffi.session_publish(session, "pending.before.oversize", "2", 1500)
      process.send(done, result)
      Nil
    })
  assert wait_until(
    fn() {
      list.contains(nats_published(port), #("pending.before.oversize", "2"))
    },
    2000,
  )
  let _ = nats_send_raw(port, max_line)
  process.sleep(40)
  let _ = nats_send_raw(port, "x\r\n")
  let assert Ok(result) = process.receive(done, 3000)
  nats_ffi.session_stop(session)
  nats_stop(port)
  assert retryable_reason(result) == Some("protocol: control line too long")
}

pub fn nats_session_exact_max_control_line_with_split_crlf_is_accepted_test() {
  let max_line = "INFO " <> repeat_binary("a", 1_048_576 - 5)
  let port = nats_start()
  let assert Ok(session) =
    nats_ffi.session_start(nats_broker(port), "", "", "", process.self())
  let assert Ok(Nil) =
    nats_ffi.session_publish(session, "pre.split.max", "0", 2000)

  let _ = nats_send_raw(port, max_line)
  process.sleep(40)
  let _ = nats_send_raw(port, "\r")
  process.sleep(40)
  let _ = nats_send_raw(port, "\n")
  let _ = nats_send_ping(port)
  assert wait_until(fn() { nats_pongs(port) >= 1 }, 3000)
  assert nats_active_connections(port) == 1
  assert nats_connections(port) == 1
  let assert Ok(Nil) =
    nats_ffi.session_publish(session, "after.split.max", "1", 2000)
  assert nats_connections(port) == 1

  nats_ffi.session_stop(session)
  nats_stop(port)
}

pub fn nats_max_payload_is_permanent_without_publishing_test() {
  let port = nats_start_max_payload(8)
  let assert Ok(session) =
    nats_ffi.session_start(nats_broker(port), "", "", "", process.self())
  let too_large =
    nats_ffi.session_publish(session, "out.events", "too-long-body", 1000)
  let published_after_large = nats_published(port)
  let accepted = nats_ffi.session_publish(session, "out.events", "ok", 1000)
  let published = nats_published(port)
  let conns = nats_connections(port)
  nats_ffi.session_stop(session)
  nats_stop(port)
  assert permanent_reason(too_large)
    == Some("payload exceeds server max_payload")
  assert published_after_large == []
  assert is_ok(accepted)
  assert published == [#("out.events", "ok")]
  assert conns == 1
}

pub fn nats_replies_pong_to_server_ping_keeping_connection_test() {
  let port = nats_start()
  let assert Ok(session) =
    nats_ffi.session_start(nats_broker(port), "", "", "", process.self())
  let assert Ok(Nil) = nats_ffi.session_publish(session, "ping.pre", "0", 2000)
  nats_send_ping(port)
  let pong_seen = wait_until(fn() { nats_pongs(port) >= 1 }, 2000)
  let conns = nats_connections(port)
  nats_ffi.session_stop(session)
  nats_stop(port)
  assert pong_seen
  assert conns == 1
}

pub fn nats_session_queue_bounds_at_256_test() {
  let port = nats_start_no_pong()
  let assert Ok(session) =
    nats_ffi.session_start(nats_broker(port), "", "", "", process.self())
  let done = process.new_subject()
  spawn_nats_queue_workers(session, 300, done)
  let filled =
    wait_until(fn() { nats_ffi.session_pending(session) == 256 }, 3000)
  // The 44 rejected workers respond immediately with the bounded-queue error.
  let rejected = collect_nats_results(done, 44, [])
  let extra = nats_ffi.session_publish(session, "extra", "body", 5000)
  nats_ffi.session_stop(session)
  let queued = collect_nats_results(done, 256, [])
  let dead = wait_until(fn() { nats_ffi.session_pending(session) == -1 }, 2000)
  let max_pending = nats_ffi.session_max_pending()
  nats_stop(port)
  assert filled
  assert max_pending == 256
  assert list.length(rejected) == 44
  assert list.all(rejected, fn(result) {
    retryable_reason(result) == Some("connection queue full")
  })
  assert retryable_reason(extra) == Some("connection queue full")
  assert list.length(queued) == 256
  assert list.all(queued, fn(result) {
    retryable_reason(result) == Some("connect: connection closed")
  })
  assert dead
}

// ---------------------------------------------------------------------------
// MQTT sessions
// ---------------------------------------------------------------------------

pub fn mqtt_sequential_publishes_reuse_one_connection_test() {
  let port = mqtt_start()
  let assert Ok(session) =
    mqtt_ffi.session_start(
      mqtt_broker(port),
      "alice",
      "secret-pass",
      "cid-seq",
      30,
      process.self(),
    )
  let first = mqtt_ffi.session_publish(session, "out/a", "one", 1, True, 2000)
  let second = mqtt_ffi.session_publish(session, "out/b", "two", 0, False, 2000)
  let conns = mqtt_connections(port)
  let connects = mqtt_connects(port)
  let published = mqtt_published(port)
  mqtt_ffi.session_stop(session)
  mqtt_stop(port)
  assert is_ok(first)
  assert is_ok(second)
  assert conns == 1
  assert connects == [#("cid-seq", "alice", "secret-pass", 30, True)]
  assert published
    == [
      #("out/a", "one", 1, True, 1),
      #("out/b", "two", 0, False, 0),
    ]
}

pub fn mqtt_concurrent_eight_publishes_reuse_one_connection_test() {
  let port = mqtt_start()
  let assert Ok(session) =
    mqtt_ffi.session_start(mqtt_broker(port), "", "", "", 60, process.self())
  let done = process.new_subject()
  list.each([1, 2, 3, 4, 5, 6, 7, 8], fn(i) {
    let topic = "concurrent/" <> int.to_string(i)
    let body = "body-" <> int.to_string(i)
    let retain = i % 2 == 0
    let _ =
      process.spawn_unlinked(fn() {
        let result =
          mqtt_ffi.session_publish(session, topic, body, 1, retain, 3000)
        process.send(done, #(i, result))
        Nil
      })
    Nil
  })
  let results = collect_mqtt_tuple_results(done, 8, [])
  let conns = mqtt_connections(port)
  let published = mqtt_published(port)
  mqtt_ffi.session_stop(session)
  mqtt_stop(port)
  assert list.length(results) == 8
  assert list.all(results, fn(item) { is_ok(item.1) })
  assert list.length(published) == 8
  assert list.all(published, fn(entry) {
    entry.2 == 1
    && list.contains(
      list.map(results, fn(item) {
        let i = item.0
        #(
          "concurrent/" <> int.to_string(i),
          "body-" <> int.to_string(i),
          i % 2 == 0,
        )
      }),
      #(entry.0, entry.1, entry.3),
    )
  })
  let packet_ids = list.map(published, fn(entry) { entry.4 })
  let unique_ids = list.unique(packet_ids)
  assert list.length(unique_ids) == 8
  assert conns == 1
}

fn collect_mqtt_tuple_results(
  done: process.Subject(#(Int, SessionResult)),
  remaining: Int,
  acc: List(#(Int, SessionResult)),
) -> List(#(Int, SessionResult)) {
  case remaining <= 0 {
    True -> acc
    False -> {
      let assert Ok(result) = process.receive(done, 5000)
      collect_mqtt_tuple_results(done, remaining - 1, [result, ..acc])
    }
  }
}

/// QoS1 PUBLISH uses unique packet IDs held until PUBACK; unacked requests do
/// not complete early and a later publish never reuses an in-flight packet id.
pub fn mqtt_qos1_packet_ids_held_until_puback_test() {
  let port = mqtt_start_no_puback()
  let assert Ok(session) =
    mqtt_ffi.session_start(
      mqtt_broker(port),
      "",
      "",
      "cid-qos1",
      60,
      process.self(),
    )
  let done = process.new_subject()
  let _ =
    process.spawn_unlinked(fn() {
      let result =
        mqtt_ffi.session_publish(session, "q/one", "one", 1, True, 3000)
      process.send(done, #("one", result))
      Nil
    })
  assert wait_until(fn() { list.length(mqtt_published(port)) == 1 }, 2000)
  let assert [first_pub] = mqtt_published(port)
  let first_id = first_pub.4
  let _ =
    process.spawn_unlinked(fn() {
      let result =
        mqtt_ffi.session_publish(session, "q/two", "two", 1, False, 3000)
      process.send(done, #("two", result))
      Nil
    })
  assert wait_until(fn() { list.length(mqtt_published(port)) == 2 }, 2000)
  let published2 = mqtt_published(port)
  let assert [_, second_pub] = published2
  let second_id = second_pub.4
  assert first_id != second_id
  assert process.receive(done, 80) == Error(Nil)
  mqtt_send_puback(port, first_id)
  let assert Ok(#("one", first_result)) = process.receive(done, 2000)
  assert is_ok(first_result)
  assert process.receive(done, 80) == Error(Nil)
  let _ =
    process.spawn_unlinked(fn() {
      let result =
        mqtt_ffi.session_publish(session, "q/three", "three", 1, False, 3000)
      process.send(done, #("three", result))
      Nil
    })
  assert wait_until(fn() { list.length(mqtt_published(port)) == 3 }, 2000)
  let assert [_, _, third_pub] = mqtt_published(port)
  let third_id = third_pub.4
  assert third_id != second_id
  mqtt_send_puback(port, second_id)
  let assert Ok(#("two", second_result)) = process.receive(done, 2000)
  assert is_ok(second_result)
  mqtt_send_puback(port, third_id)
  let assert Ok(#("three", third_result)) = process.receive(done, 2000)
  assert is_ok(third_result)
  let conns = mqtt_connections(port)
  let published_all = mqtt_published(port)
  mqtt_ffi.session_stop(session)
  mqtt_stop(port)
  assert conns == 1
  assert list.length(published_all) == 3
  let unique_ids = list.unique(list.map(published_all, fn(entry) { entry.4 }))
  assert list.length(unique_ids) == 3
}

pub fn mqtt_qos0_barrier_confirms_on_pingresp_test() {
  let port = mqtt_start_no_puback()
  let assert Ok(session) =
    mqtt_ffi.session_start(mqtt_broker(port), "", "", "", 60, process.self())
  let done = process.new_subject()
  let _ =
    process.spawn_unlinked(fn() {
      let result =
        mqtt_ffi.session_publish(session, "q0/a", "zero", 0, True, 2000)
      process.send(done, #("zero", result))
      Nil
    })
  assert wait_until(fn() { list.length(mqtt_published(port)) == 1 }, 2000)
  assert process.receive(done, 80) == Error(Nil)
  mqtt_send_raw(port, hex_to_bin("d000"))
  let assert Ok(#("zero", result)) = process.receive(done, 2000)
  let conns = mqtt_connections(port)
  let published = mqtt_published(port)
  mqtt_ffi.session_stop(session)
  mqtt_stop(port)
  assert is_ok(result)
  assert conns == 1
  assert published == [#("q0/a", "zero", 0, True, 0)]
}

pub fn mqtt_qos0_timeout_without_pingresp_test() {
  let port = mqtt_start_no_puback()
  let assert Ok(session) =
    mqtt_ffi.session_start(mqtt_broker(port), "", "", "", 60, process.self())
  let result = mqtt_ffi.session_publish(session, "q0/a", "zero", 0, False, 150)
  let published = mqtt_published(port)
  let conns = mqtt_connections(port)
  mqtt_ffi.session_stop(session)
  mqtt_stop(port)
  assert is_timeout(result)
  assert list.length(published) == 1
  assert conns == 1
}

pub fn mqtt_qos1_timeout_without_puback_test() {
  let port = mqtt_start_no_puback()
  let assert Ok(session) =
    mqtt_ffi.session_start(mqtt_broker(port), "", "", "", 60, process.self())
  let result = mqtt_ffi.session_publish(session, "q1/a", "one", 1, False, 150)
  let published = mqtt_published(port)
  let conns = mqtt_connections(port)
  mqtt_ffi.session_stop(session)
  mqtt_stop(port)
  assert is_timeout(result)
  assert list.length(published) == 1
  assert conns == 1
}

pub fn mqtt_keepalive_pingreqs_grow_without_reconnecting_test() {
  let port = mqtt_start()
  let assert Ok(session) =
    mqtt_ffi.session_start(mqtt_broker(port), "", "", "", 1, process.self())
  let assert Ok(Nil) =
    mqtt_ffi.session_publish(session, "keepalive/a", "one", 1, False, 2000)
  let before = mqtt_pingreqs(port)
  let pinged = wait_until(fn() { mqtt_pingreqs(port) > before }, 3000)
  let conns = mqtt_connections(port)
  let active = mqtt_active_connections(port)
  mqtt_ffi.session_stop(session)
  mqtt_stop(port)
  assert pinged
  assert conns == 1
  assert active == 1
}

pub fn mqtt_auth_error_is_permanent_and_rejects_qos2_test() {
  let port = mqtt_start_auth_error()
  let secret = "mqtt-session-secret-pass"
  let assert Ok(session) =
    mqtt_ffi.session_start(
      mqtt_broker(port),
      "alice",
      secret,
      "",
      60,
      process.self(),
    )
  let first = mqtt_ffi.session_publish(session, "t/a", "body", 1, False, 1000)
  let second = mqtt_ffi.session_publish(session, "t/a", "body", 1, False, 300)
  let qos2 = mqtt_ffi.session_publish(session, "t/a", "body", 2, False, 300)
  let conns = mqtt_connections(port)
  mqtt_ffi.session_stop(session)
  mqtt_stop(port)
  assert permanent_reason(first) == Some("connack: not authorized")
  assert permanent_reason(second) == Some("connack: not authorized")
  assert permanent_reason(qos2) == Some("QoS 2 is not supported")
  assert permanent_reason(first)
    |> option_map(fn(reason) { !string.contains(reason, secret) })
    |> option_unwrap(False)
  assert conns == 1
}

pub fn mqtt_reconnects_after_broker_drop_test() {
  let port = mqtt_start()
  let assert Ok(session) =
    mqtt_ffi.session_start(mqtt_broker(port), "", "", "", 60, process.self())
  let assert Ok(Nil) =
    mqtt_ffi.session_publish(session, "reconnect/pre", "0", 1, False, 2000)
  mqtt_drop_connections(port)
  assert wait_until(fn() { mqtt_active_connections(port) == 0 }, 2000)
  let gap_result =
    mqtt_ffi.session_publish(session, "reconnect/gap", "gap", 1, False, 1000)
  let recovered =
    wait_until(
      fn() {
        case
          mqtt_ffi.session_publish(
            session,
            "reconnect/after",
            "after",
            1,
            False,
            1000,
          )
        {
          Ok(Nil) -> True
          Error(_) -> False
        }
      },
      5000,
    )
  let conns = mqtt_connections(port)
  let active = mqtt_active_connections(port)
  let published = mqtt_published(port)
  let connects = mqtt_connects(port)
  mqtt_ffi.session_stop(session)
  mqtt_stop(port)
  assert retryable_reason(gap_result) != None
  assert recovered
  assert conns == 2
  assert active == 1
  assert list.length(connects) == 2
  // Generated client_id stays identical across reconnects.
  let client_ids = list.unique(list.map(connects, fn(entry) { entry.0 }))
  assert list.length(client_ids) == 1
  let assert [generated_id] = client_ids
  assert string.starts_with(generated_id, "vectum-dst-")
  assert list.any(published, fn(entry) {
    entry.0 == "reconnect/after" && entry.1 == "after"
  })
}

pub fn mqtt_session_queue_bounds_at_256_test() {
  let port = mqtt_start_silent()
  let assert Ok(session) =
    mqtt_ffi.session_start(mqtt_broker(port), "", "", "", 60, process.self())
  let done = process.new_subject()
  spawn_mqtt_queue_workers(session, 300, done)
  let filled =
    wait_until(fn() { mqtt_ffi.session_pending(session) == 256 }, 3000)
  let rejected = collect_mqtt_results(done, 44, [])
  let extra = mqtt_ffi.session_publish(session, "extra", "body", 1, False, 5000)
  mqtt_ffi.session_stop(session)
  let queued = collect_mqtt_results(done, 256, [])
  let dead = wait_until(fn() { mqtt_ffi.session_pending(session) == -1 }, 2000)
  let max_pending = mqtt_ffi.session_max_pending()
  mqtt_stop(port)
  assert filled
  assert max_pending == 256
  assert list.length(rejected) == 44
  assert list.all(rejected, fn(result) {
    retryable_reason(result) == Some("connection queue full")
  })
  assert retryable_reason(extra) == Some("connection queue full")
  assert list.length(queued) == 256
  assert list.all(queued, fn(result) {
    retryable_reason(result) == Some("connect: connection closed")
  })
  assert dead
}

fn run_nats_send_timeout_case() -> Nil {
  let port = nats_start_no_read_active()
  let assert Ok(session) =
    nats_ffi.session_start(nats_broker(port), "", "", "", process.self())
  assert wait_until(fn() { nats_handshakes(port) >= 1 }, 3000)
  process.sleep(50)
  let big = repeat_binary("x", 8_000_000)
  // The first large PUB fills the socket send queue but its single
  // gen_tcp:send returns ok; keep it pending so the next publish's send
  // actually blocks and must honor its own deadline.
  let pre_done = process.new_subject()
  let _ =
    process.spawn_unlinked(fn() {
      let result = nats_ffi.session_publish(session, "pre.fill", big, 5000)
      process.send(pre_done, result)
      Nil
    })
  assert wait_until(fn() { nats_ffi.session_pending(session) >= 1 }, 1000)
  let blocked_done = process.new_subject()
  let _ =
    process.spawn_unlinked(fn() {
      let result = nats_ffi.session_publish(session, "blocked.fill", big, 300)
      process.send(blocked_done, result)
      Nil
    })
  process.sleep(100)
  let concurrent =
    nats_ffi.session_publish(session, "small.subject", "ok", 1000)
  let assert Ok(blocked_result) = process.receive(blocked_done, 2000)
  let assert Ok(pre_result) = process.receive(pre_done, 2000)
  nats_ffi.session_stop(session)
  nats_stop(port)
  assert is_timeout(blocked_result)
  assert retryable_reason(pre_result) == Some("connect: timeout")
  assert retryable_reason(concurrent) != None
  Nil
}

pub fn nats_session_send_is_bounded_by_request_deadline_test() {
  run_nats_send_timeout_case()
}

fn run_mqtt_send_timeout_case(qos: Int) -> Nil {
  let port = mqtt_start_no_read()
  let assert Ok(session) =
    mqtt_ffi.session_start(mqtt_broker(port), "", "", "", 60, process.self())
  assert wait_until(fn() { mqtt_handshakes(port) >= 1 }, 3000)
  process.sleep(50)
  let big = repeat_binary("x", 8_000_000)
  case qos {
    0 -> {
      // QoS 0 sends PUBLISH followed by PINGREQ; the 8 MiB PUBLISH fills the
      // socket queue so the PINGREQ send blocks and must time out by the
      // publish deadline rather than wedging the session.
      let blocked_done = process.new_subject()
      let _ =
        process.spawn_unlinked(fn() {
          let result =
            mqtt_ffi.session_publish(
              session,
              "blocked/topic",
              big,
              0,
              False,
              300,
            )
          process.send(blocked_done, result)
          Nil
        })
      process.sleep(100)
      let concurrent =
        mqtt_ffi.session_publish(session, "small/topic", "ok", 0, False, 1000)
      let assert Ok(blocked_result) = process.receive(blocked_done, 2000)
      mqtt_ffi.session_stop(session)
      mqtt_stop(port)
      assert is_timeout(blocked_result)
      assert retryable_reason(concurrent) != None
      Nil
    }
    _ -> {
      // QoS 1 waits for PUBACK after the single PUBLISH send, so fill the
      // socket queue with a first pending PUBLISH and then verify the next
      // blocking PUBLISH send honors its deadline and aborts cleanly.
      let pre_done = process.new_subject()
      let _ =
        process.spawn_unlinked(fn() {
          let result =
            mqtt_ffi.session_publish(session, "pre/topic", big, 1, False, 5000)
          process.send(pre_done, result)
          Nil
        })
      assert wait_until(fn() { mqtt_ffi.session_pending(session) >= 1 }, 1000)
      let blocked_done = process.new_subject()
      let _ =
        process.spawn_unlinked(fn() {
          let result =
            mqtt_ffi.session_publish(
              session,
              "blocked/topic",
              big,
              1,
              False,
              300,
            )
          process.send(blocked_done, result)
          Nil
        })
      process.sleep(100)
      let concurrent =
        mqtt_ffi.session_publish(session, "small/topic", "ok", 1, False, 1000)
      let assert Ok(blocked_result) = process.receive(blocked_done, 2000)
      let assert Ok(pre_result) = process.receive(pre_done, 2000)
      mqtt_ffi.session_stop(session)
      mqtt_stop(port)
      assert is_timeout(blocked_result)
      assert retryable_reason(pre_result) == Some("connect: timeout")
      assert retryable_reason(concurrent) != None
      Nil
    }
  }
}

pub fn mqtt_session_qos1_send_is_bounded_by_request_deadline_test() {
  run_mqtt_send_timeout_case(1)
}

pub fn mqtt_session_qos0_send_is_bounded_by_request_deadline_test() {
  run_mqtt_send_timeout_case(0)
}

pub fn nats_session_invalid_utf8_server_err_reconnects_without_crash_test() {
  let port = nats_start()
  let assert Ok(session) =
    nats_ffi.session_start(nats_broker(port), "", "", "", process.self())
  let assert Ok(Nil) = nats_ffi.session_publish(session, "pre.err", "0", 2000)
  let bad = "-ERR 'bad " <> raw_bytes([0xff]) <> "'\r\n"
  let _ = nats_send_raw(port, bad)
  process.sleep(120)
  assert nats_ffi.session_pending(session) >= 0
  let recovered =
    wait_until(
      fn() {
        case nats_ffi.session_publish(session, "after.err", "1", 1000) {
          Ok(Nil) -> True
          Error(_) -> False
        }
      },
      5000,
    )
  let conns = nats_connections(port)
  nats_ffi.session_stop(session)
  nats_stop(port)
  assert recovered
  assert conns >= 2
}

pub fn session_huge_timeout_does_not_crash_test() {
  let nats_port = nats_start()
  let assert Ok(nats_session) =
    nats_ffi.session_start(nats_broker(nats_port), "", "", "", process.self())
  let nats_result =
    nats_ffi.session_publish(nats_session, "huge.timeout", "ok", 9_000_000_000)
  nats_ffi.session_stop(nats_session)
  nats_stop(nats_port)

  let mqtt_port = mqtt_start()
  let assert Ok(mqtt_session) =
    mqtt_ffi.session_start(
      mqtt_broker(mqtt_port),
      "",
      "",
      "",
      60,
      process.self(),
    )
  let mqtt_result =
    mqtt_ffi.session_publish(
      mqtt_session,
      "huge/timeout",
      "ok",
      1,
      False,
      9_000_000_000,
    )
  mqtt_ffi.session_stop(mqtt_session)
  mqtt_stop(mqtt_port)

  assert is_ok(nats_result)
  assert is_ok(mqtt_result)
}

pub fn timed_out_session_publish_leaves_no_stale_replies_in_mailbox_test() {
  let port = nats_start_no_pong()
  let assert Ok(session) =
    nats_ffi.session_start(nats_broker(port), "", "", "", process.self())
  list.each([1, 2, 3, 4, 5], fn(_i) {
    let result = nats_ffi.session_publish(session, "timeout.a", "x", 15)
    assert case result {
      Error(publish_error.Timeout) -> True
      _ -> False
    }
  })
  process.sleep(80)
  let after_nats = mailbox_len(process.self())
  nats_ffi.session_stop(session)
  nats_stop(port)

  let mqtt_port = mqtt_start_no_puback()
  list.each([1, 2, 3, 4, 5], fn(_i) {
    let assert Ok(mqtt_session) =
      mqtt_ffi.session_start(
        mqtt_broker(mqtt_port),
        "",
        "",
        "",
        60,
        process.self(),
      )
    let result =
      mqtt_ffi.session_publish(mqtt_session, "timeout/a", "x", 1, False, 15)
    assert case result {
      Error(publish_error.Timeout) -> True
      _ -> False
    }
    process.sleep(30)
    mqtt_ffi.session_stop(mqtt_session)
  })
  process.sleep(50)
  let after_mqtt = mailbox_len(process.self())
  mqtt_stop(mqtt_port)
  assert after_nats == 0
  assert after_mqtt == 0
}
