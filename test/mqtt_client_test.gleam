import gleam/erlang/process
import gleam/int
import gleam/list
import gleam/string
import vectum/mqtt_ffi
import vectum/publish_error
import vectum/source_error

@external(erlang, "mqtt_ffi", "start")
fn server_start() -> Int

@external(erlang, "mqtt_ffi", "start_on")
fn server_start_on(port: Int) -> Int

@external(erlang, "mqtt_ffi", "start_auth_error")
fn server_start_auth_error() -> Int

@external(erlang, "mqtt_ffi", "start_silent")
fn server_start_silent() -> Int

@external(erlang, "mqtt_ffi", "start_no_puback")
fn server_start_no_puback() -> Int

@external(erlang, "mqtt_ffi", "start_connack_code")
fn server_start_connack_code(code: Int) -> Int

@external(erlang, "mqtt_ffi", "start_publish_before_suback")
fn server_start_publish_before_suback(
  topic: String,
  payload: String,
  qos: Int,
) -> Int

@external(erlang, "mqtt_ffi", "start_publish_before_suback_frames")
fn server_start_publish_before_suback_frames(
  frames: List(#(String, String, Int)),
) -> Int

@external(erlang, "mqtt_ffi", "stop")
fn server_stop(port: Int) -> Nil

@external(erlang, "mqtt_ffi", "publish_qos")
fn server_publish_qos(
  port: Int,
  topic: String,
  payload: String,
  qos: Int,
  retain: Bool,
) -> Nil

@external(erlang, "mqtt_ffi", "publish_fragmented")
fn server_publish_fragmented(
  port: Int,
  topic: String,
  payload: String,
  qos: Int,
  retain: Bool,
  split_at: Int,
) -> Nil

@external(erlang, "mqtt_ffi", "publish_coalesced")
fn server_publish_coalesced(
  port: Int,
  topic1: String,
  payload1: String,
  topic2: String,
  payload2: String,
  qos: Int,
  retain: Bool,
) -> Nil

@external(erlang, "mqtt_ffi", "send_raw")
fn server_send_raw(port: Int, bin: BitArray) -> Nil

@external(erlang, "mqtt_ffi", "drop_connections")
fn server_drop_connections(port: Int) -> Nil

@external(erlang, "mqtt_ffi", "connections")
fn server_connections(port: Int) -> Int

@external(erlang, "mqtt_ffi", "active_connections")
fn server_active_connections(port: Int) -> Int

@external(erlang, "mqtt_ffi", "connects")
fn server_connects(port: Int) -> List(#(String, String, String, Int, Bool))

@external(erlang, "mqtt_ffi", "subscribes")
fn server_subscribes(port: Int) -> List(#(Int, String, Int))

@external(erlang, "mqtt_ffi", "published")
fn server_published(port: Int) -> List(#(String, String, Int, Bool, Int))

@external(erlang, "mqtt_ffi", "pubacks")
fn server_pubacks(port: Int) -> List(Int)

@external(erlang, "mqtt_ffi", "clear_pubacks")
fn server_clear_pubacks(port: Int) -> Nil

@external(erlang, "mqtt_ffi", "pingreqs")
fn server_pingreqs(port: Int) -> Int

@external(erlang, "mqtt_test_ffi", "encode_rl_hex")
fn encode_rl_hex(n: Int) -> String

@external(erlang, "mqtt_test_ffi", "decode_rl_hex")
fn decode_rl_hex(hex: String) -> #(String, Int, String)

@external(erlang, "mqtt_test_ffi", "encode_publish_hex")
fn encode_publish_hex(
  topic: String,
  payload: String,
  qos: Int,
  retain: Bool,
  packet_id: Int,
  dup: Bool,
) -> String

@external(erlang, "mqtt_test_ffi", "decode_packet_hex")
fn decode_packet_hex(hex: String) -> #(String, Int, Int, String, String)

@external(erlang, "mqtt_test_ffi", "hex_to_bin")
fn hex_to_bin(hex: String) -> BitArray

@external(erlang, "mqtt_test_ffi", "receive_event")
fn receive_event_erlang(
  wanted: String,
  timeout_ms: Int,
) -> #(String, String, String, Int, Int, Int, Int, Int)

@external(erlang, "mqtt_test_ffi", "flush_events")
fn flush_events() -> Nil

fn broker(port: Int) -> String {
  "mqtt://127.0.0.1:" <> int.to_string(port)
}

fn publish_mqtt_periodically(
  port: Int,
  stop: process.Subject(Int),
  seq: Int,
) -> Nil {
  server_publish_qos(port, "sensors/tick", "m-" <> int.to_string(seq), 0, False)
  case process.receive(stop, 100) {
    Ok(_) -> Nil
    Error(_) -> publish_mqtt_periodically(port, stop, seq + 1)
  }
}

pub fn source_accepts_publish_before_suback_and_acks_qos1_test() {
  flush_events()
  let port = server_start_publish_before_suback("sensors/pre", "{\"v\":1}", 1)
  let assert Ok(pid) =
    mqtt_ffi.source_start(
      broker(port),
      "",
      "",
      "",
      "sensors/#",
      1,
      60,
      1024,
      process.self(),
    )
  let assert #("connected", _broker, _, _, _, _, _, _) =
    receive_event_erlang("connected", 3000)
  let assert #("message", topic, payload, qos, retain, packet_id, size, gen) =
    receive_event_erlang("message", 3000)
  assert topic == "sensors/pre"
  assert payload == "{\"v\":1}"
  assert qos == 1
  assert retain == 0
  assert packet_id == 1
  assert size == string.byte_size(payload)
  assert gen > 0
  assert server_connections(port) == 1
  assert server_active_connections(port) == 1
  assert server_pubacks(port) == []

  mqtt_ffi.source_ack(pid, gen, packet_id)
  assert wait_until(fn() { server_pubacks(port) == [1] }, 2000)
  assert server_connections(port) == 1
  mqtt_ffi.source_close(pid)
  assert wait_until(fn() { server_active_connections(port) == 0 }, 2000)
  server_stop(port)
  flush_events()
}

pub fn source_accepts_multiple_publishes_before_suback_test() {
  flush_events()
  let port =
    server_start_publish_before_suback_frames([
      #("sensors/pre", "m-1", 0),
      #("sensors/pre", "m-2", 0),
      #("sensors/pre", "m-3", 0),
    ])
  let assert Ok(pid) =
    mqtt_ffi.source_start(
      broker(port),
      "",
      "",
      "",
      "sensors/#",
      0,
      60,
      1024,
      process.self(),
    )
  let assert #("connected", _broker, _, _, _, _, _, _) =
    receive_event_erlang("connected", 3000)
  list.each(["m-1", "m-2", "m-3"], fn(expected) {
    let assert #("message", topic, payload, qos, retain, packet_id, size, gen) =
      receive_event_erlang("message", 3000)
    assert topic == "sensors/pre"
    assert payload == expected
    assert qos == 0
    assert retain == 0
    assert packet_id == 0
    assert size == string.byte_size(expected)
    assert gen > 0
  })
  assert server_connections(port) == 1
  assert server_active_connections(port) == 1
  assert server_pubacks(port) == []

  mqtt_ffi.source_close(pid)
  assert wait_until(fn() { server_active_connections(port) == 0 }, 2000)
  server_stop(port)
  flush_events()
}

pub fn source_rejects_pre_suback_publish_buffer_over_byte_cap_test() {
  flush_events()
  let large = repeat_binary("x", 40_000)
  let port =
    server_start_publish_before_suback_frames([
      #("sensors/pre", large, 0),
      #("sensors/pre", large, 0),
    ])
  let assert Ok(pid) =
    mqtt_ffi.source_start(
      broker(port),
      "",
      "",
      "",
      "sensors/#",
      0,
      60,
      1024,
      process.self(),
    )
  let assert #("error", reason, _, _, _, _, _, _) =
    receive_event_erlang("error", 3000)
  assert string.starts_with(reason, "protocol: ")
  assert string.contains(reason, "pre-SUBACK")

  mqtt_ffi.source_close(pid)
  assert wait_until(fn() { !mqtt_ffi.source_is_alive(pid) }, 2000)
  server_stop(port)
  flush_events()
}

pub fn source_rejects_too_many_pre_suback_publishes_test() {
  flush_events()
  let frames =
    list.map(int_range(1, 1025), fn(n) {
      #("sensors/pre", "m-" <> int.to_string(n), 0)
    })
  let port = server_start_publish_before_suback_frames(frames)
  let assert Ok(pid) =
    mqtt_ffi.source_start(
      broker(port),
      "",
      "",
      "",
      "sensors/#",
      0,
      60,
      1024,
      process.self(),
    )
  let assert #("error", reason, _, _, _, _, _, _) =
    receive_event_erlang("error", 3000)
  assert string.starts_with(reason, "protocol: ")
  assert string.contains(reason, "pre-SUBACK")

  mqtt_ffi.source_close(pid)
  assert wait_until(fn() { !mqtt_ffi.source_is_alive(pid) }, 2000)
  server_stop(port)
  flush_events()
}

pub fn source_rejects_malformed_pre_suback_publish_test() {
  flush_events()
  let port = server_start_publish_before_suback("sensors/pre", "{}", 2)
  let assert Ok(pid) =
    mqtt_ffi.source_start(
      broker(port),
      "",
      "",
      "",
      "sensors/#",
      1,
      60,
      1024,
      process.self(),
    )
  let assert #("error", reason, _, _, _, _, _, _) =
    receive_event_erlang("error", 3000)
  assert string.contains(reason, "QoS 2 is not supported")
  assert wait_until(
    fn() { mqtt_ffi.source_is_alive(pid) && server_connections(port) >= 2 },
    3000,
  )
  mqtt_ffi.source_close(pid)
  assert wait_until(fn() { server_active_connections(port) == 0 }, 2000)
  server_stop(port)
  flush_events()
}

pub fn source_keepalive_pings_under_continuous_traffic_test() {
  flush_events()
  let port = server_start()
  let assert Ok(pid) =
    mqtt_ffi.source_start(
      broker(port),
      "",
      "",
      "",
      "sensors/#",
      0,
      1,
      1024,
      process.self(),
    )
  assert wait_until(
    fn() {
      server_active_connections(port) == 1
      && list.length(server_subscribes(port)) == 1
    },
    3000,
  )
  let assert #("connected", _broker, _, _, _, _, _, _) =
    receive_event_erlang("connected", 3000)
  let ready = process.new_subject()
  let _ =
    process.spawn(fn() {
      let stop = process.new_subject()
      process.send(ready, stop)
      publish_mqtt_periodically(port, stop, 0)
    })
  let assert Ok(stop) = process.receive(ready, 1000)
  let pinged = wait_until(fn() { server_pingreqs(port) >= 2 }, 3500)
  let conns = server_connections(port)
  let active = server_active_connections(port)
  process.send(stop, 1)
  assert pinged
  assert conns == 1
  assert active == 1
  assert mqtt_ffi.source_is_alive(pid)
  mqtt_ffi.source_close(pid)
  assert wait_until(fn() { server_active_connections(port) == 0 }, 2000)
  server_stop(port)
  flush_events()
}

pub fn oversized_utf8_fields_rejected_before_wire_test() {
  flush_events()
  let big = repeat_binary("x", 65_536)
  let port = server_start()
  assert mqtt_ffi.publish(
      broker(port),
      big,
      "",
      "",
      "out/events",
      "{}",
      0,
      False,
      60,
      1000,
    )
    == Error(publish_error.Retryable("invalid arguments"))
  assert mqtt_ffi.source_start(
      broker(port),
      "",
      "",
      "",
      big,
      0,
      60,
      1024,
      process.self(),
    )
    == Error(source_error.InvalidArguments)
  assert mqtt_ffi.session_start(broker(port), "", big, "", 60, process.self())
    == Error("invalid arguments")
  let assert Ok(session) =
    mqtt_ffi.session_start(broker(port), "", "", "", 60, process.self())
  assert wait_until(fn() { server_connections(port) == 1 }, 2000)
  assert mqtt_ffi.session_publish(session, big, "{}", 0, False, 1000)
    == Error(publish_error.Retryable("invalid arguments"))
  mqtt_ffi.session_stop(session)
  assert server_connections(port) == 1
  server_stop(port)
  flush_events()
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

pub fn packet_encoding_decoding_test() {
  assert encode_rl_hex(0) == "00"
  assert encode_rl_hex(127) == "7f"
  assert encode_rl_hex(128) == "8001"
  assert encode_rl_hex(16_383) == "ff7f"
  assert encode_rl_hex(16_384) == "808001"
  assert encode_rl_hex(2_097_151) == "ffff7f"
  assert encode_rl_hex(268_435_455) == "ffffff7f"

  assert decode_rl_hex("00") == #("ok", 0, "")
  assert decode_rl_hex("7f") == #("ok", 127, "")
  assert decode_rl_hex("8001ff") == #("ok", 128, "ff")
  assert decode_rl_hex("808001aa") == #("ok", 16_384, "aa")
  assert decode_rl_hex("80") == #("incomplete", 0, "")
  assert decode_rl_hex("8080") == #("incomplete", 0, "")
  assert decode_rl_hex("ffffff7f") == #("ok", 268_435_455, "")
  assert decode_rl_hex("ffffffff") == #("malformed", 0, "")
  assert decode_rl_hex("ffffffff00") == #("malformed", 0, "")

  let qos1_retain = encode_publish_hex("out/events", "hi", 1, True, 7, False)
  assert qos1_retain
    == "3310" <> "000a" <> "6f75742f6576656e7473" <> "0007" <> "6869"
  assert encode_publish_hex("a", "x", 0, False, 0, False) == "300400016178"

  // decode_packet: full frame, partial frame, coalesced frames, malformed.
  let qos0 = encode_publish_hex("a", "x", 0, False, 0, False)
  assert decode_packet_hex(qos1_retain)
    == #("ok", 3, 3, "000a6f75742f6576656e747300076869", "")
  assert decode_packet_hex(qos1_retain <> qos0)
    == #("ok", 3, 3, "000a6f75742f6576656e747300076869", qos0)
  assert decode_packet_hex("33") == #("more", 0, 0, "", "")
  assert decode_packet_hex("") == #("more", 0, 0, "", "")
  assert decode_packet_hex("3310000a6f") == #("more", 0, 0, "", "")
  assert decode_packet_hex("30ffffffff") == #("error", 0, 0, "", "")
}

pub fn publish_qos0_confirms_via_ping_and_captures_test() {
  let port = server_start()
  let assert Ok(Nil) =
    mqtt_ffi.publish(
      broker(port),
      "alice",
      "secret-pass",
      "",
      "out/events",
      "{\"ok\":true}",
      0,
      False,
      60,
      3000,
    )
  assert server_published(port)
    == [#("out/events", "{\"ok\":true}", 0, False, 0)]
  let assert [connect] = server_connects(port)
  let #(client_id, username, password, keepalive, clean) = connect
  assert string.starts_with(client_id, "vectum-dst-")
  assert username == "alice"
  assert password == "secret-pass"
  assert keepalive == 60
  assert clean
  server_stop(port)
}

pub fn publish_qos1_waits_for_puback_and_honors_retain_test() {
  let port = server_start()
  let assert Ok(Nil) =
    mqtt_ffi.publish(
      broker(port),
      "",
      "",
      "my-client",
      "out/events",
      "hi",
      1,
      True,
      30,
      3000,
    )
  assert server_published(port) == [#("out/events", "hi", 1, True, 1)]
  let assert [#(client_id, username, password, keepalive, clean)] =
    server_connects(port)
  assert client_id == "my-client"
  assert username == ""
  assert password == ""
  assert keepalive == 30
  assert clean
  assert wait_until(fn() { server_active_connections(port) == 0 }, 2000)
  server_stop(port)
}

pub fn publish_connect_failure_timeout_and_no_puback_test() {
  let dead_port = server_start()
  server_stop(dead_port)
  let assert Error(publish_error.Retryable(reason)) =
    mqtt_ffi.publish(
      broker(dead_port),
      "alice",
      "connect-secret",
      "",
      "out/events",
      "{}",
      0,
      False,
      60,
      1000,
    )
  assert string.starts_with(reason, "connect: ")
  assert !string.contains(reason, "connect-secret")

  let silent_port = server_start_silent()
  assert mqtt_ffi.publish(
      broker(silent_port),
      "",
      "",
      "",
      "out/events",
      "{}",
      0,
      False,
      60,
      150,
    )
    == Error(publish_error.Timeout)
  server_stop(silent_port)

  let no_ack_port = server_start_no_puback()
  assert mqtt_ffi.publish(
      broker(no_ack_port),
      "",
      "",
      "",
      "out/events",
      "{}",
      1,
      False,
      60,
      200,
    )
    == Error(publish_error.Timeout)
  assert mqtt_ffi.publish(
      broker(no_ack_port),
      "",
      "",
      "",
      "out/events",
      "{}",
      0,
      False,
      60,
      200,
    )
    == Error(publish_error.Timeout)
  // no_puback broker に PUBLISH 自体は届いている。
  assert list.length(server_published(no_ack_port)) == 2
  server_stop(no_ack_port)
}

pub fn publish_auth_error_is_permanent_without_secret_test() {
  let port = server_start_auth_error()
  let result =
    mqtt_ffi.publish(
      broker(port),
      "alice",
      "auth-secret-password",
      "",
      "out/events",
      "{}",
      1,
      False,
      60,
      1000,
    )
  server_stop(port)
  let assert Error(publish_error.Permanent(reason)) = result
  assert string.contains(reason, "not authorized")
  assert !string.contains(reason, "permanent:")
  assert !string.contains(reason, "auth-secret-password")
}

pub fn publish_rejects_qos2_and_invalid_qos_permanently_test() {
  assert mqtt_ffi.publish(
      "mqtt://127.0.0.1:1883",
      "alice",
      "secret",
      "",
      "out/events",
      "{}",
      2,
      False,
      60,
      1000,
    )
    == Error(publish_error.Permanent("QoS 2 is not supported"))
  assert mqtt_ffi.publish(
      "mqtt://127.0.0.1:1883",
      "alice",
      "secret",
      "",
      "out/events",
      "{}",
      3,
      False,
      60,
      1000,
    )
    == Error(publish_error.Permanent("invalid QoS"))
  assert mqtt_ffi.publish(
      "mqtt://127.0.0.1:1883",
      "alice",
      "secret",
      "",
      "out/events",
      "{}",
      -1,
      False,
      60,
      1000,
    )
    == Error(publish_error.Permanent("invalid QoS"))
}

pub fn source_connects_subscribes_and_acks_qos1_after_source_ack_test() {
  flush_events()
  let port = server_start()
  let assert Ok(pid) =
    mqtt_ffi.source_start(
      broker(port),
      "user1",
      "pass1",
      "",
      "sensors/+/temp",
      1,
      30,
      1024,
      process.self(),
    )
  assert wait_until(
    fn() {
      server_active_connections(port) == 1
      && server_subscribes(port) == [#(1, "sensors/+/temp", 1)]
    },
    3000,
  )
  let assert [#(client_id, username, password, keepalive, clean)] =
    server_connects(port)
  assert string.starts_with(client_id, "vectum-src-")
  assert username == "user1"
  assert password == "pass1"
  assert keepalive == 30
  assert clean

  server_publish_qos(port, "sensors/room1/temp", "{\"v\":1}", 1, True)
  let assert #("message", topic, payload, qos, retain_int, packet_id, size, gen) =
    receive_event_erlang("message", 3000)
  assert topic == "sensors/room1/temp"
  assert payload == "{\"v\":1}"
  assert qos == 1
  assert retain_int == 1
  assert packet_id == 1
  assert size == string.byte_size(payload)
  assert gen > 0
  assert server_pubacks(port) == []

  mqtt_ffi.source_ack(pid, gen, packet_id)
  assert wait_until(fn() { server_pubacks(port) == [1] }, 2000)

  // QoS 0 は ack 不要。
  server_publish_qos(port, "sensors/room1/temp", "{}", 0, False)
  let assert #("message", _t2, _p2, qos2, retain2, packet_id2, _s2, _g2) =
    receive_event_erlang("message", 3000)
  assert qos2 == 0
  assert retain2 == 0
  assert packet_id2 == 0
  process.sleep(100)
  assert server_pubacks(port) == [1]

  // 世代が異なる ack は無視される。
  server_publish_qos(port, "sensors/room1/temp", "{\"v\":2}", 1, False)
  let assert #("message", _t3, _p3, _q3, _r3, packet_id3, _s3, gen3) =
    receive_event_erlang("message", 3000)
  assert packet_id3 == 2
  assert gen3 == gen
  mqtt_ffi.source_ack(pid, gen3 + 1, packet_id3)
  process.sleep(120)
  assert server_pubacks(port) == [1]
  mqtt_ffi.source_ack(pid, gen3, packet_id3)
  assert wait_until(fn() { server_pubacks(port) == [1, 2] }, 2000)

  mqtt_ffi.source_close(pid)
  assert wait_until(fn() { server_active_connections(port) == 0 }, 2000)
  server_stop(port)
}

pub fn source_auth_failure_reports_permanent_and_reconnects_test() {
  flush_events()
  let port = server_start_auth_error()
  let assert Ok(pid) =
    mqtt_ffi.source_start(
      broker(port),
      "alice",
      "source-secret",
      "",
      "sensors/#",
      0,
      30,
      1024,
      process.self(),
    )
  let assert #("reconnecting", reason, _a, _b, _c, _d, backoff, _f) =
    receive_event_erlang("reconnecting", 3000)
  assert string.contains(reason, "permanent: ")
  assert string.contains(reason, "not authorized")
  assert !string.contains(reason, "source-secret")
  assert backoff == 1000
  mqtt_ffi.source_close(pid)
  server_stop(port)
}

pub fn source_waits_for_broker_starts_later_and_resubscribes_after_drop_test() {
  flush_events()
  let port = server_start()
  server_stop(port)
  let assert Ok(pid) =
    mqtt_ffi.source_start(
      broker(port),
      "",
      "",
      "late-client",
      "sensors/#",
      0,
      30,
      1024,
      process.self(),
    )
  let assert #("reconnecting", reason, _a, _b, _c, _d, _e, _f) =
    receive_event_erlang("reconnecting", 3000)
  assert string.contains(reason, "connect:")
  assert server_start_on(port) == port
  assert wait_until(
    fn() {
      server_active_connections(port) == 1
      && server_subscribes(port) == [#(1, "sensors/#", 0)]
    },
    4000,
  )

  let _ = server_drop_connections(port)
  assert wait_until(
    fn() {
      server_connections(port) >= 2
      && server_active_connections(port) == 1
      && list.length(server_subscribes(port)) >= 2
    },
    4000,
  )
  server_publish_qos(port, "sensors/after", "{\"ok\":true}", 0, False)
  let assert #("message", topic, payload, _qos, _retain, _pid, _size, _gen) =
    receive_event_erlang("message", 3000)
  assert topic == "sensors/after"
  assert payload == "{\"ok\":true}"
  mqtt_ffi.source_close(pid)
  assert wait_until(fn() { server_active_connections(port) == 0 }, 2000)
  server_stop(port)
}

pub fn source_keepalive_ping_test() {
  flush_events()
  let port = server_start()
  let assert Ok(pid) =
    mqtt_ffi.source_start(
      broker(port),
      "",
      "",
      "",
      "sensors/#",
      0,
      1,
      1024,
      process.self(),
    )
  assert wait_until(fn() { server_active_connections(port) == 1 }, 3000)
  assert wait_until(fn() { server_pingreqs(port) >= 1 }, 3000)
  process.sleep(150)
  assert server_active_connections(port) == 1
  mqtt_ffi.source_close(pid)
  assert wait_until(fn() { server_active_connections(port) == 0 }, 2000)
  server_stop(port)
}

pub fn source_size_limit_discards_oversize_without_ack_then_resumes_test() {
  flush_events()
  let port = server_start()
  let max_bytes = 8
  let assert Ok(pid) =
    mqtt_ffi.source_start(
      broker(port),
      "",
      "",
      "",
      "sensors/#",
      1,
      30,
      max_bytes,
      process.self(),
    )
  assert wait_until(
    fn() {
      server_active_connections(port) == 1
      && list.length(server_subscribes(port)) == 1
    },
    3000,
  )
  server_clear_pubacks(port)
  let big = string.join(list.repeat("0123456789", 7000), "")
  assert string.byte_size(big) == 70_000
  server_publish_qos(port, "sensors/big", big, 1, False)
  let assert #(
    "message_too_large",
    topic,
    _payload,
    qos,
    _retain,
    packet_id,
    size,
    gen,
  ) = receive_event_erlang("message_too_large", 4000)
  assert topic == "sensors/big"
  assert qos == 1
  assert packet_id == 1
  assert size == 70_000
  assert gen > 0
  assert server_pubacks(port) == []
  mqtt_ffi.source_ack(pid, gen, packet_id)
  assert wait_until(fn() { server_pubacks(port) == [1] }, 2000)

  server_publish_qos(port, "sensors/small", "{}", 0, False)
  let assert #("message", topic2, payload2, qos2, _ret, _pid2, _size2, _gen2) =
    receive_event_erlang("message", 3000)
  assert topic2 == "sensors/small"
  assert payload2 == "{}"
  assert qos2 == 0
  mqtt_ffi.source_close(pid)
  assert wait_until(fn() { server_active_connections(port) == 0 }, 2000)
  server_stop(port)
}

pub fn source_closes_connection_when_owner_dies_test() {
  let port = server_start()
  let ready = process.new_subject()
  let owner =
    process.spawn_unlinked(fn() {
      let assert Ok(pid) =
        mqtt_ffi.source_start(
          broker(port),
          "",
          "",
          "",
          "sensors/#",
          0,
          30,
          1024,
          process.self(),
        )
      process.send(ready, pid)
      process.sleep(60_000)
      Nil
    })
  let assert Ok(source_pid) = process.receive(ready, 3000)
  assert wait_until(fn() { server_active_connections(port) == 1 }, 3000)
  process.kill(owner)
  assert wait_until(
    fn() {
      !mqtt_ffi.source_is_alive(source_pid)
      && server_active_connections(port) == 0
    },
    3000,
  )
  server_stop(port)
}

pub fn source_handles_fragmented_coalesced_frames_and_qos2_disconnect_test() {
  flush_events()
  let port = server_start()
  let assert Ok(pid) =
    mqtt_ffi.source_start(
      broker(port),
      "",
      "",
      "",
      "sensors/#",
      1,
      30,
      1024,
      process.self(),
    )
  assert wait_until(
    fn() {
      server_active_connections(port) == 1
      && list.length(server_subscribes(port)) == 1
    },
    3000,
  )
  server_publish_fragmented(port, "sensors/frag", "{\"n\":1}", 0, False, 7)
  let assert #("message", t1, p1, _q1, _r1, _id1, _s1, _g1) =
    receive_event_erlang("message", 3000)
  assert t1 == "sensors/frag"
  assert p1 == "{\"n\":1}"

  server_publish_coalesced(
    port,
    "sensors/one",
    "{\"n\":2}",
    "sensors/two",
    "{\"n\":3}",
    0,
    False,
  )
  let assert #("message", t2, p2, _q2, _r2, _id2, _s2, _g2) =
    receive_event_erlang("message", 3000)
  let assert #("message", t3, p3, _q3, _r3, _id3, _s3, _g3) =
    receive_event_erlang("message", 3000)
  assert t2 == "sensors/one"
  assert p2 == "{\"n\":2}"
  assert t3 == "sensors/two"
  assert p3 == "{\"n\":3}"

  // QoS 2 の PUBLISH は out of scope。プロトコルエラーで切断・再接続する。
  let qos2_frame = encode_publish_hex("sensors/qos2", "{}", 2, False, 99, False)
  server_send_raw(port, hex_to_bin(qos2_frame))
  let assert #("error", reason, _a, _b, _c, _d, _e, _f) =
    receive_event_erlang("error", 3000)
  assert string.contains(reason, "QoS 2 is not supported")
  assert wait_until(
    fn() {
      server_connections(port) >= 2
      && server_active_connections(port) == 1
      && list.length(server_subscribes(port)) >= 2
    },
    4000,
  )
  mqtt_ffi.source_close(pid)
  assert wait_until(fn() { server_active_connections(port) == 0 }, 2000)
  server_stop(port)
}

pub fn publish_connack_error_codes_test() {
  let cases = [
    #(1, publish_error.Retryable("connack: unacceptable protocol version")),
    #(3, publish_error.Retryable("connack: server unavailable")),
    #(4, publish_error.Permanent("connack: bad username or password")),
    #(6, publish_error.Retryable("connack: return code 6")),
  ]
  list.each(cases, fn(entry) {
    let port = server_start_connack_code(entry.0)
    let result =
      mqtt_ffi.publish(
        broker(port),
        "alice",
        "connack-secret-pass",
        "",
        "out/events",
        "{}",
        0,
        False,
        60,
        1000,
      )
    server_stop(port)
    assert result == Error(entry.1)
    case result {
      Error(publish_error.Permanent(reason)) -> {
        // Only code 4 is a permanent auth failure; the rest stay retryable.
        assert entry.0 == 4
        assert !string.contains(reason, "permanent:")
        assert !string.contains(reason, "connack-secret-pass")
      }
      Error(publish_error.Retryable(_)) -> {
        assert entry.0 != 4
      }
      Error(publish_error.Timeout) | Ok(_) -> panic as "unexpected result"
    }
  })
}

@external(erlang, "vectum_mqtt_ffi", "publish")
fn raw_publish(
  broker: Int,
  username: Int,
  password: Int,
  client_id: Int,
  topic: Int,
  payload: Int,
  qos: Int,
  retain: Int,
  keepalive: Int,
  timeout_ms: Int,
) -> Result(Nil, publish_error.PublishError)

pub fn publish_invalid_arguments_returns_retryable_test() {
  assert raw_publish(1, 2, 3, 4, 5, 6, 7, 8, 9, 10)
    == Error(publish_error.Retryable("invalid arguments"))
}

pub fn source_invalid_utf8_payload_qos3_and_oversized_frame_test() {
  flush_events()
  let port = server_start()
  let assert Ok(pid) =
    mqtt_ffi.source_start(
      broker(port),
      "",
      "",
      "",
      "sensors/#",
      1,
      30,
      1024,
      process.self(),
    )
  assert wait_until(
    fn() {
      server_active_connections(port) == 1
      && list.length(server_subscribes(port)) == 1
    },
    3000,
  )

  // QoS 1 PUBLISH with valid topic and non-UTF-8 payload: reported as
  // message_invalid, QoS1 is still acked, and the connection stays usable.
  server_send_raw(port, hex_to_bin("320e000973656e736f72732f780007ff"))
  let assert #(
    "message_invalid",
    topic,
    reason,
    qos,
    retain,
    packet_id,
    size,
    gen,
  ) = receive_event_erlang("message_invalid", 3000)
  assert topic == "sensors/x"
  assert reason == "invalid utf8"
  assert qos == 1
  assert retain == 0
  assert packet_id == 7
  assert size == 1
  assert gen > 0
  mqtt_ffi.source_ack(pid, gen, packet_id)
  assert wait_until(fn() { server_pubacks(port) == [7] }, 2000)
  server_clear_pubacks(port)

  server_publish_qos(port, "sensors/ok", "{}", 1, False)
  let assert #("message", topic2, payload2, qos2, _ret2, pid2, _size2, gen2) =
    receive_event_erlang("message", 3000)
  assert topic2 == "sensors/ok"
  assert payload2 == "{}"
  assert qos2 == 1
  mqtt_ffi.source_ack(pid, gen2, pid2)
  assert wait_until(fn() { server_pubacks(port) == [1] }, 2000)
  server_clear_pubacks(port)

  // Reserved QoS 3 is rejected as a protocol error and reconnects.
  let qos3_frame = encode_publish_hex("sensors/qos3", "{}", 3, False, 9, False)
  server_send_raw(port, hex_to_bin(qos3_frame))
  let assert #("error", reason3, _a1, _b1, _c1, _d1, _e1, _f1) =
    receive_event_erlang("error", 3000)
  assert string.contains(reason3, "invalid QoS 3")
  assert wait_until(
    fn() {
      server_connections(port) >= 2
      && server_active_connections(port) == 1
      && list.length(server_subscribes(port)) >= 2
    },
    4000,
  )

  // Oversized non-PUBLISH frame (PINGRESP with max remaining length) is
  // rejected without waiting for a body, and reconnects.
  server_send_raw(port, hex_to_bin("d0ffffff7f"))
  let assert #("error", reason4, _a2, _b2, _c2, _d2, _e2, _f2) =
    receive_event_erlang("error", 3000)
  assert string.contains(reason4, "frame too large")
  assert wait_until(
    fn() {
      server_connections(port) >= 3
      && server_active_connections(port) == 1
      && list.length(server_subscribes(port)) >= 3
    },
    5000,
  )
  mqtt_ffi.source_close(pid)
  assert wait_until(fn() { server_active_connections(port) == 0 }, 2000)
  server_stop(port)
}

pub fn ffi_rejects_broker_urls_config_rejects_test() {
  let invalid_urls = [
    "mqtt://secret-user:secret-pass@127.0.0.1:1883",
    "mqtt://127.0.0.1:1883/path",
    "mqtt://127.0.0.1:1883?x=1",
    "mqtt://127.0.0.1:1883#frag",
    "mqtt://",
    "mqtt://127.0.0.1:1883 bad",
  ]
  list.each(invalid_urls, fn(bad) {
    assert mqtt_ffi.publish(
        bad,
        "",
        "",
        "",
        "out/events",
        "{}",
        0,
        False,
        60,
        100,
      )
      == Error(publish_error.Retryable("invalid broker url"))
    assert mqtt_ffi.source_start(
        bad,
        "",
        "",
        "",
        "sensors/#",
        0,
        30,
        1024,
        process.self(),
      )
      == Error(source_error.InvalidBrokerUrl)
  })

  assert mqtt_ffi.publish(
      "mqtt://127.0.0.1:0",
      "",
      "",
      "",
      "out/events",
      "{}",
      0,
      False,
      60,
      100,
    )
    == Error(publish_error.Retryable("invalid broker port"))
  assert mqtt_ffi.publish(
      "mqtt://127.0.0.1:70000",
      "",
      "",
      "",
      "out/events",
      "{}",
      0,
      False,
      60,
      100,
    )
    == Error(publish_error.Retryable("invalid broker port"))
  assert mqtt_ffi.publish(
      "ftp://127.0.0.1:1883",
      "",
      "",
      "",
      "out/events",
      "{}",
      0,
      False,
      60,
      100,
    )
    == Error(publish_error.Retryable("unsupported broker scheme"))
  assert mqtt_ffi.source_start(
      "mqtt://127.0.0.1:0",
      "",
      "",
      "",
      "sensors/#",
      0,
      30,
      1024,
      process.self(),
    )
    == Error(source_error.InvalidBrokerPort)
  assert mqtt_ffi.source_start(
      "ftp://127.0.0.1:1883",
      "",
      "",
      "",
      "sensors/#",
      0,
      30,
      1024,
      process.self(),
    )
    == Error(source_error.UnsupportedBrokerScheme)

  // A single trailing slash is accepted (config allows path "" or "/").
  let port = server_start()
  let assert Ok(Nil) =
    mqtt_ffi.publish(
      broker(port) <> "/",
      "",
      "",
      "",
      "out/events",
      "{}",
      0,
      False,
      60,
      3000,
    )
  assert list.length(server_published(port)) == 1
  server_stop(port)
}

@external(erlang, "mqtt_ffi", "start_no_read")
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

@external(erlang, "source_test_ffi", "flush_mqtt_events")
fn flush_mqtt_events() -> Nil

@external(erlang, "source_test_ffi", "receive_mqtt_any")
fn receive_mqtt_any(
  timeout_ms: Int,
) -> #(String, String, String, Int, Int, Int, Int, Int)

@external(erlang, "vectum_transport_ffi", "source_high_watermark")
fn high_watermark() -> Int

@external(erlang, "vectum_transport_ffi", "source_low_watermark")
fn low_watermark() -> Int

pub fn source_backpressure_bounds_mailbox_acks_while_paused_and_preserves_order_test() {
  flush_mqtt_events()
  let high = high_watermark()
  let low = low_watermark()
  assert high > low
  assert high >= 100 && high <= 256
  assert low >= 32 && low <= 64
  let port = server_start()
  let total = 320
  let assert Ok(pid) =
    mqtt_ffi.source_start(
      broker(port),
      "",
      "",
      "",
      "sensors/#",
      1,
      60,
      1024,
      process.self(),
    )
  assert wait_until(
    fn() {
      server_active_connections(port) == 1
      && list.length(server_subscribes(port)) == 1
    },
    3000,
  )
  let assert #("connected", _broker, _, _, _, _, _, _) = receive_mqtt_any(3000)
  // Publish from a separate process so the owner mailbox (this test process)
  // contains only source events. The watermark measures message_queue_len, and
  // synchronous fake-broker call replies here would transiently count toward it.
  let publisher = spawn_mqtt_burst(port, "sensors/burst", "m-", 1, total)
  assert wait_until(fn() { !process.is_alive(publisher) }, 3000)
  assert wait_until(fn() { queue_len(process.self()) >= high }, 3000)
  process.sleep(150)
  let paused_len = queue_len(process.self())
  assert paused_len == high

  // QoS 1 ACKs are processed by the paused connection process and produce
  // PUBACKs without waiting for resume.
  list.each(int_range(1, 10), fn(n) {
    let assert #("message", topic, payload, qos, _retain, packet_id, size, gen) =
      receive_mqtt_any(3000)
    let expected = "m-" <> int.to_string(n)
    assert topic == "sensors/burst"
    assert payload == expected
    assert qos == 1
    assert packet_id == n
    assert size == string.byte_size(expected)
    assert gen > 0
    mqtt_ffi.source_ack(pid, gen, packet_id)
  })
  assert queue_len(process.self()) > low
  assert wait_until(fn() { list.length(server_pubacks(port)) == 10 }, 2000)
  assert server_pubacks(port) == int_range(1, 10)

  let #(max_seen, _count) =
    list.fold(int_range(11, total), #(queue_len(process.self()), 0), fn(acc, n) {
      let assert #(
        "message",
        topic,
        payload,
        qos,
        _retain,
        packet_id,
        size,
        gen,
      ) = receive_mqtt_any(3000)
      let expected = "m-" <> int.to_string(n)
      assert topic == "sensors/burst"
      assert payload == expected
      assert qos == 1
      assert packet_id == n
      assert size == string.byte_size(expected)
      mqtt_ffi.source_ack(pid, gen, packet_id)
      mqtt_ffi.source_resume(pid)
      let len = queue_len(process.self())
      #(int.max(acc.0, len), acc.1 + 1)
    })
  assert max_seen <= high
  assert wait_until(fn() { list.length(server_pubacks(port)) == total }, 3000)
  assert server_pubacks(port) == int_range(1, total)
  process.sleep(100)
  assert queue_len(process.self()) == 0
  assert mqtt_ffi.source_is_alive(pid)
  assert server_active_connections(port) == 1
  mqtt_ffi.source_close(pid)
  assert wait_until(fn() { server_active_connections(port) == 0 }, 2000)
  server_stop(port)
  flush_mqtt_events()
}

/// Publishes the fake-broker burst in a linked helper so the test process's
/// owner mailbox contains only source events while backpressure is asserted.
fn spawn_mqtt_burst(
  port: Int,
  topic: String,
  prefix: String,
  qos: Int,
  total: Int,
) -> process.Pid {
  process.spawn(fn() {
    list.each(int_range(1, total), fn(n) {
      server_publish_qos(port, topic, prefix <> int.to_string(n), qos, False)
    })
  })
}

pub fn source_backpressure_paused_keepalive_pings_repeatedly_and_resumes_test() {
  flush_mqtt_events()
  let high = high_watermark()
  let port = server_start()
  let assert Ok(pid) =
    mqtt_ffi.source_start(
      broker(port),
      "",
      "",
      "",
      "sensors/#",
      0,
      1,
      1024,
      process.self(),
    )
  assert wait_until(
    fn() {
      server_active_connections(port) == 1
      && list.length(server_subscribes(port)) == 1
    },
    3000,
  )
  let assert #("connected", _broker, _, _, _, _, _, _) = receive_mqtt_any(3000)
  let publisher = spawn_mqtt_burst(port, "sensors/paused", "p-", 0, 220)
  assert wait_until(fn() { !process.is_alive(publisher) }, 3000)
  assert wait_until(fn() { queue_len(process.self()) >= high }, 3000)
  process.sleep(150)
  assert queue_len(process.self()) == high

  // Keepalive must keep sending PINGREQ while reads are paused, not stop
  // after the first outstanding PINGREQ.
  let before = server_pingreqs(port)
  assert wait_until(fn() { server_pingreqs(port) - before >= 2 }, 4500)
  assert wait_until(fn() { server_pingreqs(port) - before >= 3 }, 4500)
  assert server_active_connections(port) == 1
  assert server_connections(port) == 1
  assert mqtt_ffi.source_is_alive(pid)

  // Draining the owner mailbox resumes the socket without a spurious
  // keepalive timeout/reconnect; the connection remains usable.
  flush_mqtt_events()
  mqtt_ffi.source_resume(pid)
  let after_resume_ping = server_pingreqs(port)
  assert wait_until(fn() { server_pingreqs(port) > after_resume_ping }, 2500)
  assert server_connections(port) == 1
  assert server_active_connections(port) == 1
  assert mqtt_ffi.source_is_alive(pid)
  // Resuming parses any frames buffered while paused; drain those before
  // publishing the post-resume probe.
  flush_mqtt_events()
  assert queue_len(process.self()) == 0
  server_publish_qos(port, "sensors/after", "resumed", 0, False)
  let assert #("message", topic, payload, qos, _retain, packet_id, size, gen) =
    receive_mqtt_any(3000)
  assert topic == "sensors/after"
  assert payload == "resumed"
  assert qos == 0
  assert packet_id == 0
  assert size == string.byte_size("resumed")
  assert gen > 0

  mqtt_ffi.source_close(pid)
  assert wait_until(fn() { server_active_connections(port) == 0 }, 2000)
  server_stop(port)
  flush_mqtt_events()
}

pub fn source_close_while_paused_exits_without_waiting_for_backlog_test() {
  flush_mqtt_events()
  let high = high_watermark()
  let port = server_start()
  let assert Ok(pid) =
    mqtt_ffi.source_start(
      broker(port),
      "",
      "",
      "",
      "sensors/#",
      0,
      60,
      1024,
      process.self(),
    )
  assert wait_until(fn() { server_active_connections(port) == 1 }, 3000)
  let assert #("connected", _broker, _, _, _, _, _, _) = receive_mqtt_any(3000)
  let publisher = spawn_mqtt_burst(port, "sensors/paused", "p-", 0, 220)
  assert wait_until(fn() { !process.is_alive(publisher) }, 3000)
  assert wait_until(fn() { queue_len(process.self()) >= high }, 3000)
  process.sleep(100)
  assert queue_len(process.self()) == high
  mqtt_ffi.source_close(pid)
  assert wait_until(
    fn() {
      !mqtt_ffi.source_is_alive(pid) && server_active_connections(port) == 0
    },
    1500,
  )
  flush_mqtt_events()
  server_stop(port)
}

pub fn source_owner_death_while_paused_closes_connection_test() {
  let high = high_watermark()
  let port = server_start()
  let ready = process.new_subject()
  let owner =
    process.spawn_unlinked(fn() {
      let assert Ok(pid) =
        mqtt_ffi.source_start(
          broker(port),
          "",
          "",
          "",
          "sensors/#",
          0,
          60,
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
    server_publish_qos(
      port,
      "sensors/paused",
      "p-" <> int.to_string(n),
      0,
      False,
    )
  })
  assert wait_until(fn() { queue_len(owner) >= high }, 3000)
  process.sleep(100)
  assert queue_len(owner) == high
  process.kill(owner)
  assert wait_until(
    fn() {
      !mqtt_ffi.source_is_alive(source_pid)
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
  let started0 = now_ms()
  let qos0 =
    mqtt_ffi.publish(
      broker(port),
      "alice",
      "timeout-secret-pass",
      "client0",
      "out/events",
      payload,
      0,
      False,
      60,
      250,
    )
  let elapsed0 = now_ms() - started0
  let started1 = now_ms()
  let qos1 =
    mqtt_ffi.publish(
      broker(port),
      "alice",
      "timeout-secret-pass",
      "client1",
      "out/events",
      payload,
      1,
      False,
      60,
      250,
    )
  let elapsed1 = now_ms() - started1
  server_stop(port)
  assert qos0 == Error(publish_error.Timeout)
  assert qos1 == Error(publish_error.Timeout)
  assert elapsed0 < 2500
  assert elapsed1 < 2500
  assert port_count() == ports_before
}
