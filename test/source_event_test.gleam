import gleam/dynamic.{type Dynamic}
import gleam/erlang/atom
import vectum/source_event

fn nats_tuple(fields: List(Dynamic)) -> Dynamic {
  dynamic.array([atom.to_dynamic(atom.create("nats_event")), ..fields])
}

fn mqtt_tuple(fields: List(Dynamic)) -> Dynamic {
  dynamic.array([atom.to_dynamic(atom.create("mqtt_event")), ..fields])
}

fn command_tuple(fields: List(Dynamic)) -> Dynamic {
  dynamic.array([atom.to_dynamic(atom.create("vectum_worker_cmd")), ..fields])
}

fn mqtt_message_with_retain(retain: Dynamic) -> Dynamic {
  mqtt_tuple([
    dynamic.string("message"),
    dynamic.string("sensors/t"),
    dynamic.string("{\"type\":\"x\"}"),
    dynamic.int(1),
    retain,
    dynamic.int(7),
    dynamic.int(2),
    dynamic.int(9),
  ])
}

pub fn nats_decoder_accepts_all_valid_ffi_event_shapes_test() {
  let assert Ok(source_event.NatsConnected(broker)) =
    source_event.decode_nats_event(
      nats_tuple([
        dynamic.string("connected"),
        dynamic.string("nats://127.0.0.1:4222"),
        dynamic.string(""),
        dynamic.string(""),
        dynamic.int(0),
      ]),
    )
  assert broker == "nats://127.0.0.1:4222"

  let assert Ok(source_event.NatsDisconnected(reason)) =
    source_event.decode_nats_event(
      nats_tuple([
        dynamic.string("disconnected"),
        dynamic.string("connection closed"),
        dynamic.string(""),
        dynamic.string(""),
        dynamic.int(0),
      ]),
    )
  assert reason == "connection closed"

  let assert Ok(source_event.NatsReconnecting(reason, backoff_ms)) =
    source_event.decode_nats_event(
      nats_tuple([
        dynamic.string("reconnecting"),
        dynamic.string("connection refused"),
        dynamic.string(""),
        dynamic.string(""),
        dynamic.int(1500),
      ]),
    )
  assert reason == "connection refused"
  assert backoff_ms == 1500

  let assert Ok(source_event.NatsMessage(subject, reply, payload, size)) =
    source_event.decode_nats_event(
      nats_tuple([
        dynamic.string("message"),
        dynamic.string("events.a"),
        dynamic.string("reply.1"),
        dynamic.string("{\"type\":\"x\"}"),
        dynamic.int(12),
      ]),
    )
  assert subject == "events.a"
  assert reply == "reply.1"
  assert payload == "{\"type\":\"x\"}"
  assert size == 12

  let assert Ok(source_event.NatsMessageTooLarge(subject, reply, size)) =
    source_event.decode_nats_event(
      nats_tuple([
        dynamic.string("message_too_large"),
        dynamic.string("events.big"),
        dynamic.string("reply.big"),
        dynamic.string(""),
        dynamic.int(999),
      ]),
    )
  assert subject == "events.big"
  assert reply == "reply.big"
  assert size == 999

  let assert Ok(source_event.NatsMessageInvalid(subject, reply, reason, size)) =
    source_event.decode_nats_event(
      nats_tuple([
        dynamic.string("message_invalid"),
        dynamic.string("events.bad"),
        dynamic.string("reply.bad"),
        dynamic.string("invalid utf8"),
        dynamic.int(4),
      ]),
    )
  assert subject == "events.bad"
  assert reply == "reply.bad"
  assert reason == "invalid utf8"
  assert size == 4

  let assert Ok(source_event.NatsError(reason)) =
    source_event.decode_nats_event(
      nats_tuple([
        dynamic.string("error"),
        dynamic.string("protocol: bad"),
        dynamic.string(""),
        dynamic.string(""),
        dynamic.int(0),
      ]),
    )
  assert reason == "protocol: bad"
}

pub fn nats_decoder_rejects_malformed_events_test() {
  assert source_event.decode_nats_event(
      nats_tuple([
        dynamic.string("mystery"),
        dynamic.string("a"),
        dynamic.string(""),
        dynamic.string(""),
        dynamic.int(0),
      ]),
    )
    == Error(Nil)

  assert source_event.decode_nats_event(
      nats_tuple([
        dynamic.string("message"),
        dynamic.string("events.a"),
        dynamic.string("reply"),
        dynamic.string("payload"),
      ]),
    )
    == Error(Nil)

  assert source_event.decode_nats_event(
      nats_tuple([
        dynamic.string("message"),
        dynamic.string("events.a"),
        dynamic.string("reply"),
        dynamic.int(1),
        dynamic.int(2),
      ]),
    )
    == Error(Nil)

  assert source_event.decode_nats_event(
      nats_tuple([
        dynamic.string("message"),
        dynamic.string("events.a"),
        dynamic.string("reply"),
        dynamic.string("payload"),
        dynamic.string("2"),
      ]),
    )
    == Error(Nil)

  assert source_event.decode_nats_event(
      nats_tuple([
        dynamic.string("message_too_large"),
        dynamic.string("events.a"),
        dynamic.string("reply"),
      ]),
    )
    == Error(Nil)

  assert source_event.decode_nats_event(
      nats_tuple([
        dynamic.string("message_too_large"),
        dynamic.string("events.a"),
        dynamic.int(1),
        dynamic.string(""),
        dynamic.int(2),
      ]),
    )
    == Error(Nil)

  assert source_event.decode_nats_event(
      nats_tuple([
        dynamic.string("message_invalid"),
        dynamic.string("events.a"),
        dynamic.string("reply"),
        dynamic.string("invalid utf8"),
      ]),
    )
    == Error(Nil)

  assert source_event.decode_nats_event(
      nats_tuple([dynamic.string("reconnecting"), dynamic.string("lost")]),
    )
    == Error(Nil)

  assert source_event.decode_nats_event(
      nats_tuple([dynamic.string("connected")]),
    )
    == Error(Nil)

  assert source_event.decode_nats_event(
      mqtt_tuple([
        dynamic.string("connected"),
        dynamic.string("broker"),
        dynamic.string(""),
        dynamic.int(0),
        dynamic.int(0),
        dynamic.int(0),
        dynamic.int(0),
        dynamic.int(0),
      ]),
    )
    == Error(Nil)

  assert source_event.decode_nats_event(dynamic.string("not a tuple"))
    == Error(Nil)
}

pub fn mqtt_decoder_accepts_all_valid_ffi_event_shapes_test() {
  let assert Ok(source_event.MqttConnected(broker)) =
    source_event.decode_mqtt_event(
      mqtt_tuple([
        dynamic.string("connected"),
        dynamic.string("mqtt://127.0.0.1:1883"),
        dynamic.string(""),
        dynamic.int(0),
        dynamic.int(0),
        dynamic.int(0),
        dynamic.int(0),
        dynamic.int(0),
      ]),
    )
  assert broker == "mqtt://127.0.0.1:1883"

  let assert Ok(source_event.MqttDisconnected(reason)) =
    source_event.decode_mqtt_event(
      mqtt_tuple([
        dynamic.string("disconnected"),
        dynamic.string("broker down"),
        dynamic.string(""),
        dynamic.int(0),
        dynamic.int(0),
        dynamic.int(0),
        dynamic.int(0),
        dynamic.int(0),
      ]),
    )
  assert reason == "broker down"

  // FFI emits backoff in slot F (index 7), not G (index 8).
  let assert Ok(source_event.MqttReconnecting(reason, backoff_ms)) =
    source_event.decode_mqtt_event(
      mqtt_tuple([
        dynamic.string("reconnecting"),
        dynamic.string("lost"),
        dynamic.string(""),
        dynamic.int(0),
        dynamic.int(0),
        dynamic.int(0),
        dynamic.int(750),
        dynamic.int(999),
      ]),
    )
  assert reason == "lost"
  assert backoff_ms == 750

  let assert Ok(source_event.MqttError(reason)) =
    source_event.decode_mqtt_event(
      mqtt_tuple([
        dynamic.string("error"),
        dynamic.string("auth failed"),
        dynamic.string(""),
        dynamic.int(0),
        dynamic.int(0),
        dynamic.int(0),
        dynamic.int(0),
        dynamic.int(0),
      ]),
    )
  assert reason == "auth failed"

  let assert Ok(source_event.MqttMessage(
    topic,
    payload,
    qos,
    retain,
    packet_id,
    size,
    gen,
  )) =
    source_event.decode_mqtt_event(
      mqtt_tuple([
        dynamic.string("message"),
        dynamic.string("sensors/t"),
        dynamic.string("{\"type\":\"x\"}"),
        dynamic.int(1),
        dynamic.int(1),
        dynamic.int(42),
        dynamic.int(17),
        dynamic.int(7),
      ]),
    )
  assert topic == "sensors/t"
  assert payload == "{\"type\":\"x\"}"
  assert qos == 1
  assert retain == True
  assert packet_id == 42
  assert size == 17
  assert gen == 7

  let assert Ok(source_event.MqttMessage(_, _, _, retain, _, _, _)) =
    source_event.decode_mqtt_event(mqtt_message_with_retain(dynamic.int(0)))
  assert retain == False

  let assert Ok(source_event.MqttMessageTooLarge(
    topic,
    qos,
    retain,
    packet_id,
    size,
    gen,
  )) =
    source_event.decode_mqtt_event(
      mqtt_tuple([
        dynamic.string("message_too_large"),
        dynamic.string("sensors/big"),
        dynamic.string(""),
        dynamic.int(1),
        dynamic.int(0),
        dynamic.int(43),
        dynamic.int(512),
        dynamic.int(8),
      ]),
    )
  assert topic == "sensors/big"
  assert qos == 1
  assert retain == False
  assert packet_id == 43
  assert size == 512
  assert gen == 8

  let assert Ok(source_event.MqttMessageInvalid(
    topic,
    reason,
    qos,
    retain,
    packet_id,
    size,
    gen,
  )) =
    source_event.decode_mqtt_event(
      mqtt_tuple([
        dynamic.string("message_invalid"),
        dynamic.string("sensors/bad"),
        dynamic.string("invalid utf8"),
        dynamic.int(1),
        dynamic.int(1),
        dynamic.int(44),
        dynamic.int(4),
        dynamic.int(9),
      ]),
    )
  assert topic == "sensors/bad"
  assert reason == "invalid utf8"
  assert qos == 1
  assert retain == True
  assert packet_id == 44
  assert size == 4
  assert gen == 9
}

pub fn mqtt_decoder_requires_retain_zero_or_one_test() {
  let assert Ok(source_event.MqttMessage(_, _, _, False, _, _, _)) =
    source_event.decode_mqtt_event(mqtt_message_with_retain(dynamic.int(0)))
  let assert Ok(source_event.MqttMessage(_, _, _, True, _, _, _)) =
    source_event.decode_mqtt_event(mqtt_message_with_retain(dynamic.int(1)))

  assert source_event.decode_mqtt_event(
      mqtt_message_with_retain(dynamic.int(2)),
    )
    == Error(Nil)
  assert source_event.decode_mqtt_event(
      mqtt_message_with_retain(dynamic.int(-1)),
    )
    == Error(Nil)
  assert source_event.decode_mqtt_event(
      mqtt_message_with_retain(dynamic.string("1")),
    )
    == Error(Nil)
  assert source_event.decode_mqtt_event(
      mqtt_message_with_retain(dynamic.bool(True)),
    )
    == Error(Nil)
}

pub fn mqtt_decoder_rejects_malformed_events_test() {
  assert source_event.decode_mqtt_event(
      mqtt_tuple([
        dynamic.string("mystery"),
        dynamic.string("a"),
        dynamic.string(""),
        dynamic.int(0),
        dynamic.int(0),
        dynamic.int(0),
        dynamic.int(0),
        dynamic.int(0),
      ]),
    )
    == Error(Nil)

  // message missing G (generation)
  assert source_event.decode_mqtt_event(
      mqtt_tuple([
        dynamic.string("message"),
        dynamic.string("sensors/t"),
        dynamic.string("payload"),
        dynamic.int(1),
        dynamic.int(0),
        dynamic.int(1),
        dynamic.int(2),
      ]),
    )
    == Error(Nil)

  // wrong field types
  assert source_event.decode_mqtt_event(
      mqtt_tuple([
        dynamic.string("message"),
        dynamic.string("sensors/t"),
        dynamic.string("payload"),
        dynamic.string("1"),
        dynamic.int(0),
        dynamic.int(1),
        dynamic.int(2),
        dynamic.int(3),
      ]),
    )
    == Error(Nil)

  assert source_event.decode_mqtt_event(
      mqtt_tuple([
        dynamic.string("message"),
        dynamic.string("sensors/t"),
        dynamic.string("payload"),
        dynamic.int(1),
        dynamic.int(0),
        dynamic.string("1"),
        dynamic.int(2),
        dynamic.int(3),
      ]),
    )
    == Error(Nil)

  assert source_event.decode_mqtt_event(
      mqtt_tuple([
        dynamic.string("message"),
        dynamic.string("sensors/t"),
        dynamic.string("payload"),
        dynamic.int(1),
        dynamic.int(0),
        dynamic.int(1),
        dynamic.string("2"),
        dynamic.int(3),
      ]),
    )
    == Error(Nil)

  // too_large missing G
  assert source_event.decode_mqtt_event(
      mqtt_tuple([
        dynamic.string("message_too_large"),
        dynamic.string("sensors/t"),
        dynamic.string(""),
        dynamic.int(1),
        dynamic.int(0),
        dynamic.int(1),
        dynamic.int(2),
      ]),
    )
    == Error(Nil)

  // invalid missing reason and G
  assert source_event.decode_mqtt_event(
      mqtt_tuple([
        dynamic.string("message_invalid"),
        dynamic.string("sensors/t"),
        dynamic.int(1),
        dynamic.int(1),
        dynamic.int(0),
        dynamic.int(1),
        dynamic.int(2),
      ]),
    )
    == Error(Nil)

  assert source_event.decode_mqtt_event(
      mqtt_tuple([
        dynamic.string("message_invalid"),
        dynamic.string("sensors/t"),
        dynamic.string("invalid utf8"),
        dynamic.int(1),
        dynamic.int(0),
        dynamic.int(1),
        dynamic.int(2),
      ]),
    )
    == Error(Nil)

  // reconnecting needs slot F (index 7)
  assert source_event.decode_mqtt_event(
      mqtt_tuple([
        dynamic.string("reconnecting"),
        dynamic.string("lost"),
        dynamic.string(""),
        dynamic.int(0),
        dynamic.int(0),
        dynamic.int(0),
        dynamic.string("750"),
        dynamic.int(0),
      ]),
    )
    == Error(Nil)

  assert source_event.decode_mqtt_event(
      mqtt_tuple([
        dynamic.string("reconnecting"),
        dynamic.string("lost"),
        dynamic.string(""),
        dynamic.int(0),
        dynamic.int(0),
        dynamic.int(0),
      ]),
    )
    == Error(Nil)

  assert source_event.decode_mqtt_event(
      mqtt_tuple([dynamic.string("connected")]),
    )
    == Error(Nil)

  assert source_event.decode_mqtt_event(
      nats_tuple([
        dynamic.string("connected"),
        dynamic.string("broker"),
        dynamic.string(""),
        dynamic.string(""),
        dynamic.int(0),
      ]),
    )
    == Error(Nil)

  assert source_event.decode_mqtt_event(dynamic.string("not a tuple"))
    == Error(Nil)
}

pub fn worker_command_decoder_is_strict_test() {
  assert source_event.decode_worker_command(
      command_tuple([dynamic.string("stop")]),
    )
    == Ok(source_event.Stop)

  assert source_event.decode_worker_command(
      command_tuple([dynamic.string("restart")]),
    )
    == Ok(source_event.Unknown)

  assert source_event.decode_worker_command(command_tuple([])) == Error(Nil)
  assert source_event.decode_worker_command(command_tuple([dynamic.int(1)]))
    == Error(Nil)
  assert source_event.decode_worker_command(
      dynamic.array([
        atom.to_dynamic(atom.create("other_cmd")),
        dynamic.string("stop"),
      ]),
    )
    == Error(Nil)
  assert source_event.decode_worker_command(dynamic.string("stop"))
    == Error(Nil)
}
