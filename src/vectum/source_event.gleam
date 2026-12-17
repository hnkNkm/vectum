//// Adapter FFI から届く生イベント・worker コマンドの strict decoder。
////
//// Dynamic の各フィールドは decode.at + result.try で型・存在を検証し、
//// 欠落や型違いをデフォルト値で補わない。不正なイベントは Error として
//// 呼び出し側で破棄される。

import gleam/dynamic.{type Dynamic}
import gleam/dynamic/decode
import gleam/erlang/atom
import gleam/result

pub type NatsEvent {
  NatsConnected(broker: String)
  NatsDisconnected(reason: String)
  NatsReconnecting(reason: String, backoff_ms: Int)
  NatsMessage(subject: String, reply: String, payload: String, size: Int)
  NatsMessageTooLarge(subject: String, reply: String, size: Int)
  NatsMessageInvalid(subject: String, reply: String, reason: String, size: Int)
  NatsError(reason: String)
}

pub type MqttEvent {
  MqttConnected(broker: String)
  MqttDisconnected(reason: String)
  MqttReconnecting(reason: String, backoff_ms: Int)
  MqttMessage(
    topic: String,
    payload: String,
    qos: Int,
    retain: Bool,
    packet_id: Int,
    size: Int,
    gen: Int,
  )
  MqttMessageTooLarge(
    topic: String,
    qos: Int,
    retain: Bool,
    packet_id: Int,
    size: Int,
    gen: Int,
  )
  MqttMessageInvalid(
    topic: String,
    reason: String,
    qos: Int,
    retain: Bool,
    packet_id: Int,
    size: Int,
    gen: Int,
  )
  MqttError(reason: String)
}

pub type WorkerCommand {
  Stop
  Unknown
}

fn decode_atom_tag(data: Dynamic, expected: String) -> Result(Nil, Nil) {
  case decode.run(data, decode.at([0], atom.decoder())) {
    Ok(tag) ->
      case atom.to_string(tag) == expected {
        True -> Ok(Nil)
        False -> Error(Nil)
      }
    Error(_) -> Error(Nil)
  }
}

fn decode_string_at(data: Dynamic, index: Int) -> Result(String, Nil) {
  case decode.run(data, decode.at([index], decode.string)) {
    Ok(value) -> Ok(value)
    Error(_) -> Error(Nil)
  }
}

fn decode_int_at(data: Dynamic, index: Int) -> Result(Int, Nil) {
  case decode.run(data, decode.at([index], decode.int)) {
    Ok(value) -> Ok(value)
    Error(_) -> Error(Nil)
  }
}

fn decode_retain_at(data: Dynamic, index: Int) -> Result(Bool, Nil) {
  use value <- result.try(decode_int_at(data, index))
  case value {
    0 -> Ok(False)
    1 -> Ok(True)
    _ -> Error(Nil)
  }
}

/// NATS FFI の `{nats_event, Type, A, B, C, D}` を厳密にデコードする。
pub fn decode_nats_event(data: Dynamic) -> Result(NatsEvent, Nil) {
  use _ <- result.try(decode_atom_tag(data, "nats_event"))
  use kind <- result.try(decode_string_at(data, 1))
  case kind {
    "connected" -> {
      use broker <- result.try(decode_string_at(data, 2))
      Ok(NatsConnected(broker: broker))
    }
    "disconnected" -> {
      use reason <- result.try(decode_string_at(data, 2))
      Ok(NatsDisconnected(reason: reason))
    }
    "reconnecting" -> {
      use reason <- result.try(decode_string_at(data, 2))
      use backoff_ms <- result.try(decode_int_at(data, 5))
      Ok(NatsReconnecting(reason: reason, backoff_ms: backoff_ms))
    }
    "message" -> {
      use subject <- result.try(decode_string_at(data, 2))
      use reply <- result.try(decode_string_at(data, 3))
      use payload <- result.try(decode_string_at(data, 4))
      use size <- result.try(decode_int_at(data, 5))
      Ok(NatsMessage(
        subject: subject,
        reply: reply,
        payload: payload,
        size: size,
      ))
    }
    "message_too_large" -> {
      use subject <- result.try(decode_string_at(data, 2))
      use reply <- result.try(decode_string_at(data, 3))
      use size <- result.try(decode_int_at(data, 5))
      Ok(NatsMessageTooLarge(subject: subject, reply: reply, size: size))
    }
    "message_invalid" -> {
      use subject <- result.try(decode_string_at(data, 2))
      use reply <- result.try(decode_string_at(data, 3))
      use reason <- result.try(decode_string_at(data, 4))
      use size <- result.try(decode_int_at(data, 5))
      Ok(NatsMessageInvalid(
        subject: subject,
        reply: reply,
        reason: reason,
        size: size,
      ))
    }
    "error" -> {
      use reason <- result.try(decode_string_at(data, 2))
      Ok(NatsError(reason: reason))
    }
    _ -> Error(Nil)
  }
}

/// MQTT FFI の `{mqtt_event, Type, A..G}` を厳密にデコードする。
/// reconnect の backoff は FFI 仕様どおり F(index 7) を読む。
pub fn decode_mqtt_event(data: Dynamic) -> Result(MqttEvent, Nil) {
  use _ <- result.try(decode_atom_tag(data, "mqtt_event"))
  use kind <- result.try(decode_string_at(data, 1))
  case kind {
    "connected" -> {
      use broker <- result.try(decode_string_at(data, 2))
      Ok(MqttConnected(broker: broker))
    }
    "disconnected" -> {
      use reason <- result.try(decode_string_at(data, 2))
      Ok(MqttDisconnected(reason: reason))
    }
    "reconnecting" -> {
      use reason <- result.try(decode_string_at(data, 2))
      use backoff_ms <- result.try(decode_int_at(data, 7))
      Ok(MqttReconnecting(reason: reason, backoff_ms: backoff_ms))
    }
    "error" -> {
      use reason <- result.try(decode_string_at(data, 2))
      Ok(MqttError(reason: reason))
    }
    "message" -> {
      use topic <- result.try(decode_string_at(data, 2))
      use payload <- result.try(decode_string_at(data, 3))
      use qos <- result.try(decode_int_at(data, 4))
      use retain <- result.try(decode_retain_at(data, 5))
      use packet_id <- result.try(decode_int_at(data, 6))
      use size <- result.try(decode_int_at(data, 7))
      use gen <- result.try(decode_int_at(data, 8))
      Ok(MqttMessage(
        topic: topic,
        payload: payload,
        qos: qos,
        retain: retain,
        packet_id: packet_id,
        size: size,
        gen: gen,
      ))
    }
    "message_too_large" -> {
      use topic <- result.try(decode_string_at(data, 2))
      use qos <- result.try(decode_int_at(data, 4))
      use retain <- result.try(decode_retain_at(data, 5))
      use packet_id <- result.try(decode_int_at(data, 6))
      use size <- result.try(decode_int_at(data, 7))
      use gen <- result.try(decode_int_at(data, 8))
      Ok(MqttMessageTooLarge(
        topic: topic,
        qos: qos,
        retain: retain,
        packet_id: packet_id,
        size: size,
        gen: gen,
      ))
    }
    "message_invalid" -> {
      use topic <- result.try(decode_string_at(data, 2))
      use reason <- result.try(decode_string_at(data, 3))
      use qos <- result.try(decode_int_at(data, 4))
      use retain <- result.try(decode_retain_at(data, 5))
      use packet_id <- result.try(decode_int_at(data, 6))
      use size <- result.try(decode_int_at(data, 7))
      use gen <- result.try(decode_int_at(data, 8))
      Ok(MqttMessageInvalid(
        topic: topic,
        reason: reason,
        qos: qos,
        retain: retain,
        packet_id: packet_id,
        size: size,
        gen: gen,
      ))
    }
    _ -> Error(Nil)
  }
}

/// `{vectum_worker_cmd, Command}` を型付きコマンドへデコードする。
/// 既知の "stop" 以外の文字列は Unknown、形・型が不正なら Error。
pub fn decode_worker_command(data: Dynamic) -> Result(WorkerCommand, Nil) {
  use _ <- result.try(decode_atom_tag(data, "vectum_worker_cmd"))
  use command <- result.try(decode_string_at(data, 1))
  case command {
    "stop" -> Ok(Stop)
    _ -> Ok(Unknown)
  }
}
