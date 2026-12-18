//// MQTT 3.1.1 client FFI (`src/vectum_mqtt_ffi.erl`) の薄いラッパー。
//// source_start は再接続・再購読を内部で行う接続プロセスを起動する。
//// publish は 1 回の publish 用に接続し、QoS 1 は PUBACK、QoS 0 は
//// PING/PONG 確認で完了して切断する。

import gleam/erlang/process.{type Pid}
import gleam/result
import vectum/config.{type MqttAuth, MqttNoAuth, MqttUserPassAuth}
import vectum/publish_error.{type PublishError}
import vectum/source_error.{type SourceError}

@external(erlang, "vectum_mqtt_ffi", "source_start")
fn source_start_external(
  broker: String,
  username: String,
  password: String,
  client_id: String,
  topic: String,
  qos: Int,
  keepalive: Int,
  max_bytes: Int,
  owner: Pid,
) -> Result(Pid, String)

pub fn source_start(
  broker: String,
  username: String,
  password: String,
  client_id: String,
  topic: String,
  qos: Int,
  keepalive: Int,
  max_bytes: Int,
  owner: Pid,
) -> Result(Pid, SourceError) {
  source_start_external(
    broker,
    username,
    password,
    client_id,
    topic,
    qos,
    keepalive,
    max_bytes,
    owner,
  )
  |> result.map_error(source_error.decode)
}

@external(erlang, "vectum_mqtt_ffi", "source_close")
pub fn source_close(pid: Pid) -> Nil

@external(erlang, "vectum_mqtt_ffi", "source_set_max_bytes")
pub fn source_set_max_bytes(pid: Pid, max_bytes: Int) -> Nil

@external(erlang, "vectum_mqtt_ffi", "source_resume")
pub fn source_resume(pid: Pid) -> Nil

@external(erlang, "vectum_mqtt_ffi", "source_is_alive")
pub fn source_is_alive(pid: Pid) -> Bool

@external(erlang, "vectum_mqtt_ffi", "source_ack")
pub fn source_ack(pid: Pid, generation: Int, packet_id: Int) -> Nil

@external(erlang, "vectum_mqtt_ffi", "notify_worker")
pub fn notify_worker(pid: Pid, command: String) -> Nil

@external(erlang, "vectum_mqtt_ffi", "publish")
fn publish_external(
  broker: String,
  username: String,
  password: String,
  client_id: String,
  topic: String,
  payload: String,
  qos: Int,
  retain: Bool,
  keepalive: Int,
  timeout_ms: Int,
) -> Result(Nil, PublishError)

pub fn publish(
  broker: String,
  username: String,
  password: String,
  client_id: String,
  topic: String,
  payload: String,
  qos: Int,
  retain: Bool,
  keepalive: Int,
  timeout_ms: Int,
) -> Result(Nil, PublishError) {
  publish_external(
    broker,
    username,
    password,
    client_id,
    topic,
    payload,
    qos,
    retain,
    keepalive,
    timeout_ms,
  )
}

pub fn auth_parts(auth: MqttAuth) -> #(String, String) {
  case auth {
    MqttNoAuth -> #("", "")
    MqttUserPassAuth(username, password) -> #(username, password)
  }
}

/// 永続 publish session を起動する。接続・再接続・keepalive・PUBACK/QoS0
/// barrier は session プロセスが管理し、owner(manager) 死亡で終了する。
@external(erlang, "vectum_mqtt_ffi", "session_start")
pub fn session_start(
  broker: String,
  username: String,
  password: String,
  client_id: String,
  keepalive: Int,
  owner: Pid,
) -> Result(Pid, String)

@external(erlang, "vectum_mqtt_ffi", "session_publish")
pub fn session_publish(
  pid: Pid,
  topic: String,
  payload: String,
  qos: Int,
  retain: Bool,
  timeout_ms: Int,
) -> Result(Nil, PublishError)

@external(erlang, "vectum_mqtt_ffi", "session_retire")
pub fn session_retire(pid: Pid) -> Nil

@external(erlang, "vectum_mqtt_ffi", "session_stop")
pub fn session_stop(pid: Pid) -> Nil

@external(erlang, "vectum_mqtt_ffi", "session_max_pending")
pub fn session_max_pending() -> Int

@external(erlang, "vectum_mqtt_ffi", "session_pending")
pub fn session_pending(pid: Pid) -> Int
