//// 永続 NATS / MQTT destination connection の lookup と production 送信 wrapper。
////
//// - 接続 identity は protocol + broker URL (+ auth / MQTT client_id /
////   keepalive) の SHA-256 で、secret は
////   key・ログ・診断へ出ない。subject/topic/QoS/retain は per-request。
//// - manager が active session map (key -> Pid) を persistent_term に
////   不変マップとして公開し、ここでは毎回 snapshot を読む。
//// - HTTP Outgoing は既存 HTTP keep-alive 配送へそのまま委譲する。
//// - NATS/MQTT の結果→SendResult/ログ変換は delivery の one-shot と共通の
////   helper を使い、既存の文言・フィールド契約を維持する。

import gleam/dict.{type Dict}
import gleam/erlang/process.{type Pid}
import gleam/int
import gleam/list
import gleam/option.{type Option, None, Some}
import vectum/config.{type MqttAuth, type NatsAuth}
import vectum/delivery.{type Outgoing, type SendResult}
import vectum/mqtt_ffi
import vectum/nats_ffi
import vectum/publish_error

@external(erlang, "vectum_destination_ffi", "nats_key")
fn nats_key_external(
  broker: String,
  token: String,
  username: String,
  password: String,
) -> String

@external(erlang, "vectum_destination_ffi", "mqtt_key")
fn mqtt_key_external(
  broker: String,
  username: String,
  password: String,
  client_kind: String,
  client_id: String,
  keepalive: Int,
) -> String

@external(erlang, "vectum_destination_ffi", "session_registry_put")
fn registry_put(sessions: Dict(String, Pid)) -> Nil

@external(erlang, "vectum_destination_ffi", "session_registry_get")
fn registry_get() -> Result(Dict(String, Pid), Nil)

@external(erlang, "vectum_destination_ffi", "session_registry_clear")
pub fn clear_session_map() -> Nil

@external(erlang, "vectum_destination_ffi", "manager_put")
pub fn publish_manager_pid(pid: Pid) -> Nil

@external(erlang, "vectum_destination_ffi", "manager_get")
fn manager_get_external() -> Result(Pid, Nil)

@external(erlang, "vectum_destination_ffi", "manager_clear")
pub fn clear_manager_pid() -> Nil

@external(erlang, "vectum_destination_ffi", "stop_session")
pub fn stop_session(pid: Pid) -> Nil

@external(erlang, "vectum_destination_ffi", "retire_session")
pub fn retire_session(pid: Pid) -> Nil

@external(erlang, "vectum_ffi", "monotonic_ms")
fn monotonic_ms() -> Int

/// NATS 接続 identity key (protocol + broker + credentials)。
/// subject/timeout は含めない。
pub fn nats_connection_key(broker: String, auth: NatsAuth) -> String {
  let #(token, username, password) = nats_ffi.auth_parts(auth)
  nats_key_external(broker, token, username, password)
}

/// MQTT 接続 identity key (protocol + broker + credentials + client_id 指定有無 +
/// keepalive)。topic/qos/retain/timeout は含めない。
pub fn mqtt_connection_key(
  broker: String,
  auth: MqttAuth,
  client_id: Option(String),
  keepalive: Int,
) -> String {
  let #(username, password) = mqtt_ffi.auth_parts(auth)
  let #(kind, id) = case client_id {
    None -> #("none", "")
    Some(value) -> #("some", value)
  }
  mqtt_key_external(broker, username, password, kind, id, keepalive)
}

/// manager が active session map を不変値として atomic に差し替える。
pub fn publish_session_map(sessions: Dict(String, Pid)) -> Nil {
  registry_put(sessions)
}

pub fn current_session_map() -> Dict(String, Pid) {
  case registry_get() {
    Ok(sessions) -> sessions
    Error(_) -> dict.new()
  }
}

/// map が期待した snapshot のままなら消す(古い manager の Stop が新しい
/// manager の map を消さないための compare-and-clear)。
pub fn clear_session_map_if(expected: Dict(String, Pid)) -> Nil {
  case current_session_map() == expected {
    True -> clear_session_map()
    False -> Nil
  }
}

/// key に対応する生存 session の Pid。map 未登録・死亡なら Error。
pub fn session_pid(key: String) -> Result(Pid, Nil) {
  case dict.get(current_session_map(), key) {
    Error(_) -> Error(Nil)
    Ok(pid) ->
      case process.is_alive(pid) {
        True -> Ok(pid)
        False -> Error(Nil)
      }
  }
}

pub fn current_manager_pid() -> Result(Pid, Nil) {
  manager_get_external()
}

/// production 用の送信入口。Dispatcher に注入される。
pub fn send(outgoing: Outgoing) -> SendResult {
  case outgoing {
    delivery.HttpOutgoing(..) -> delivery.send_http(outgoing)
    delivery.NatsOutgoing(broker:, subject:, auth:, body:, timeout_ms:) -> {
      let key = nats_connection_key(broker, auth)
      let result = case session_pid(key) {
        Ok(pid) -> nats_ffi.session_publish(pid, subject, body, timeout_ms)
        Error(_) ->
          Error(publish_error.Retryable("connect: connection unavailable"))
      }
      delivery.nats_send_result(result, broker, subject)
    }
    delivery.MqttOutgoing(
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
      let key = mqtt_connection_key(broker, auth, client_id, keepalive)
      let result = case session_pid(key) {
        Ok(pid) ->
          mqtt_ffi.session_publish(pid, topic, body, qos, retain, timeout_ms)
        Error(_) ->
          Error(publish_error.Retryable("connect: connection unavailable"))
      }
      delivery.mqtt_send_result(result, broker, topic)
    }
  }
}

/// shutdown の drain 完了後に呼ばれる。active map を即時クリアし、全 session に
/// stop を送って残り猶予内に終了を待つ。猶予超過分は kill して socket を閉じる。
pub fn shutdown_sessions(remaining_ms: Int) -> Nil {
  let sessions = current_session_map()
  clear_session_map()
  shutdown_session_pids(dict.values(sessions), remaining_ms)
}

/// 指定した session Pid 群(active + retiring)を stop し、残り猶予内に終了を待つ。
/// 猶予超過分は kill する。manager の post-drain shutdown 通知からも使う。
pub fn shutdown_session_pids(pids: List(Pid), remaining_ms: Int) -> Nil {
  list.each(pids, stop_session)
  let deadline = monotonic_ms() + int.max(remaining_ms, 0)
  await_sessions_closed(pids, deadline)
  Nil
}

fn await_sessions_closed(pids: List(Pid), deadline: Int) -> Nil {
  let alive = list.filter(pids, process.is_alive)
  case alive {
    [] -> Nil
    _ ->
      case monotonic_ms() >= deadline {
        True -> list.each(alive, process.kill)
        False -> {
          process.sleep(10)
          await_sessions_closed(alive, deadline)
        }
      }
  }
}
