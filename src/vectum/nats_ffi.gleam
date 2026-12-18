//// NATS client FFI (`src/vectum_nats_ffi.erl`) の薄いラッパー。
//// source_start は再接続・再購読を内部で行う接続プロセスを起動する。
//// publish は 1 回の publish 用に接続し、PING/PONG で完了を確認して切断する。

import gleam/erlang/process.{type Pid}
import gleam/result
import vectum/config.{type NatsAuth, NatsNoAuth, NatsTokenAuth, NatsUserPassAuth}
import vectum/publish_error.{type PublishError}
import vectum/source_error.{type SourceError}

@external(erlang, "vectum_nats_ffi", "source_start")
fn source_start_external(
  broker: String,
  token: String,
  username: String,
  password: String,
  subject: String,
  queue_group: String,
  max_bytes: Int,
  owner: Pid,
) -> Result(Pid, String)

pub fn source_start(
  broker: String,
  token: String,
  username: String,
  password: String,
  subject: String,
  queue_group: String,
  max_bytes: Int,
  owner: Pid,
) -> Result(Pid, SourceError) {
  source_start_external(
    broker,
    token,
    username,
    password,
    subject,
    queue_group,
    max_bytes,
    owner,
  )
  |> result.map_error(source_error.decode)
}

@external(erlang, "vectum_nats_ffi", "source_close")
pub fn source_close(pid: Pid) -> Nil

@external(erlang, "vectum_nats_ffi", "source_set_max_bytes")
pub fn source_set_max_bytes(pid: Pid, max_bytes: Int) -> Nil

@external(erlang, "vectum_nats_ffi", "source_resume")
pub fn source_resume(pid: Pid) -> Nil

@external(erlang, "vectum_nats_ffi", "source_is_alive")
pub fn source_is_alive(pid: Pid) -> Bool

@external(erlang, "vectum_nats_ffi", "notify_worker")
pub fn notify_worker(pid: Pid, command: String) -> Nil

@external(erlang, "vectum_nats_ffi", "publish")
fn publish_external(
  broker: String,
  token: String,
  username: String,
  password: String,
  subject: String,
  payload: String,
  timeout_ms: Int,
) -> Result(Nil, PublishError)

pub fn publish(
  broker: String,
  token: String,
  username: String,
  password: String,
  subject: String,
  payload: String,
  timeout_ms: Int,
) -> Result(Nil, PublishError) {
  publish_external(
    broker,
    token,
    username,
    password,
    subject,
    payload,
    timeout_ms,
  )
}

pub fn auth_parts(auth: NatsAuth) -> #(String, String, String) {
  case auth {
    NatsNoAuth -> #("", "", "")
    NatsTokenAuth(token) -> #(token, "", "")
    NatsUserPassAuth(username, password) -> #("", username, password)
  }
}

/// 永続 publish session を起動する。接続・再接続・keepalive・PING/PONG
/// barrier は session プロセスが管理し、owner(manager) 死亡で終了する。
@external(erlang, "vectum_nats_ffi", "session_start")
pub fn session_start(
  broker: String,
  token: String,
  username: String,
  password: String,
  owner: Pid,
) -> Result(Pid, String)

@external(erlang, "vectum_nats_ffi", "session_publish")
pub fn session_publish(
  pid: Pid,
  subject: String,
  payload: String,
  timeout_ms: Int,
) -> Result(Nil, PublishError)

@external(erlang, "vectum_nats_ffi", "session_retire")
pub fn session_retire(pid: Pid) -> Nil

@external(erlang, "vectum_nats_ffi", "session_stop")
pub fn session_stop(pid: Pid) -> Nil

@external(erlang, "vectum_nats_ffi", "session_max_pending")
pub fn session_max_pending() -> Int

@external(erlang, "vectum_nats_ffi", "session_pending")
pub fn session_pending(pid: Pid) -> Int
