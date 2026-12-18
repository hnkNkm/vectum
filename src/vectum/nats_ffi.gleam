//// NATS client FFI (`src/vectum_nats_ffi.erl`) の薄いラッパー。
//// source_start は再接続・再購読を内部で行う接続プロセスを起動する。
//// publish は 1 回の publish 用に接続し、PING/PONG で完了を確認して切断する。

import gleam/erlang/process.{type Pid}
import vectum/config.{type NatsAuth, NatsNoAuth, NatsTokenAuth, NatsUserPassAuth}
import vectum/publish_error.{type PublishError}

@external(erlang, "vectum_nats_ffi", "source_start")
pub fn source_start(
  broker: String,
  token: String,
  username: String,
  password: String,
  subject: String,
  queue_group: String,
  max_bytes: Int,
  owner: Pid,
) -> Result(Pid, String)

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
