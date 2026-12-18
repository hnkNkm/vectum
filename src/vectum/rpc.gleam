//// 使い捨てリレー経由の監視付き RPC 呼び出し。
////
//// 呼出側は 1 回の呼び出しごとに専用の subject を所有し、リレープロセスが
//// 応答を 1 回だけ転送する。タイムアウト時はリレーを kill し、その終了を
//// 監視で確認してから専用 subject に届いた遅延応答をすべて破棄する。
//// これにより遅れて届いた返信が呼出側のメールボックスに残らない。
////
//// リレーは呼出側を監視し、呼出側が死んだ場合は待機をやめて終了する。
//// 応答を転送した場合も即座に終了するため、プロセスのリークはない。

import gleam/erlang/process.{type Pid, type Subject}

pub type CallError {
  NoOwner
  CalleeExited
  TimedOut
}

type CallEvent(reply) {
  Relayed(Result(reply, CallError))
  RelayDown
}

type RelayEvent(reply) {
  ReplyArrived(Result(reply, CallError))
  CalleeDown
  CallerDown
}

type MonitorEvent {
  MonitorDown
}

/// `callee` に `make_request(relay_reply)` を送り、最大 `timeout_ms` 待つ。
/// 応答・先方ダウン・タイムアウトを返す。タイムアウト後および先方ダウン後は
/// リレーを終了し、遅延応答を呼出側のメールボックスに残さない。
pub fn call(
  callee: Subject(request),
  timeout_ms: Int,
  make_request: fn(Subject(reply)) -> request,
) -> Result(reply, CallError) {
  case process.subject_owner(callee) {
    Error(_) -> Error(NoOwner)
    Ok(callee_pid) -> {
      let caller = process.self()
      let caller_reply: Subject(Result(reply, CallError)) =
        process.new_subject()
      let relay_pid =
        process.spawn_unlinked(fn() {
          relay(callee, callee_pid, caller, caller_reply, make_request)
        })
      let relay_monitor = process.monitor(relay_pid)
      let selector =
        process.new_selector()
        |> process.select_map(caller_reply, fn(message) { Relayed(message) })
        |> process.select_specific_monitor(relay_monitor, fn(_) { RelayDown })
      case process.selector_receive(selector, timeout_ms) {
        Ok(Relayed(result)) -> {
          process.demonitor_process(relay_monitor)
          result
        }
        Ok(RelayDown) -> {
          process.demonitor_process(relay_monitor)
          discard_pending_reply(caller_reply)
          Error(CalleeExited)
        }
        Error(_) -> {
          process.demonitor_process(relay_monitor)
          abort_relay(relay_pid, caller_reply)
          Error(TimedOut)
        }
      }
    }
  }
}

fn relay(
  callee: Subject(request),
  callee_pid: Pid,
  caller: Pid,
  caller_reply: Subject(Result(reply, CallError)),
  make_request: fn(Subject(reply)) -> request,
) -> Nil {
  let caller_monitor = process.monitor(caller)
  let callee_monitor = process.monitor(callee_pid)
  let storage_reply: Subject(reply) = process.new_subject()
  process.send(callee, make_request(storage_reply))
  let selector =
    process.new_selector()
    |> process.select_map(storage_reply, fn(value) { ReplyArrived(Ok(value)) })
    |> process.select_specific_monitor(callee_monitor, fn(_) { CalleeDown })
    |> process.select_specific_monitor(caller_monitor, fn(_) { CallerDown })
  case process.selector_receive_forever(selector) {
    ReplyArrived(result) -> {
      process.demonitor_process(callee_monitor)
      process.demonitor_process(caller_monitor)
      process.send(caller_reply, result)
    }
    CalleeDown -> {
      process.demonitor_process(callee_monitor)
      process.demonitor_process(caller_monitor)
      process.send(caller_reply, Error(CalleeExited))
    }
    CallerDown -> Nil
  }
  Nil
}

fn abort_relay(
  relay_pid: Pid,
  caller_reply: Subject(Result(reply, CallError)),
) -> Nil {
  let monitor = process.monitor(relay_pid)
  process.kill(relay_pid)
  let selector =
    process.new_selector()
    |> process.select_specific_monitor(monitor, fn(_) { MonitorDown })
  // kill は untrappable。DOWN を確認してから drain することで、以後の送信者が
  // 存在しないことを保証する。
  let _ = process.selector_receive_forever(selector)
  process.demonitor_process(monitor)
  discard_pending_reply(caller_reply)
}

fn discard_pending_reply(
  caller_reply: Subject(Result(reply, CallError)),
) -> Nil {
  case process.receive(caller_reply, 0) {
    Ok(_) -> discard_pending_reply(caller_reply)
    Error(_) -> Nil
  }
}
