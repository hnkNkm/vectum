//// 監督木配下のログワーカー actor。
////
//// - producer (log.gleam) は非同期モードでここへ整形前のレコードを送る。
//// - ワーカーは JSON 行を組み立てて `io.println` で書き出し、キュー枠を返す。
//// - ドロップ数は次のレコードまたは Flush 要求時に `log_dropped` (warn) として
////   出力する。
//// - 起動時にキュー/ドロップカウンタをリセットし、自身の Subject/Pid を
////   persistent_term へ登録する。再起動時は新しい Pid で上書きされる。

import gleam/erlang/process.{type Pid, type Subject}
import gleam/int
import gleam/io
import gleam/json
import gleam/list
import gleam/otp/actor
import vectum/clock

pub type Message {
  Record(
    level: String,
    time: String,
    fields: List(#(String, String)),
    dropped: Int,
  )
  Flush(reply: Subject(Bool))
}

@external(erlang, "vectum_log_ffi", "queue_reset")
fn queue_reset() -> Nil

@external(erlang, "vectum_log_ffi", "dropped_reset")
fn dropped_reset() -> Nil

@external(erlang, "vectum_log_ffi", "release")
fn release() -> Nil

@external(erlang, "vectum_log_ffi", "take_dropped")
fn take_dropped() -> Int

@external(erlang, "vectum_log_ffi", "worker_put")
fn worker_put(subject: Subject(Message), pid: Pid) -> Nil

@external(erlang, "vectum_log_ffi", "worker_get")
fn worker_get() -> Result(#(Subject(Message), Pid), Nil)

/// Supervisor 配下で logger actor を起動する。同期モードが既定でも常に起動し、
/// 設定のホットリロードで async=true に切り替えても再起動不要にする。
pub fn start_supervised() -> Result(
  actor.Started(Subject(Message)),
  actor.StartError,
) {
  actor.new_with_initialiser(2000, fn(subject) {
    // 旧ワーカーが死んだ際に残った予約/ドロップは新ワーカーでは処理できない。
    // 登録更新より前に 0 へ戻し、producer が新 Pid へ予約する前に整える。
    queue_reset()
    dropped_reset()
    worker_put(subject, process.self())
    actor.initialised(Nil)
    |> actor.returning(subject)
    |> Ok
  })
  |> actor.on_message(handle)
  |> actor.start
}

fn handle(state: Nil, message: Message) -> actor.Next(Nil, Message) {
  case message {
    Record(level:, time:, fields:, dropped:) -> {
      emit_dropped(dropped)
      write_line(level, time, fields)
      release()
      actor.continue(state)
    }
    Flush(reply) -> {
      emit_dropped(take_dropped())
      process.send(reply, True)
      actor.continue(state)
    }
  }
}

/// 登録済み logger の Pid。未登録なら Error(Nil)。
pub fn worker_pid() -> Result(Pid, Nil) {
  case worker_get() {
    Ok(#(_subject, pid)) -> Ok(pid)
    Error(_) -> Error(Nil)
  }
}

/// 1 行の構造化 JSON ログを既存フォーマットのまま stdout へ書く。
/// キー順は level, time, fields の順で、field 値はすべて文字列。
pub fn write_line(
  level: String,
  time: String,
  fields: List(#(String, String)),
) -> Nil {
  let pairs = [
    #("level", json.string(level)),
    #("time", json.string(time)),
    ..to_json(fields)
  ]
  io.println(json.to_string(json.object(pairs)))
}

/// ドロップ集計行。データ損失の通知なのでレベル設定に関わらず warn で出力する。
pub fn emit_dropped(count: Int) -> Nil {
  case count > 0 {
    True ->
      write_line("warn", clock.now_rfc3339(), [
        #("msg", "log_dropped"),
        #("count", int.to_string(count)),
      ])
    False -> Nil
  }
}

fn to_json(fields: List(#(String, String))) -> List(#(String, json.Json)) {
  list.map(fields, fn(pair) { #(pair.0, json.string(pair.1)) })
}
