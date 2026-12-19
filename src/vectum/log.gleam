//// 構造化 JSON ログ。既定は同期出力で、既存フォーマット
//// (`level`, `time`, fields の順、全値文字列、1 行 1 JSON) を維持する。
////
//// - `[log] level` は debug(0) < info(1) < warn(2) < error(3) の閾値。
////   フィルタは時刻取得・JSON 生成より前の呼出側で行う。
//// - `lifecycle_info` は設定リロード成功など常に観測すべきライフサイクル
////   イベント専用の unfiltered info 経路。レベルフィルタだけを迂回し、
////   sync/async・queue_limit・worker fallback・ドロップ会計・JSON 形式は
////   通常の info と同一経路を使う。
//// - `async = false` (既定) は呼出プロセスから直接 `io.println` する。
//// - `async = true` は logger actor へ送る。キューは atomics で
////   `queue_limit` まで予約し、満杯なら drop-new (ブロックしない)。
////   ドロップは次のレコードまたは flush 時に `log_dropped` として出す。
////   logger が未登録/死亡中は同期出力へフォールバックし、ログを失わない。
//// - `flush` は呼出順の後続メッセージを待つ。主にテストと shutdown 用。

import gleam/erlang/process
import gleam/int
import vectum/clock
import vectum/config.{type LogConfig, type LogLevel}
import vectum/log_worker

@external(erlang, "vectum_log_ffi", "configure")
fn configure_external(rank: Int, async: Bool, queue_limit: Int) -> Nil

@external(erlang, "vectum_log_ffi", "config_get")
fn config_get() -> #(Int, Bool, Int)

@external(erlang, "vectum_log_ffi", "try_reserve")
fn try_reserve(queue_limit: Int) -> Bool

@external(erlang, "vectum_log_ffi", "release")
fn release() -> Nil

@external(erlang, "vectum_log_ffi", "record_drop")
fn record_drop() -> Nil

@external(erlang, "vectum_log_ffi", "take_dropped")
fn take_dropped() -> Int

@external(erlang, "vectum_log_ffi", "queue_count")
fn queue_count() -> Int

@external(erlang, "vectum_log_ffi", "dropped_count")
fn dropped_count() -> Int

@external(erlang, "vectum_ffi", "monotonic_ms")
fn monotonic_ms() -> Int

/// 同期書き出し/configure が旧非同期キューを待つ上限。logger が停止・
/// suspend されていてもここで打ち切り、呼び出し側をブロックし続けない。
const sync_drain_timeout_ms = 200

@external(erlang, "vectum_log_ffi", "worker_get")
fn worker_get() -> Result(
  #(process.Subject(log_worker.Message), process.Pid),
  Nil,
)

@external(erlang, "vectum_log_ffi", "worker_alive")
fn worker_alive(pid: process.Pid) -> Bool

/// 登録済み logger worker を消す(テストの隔離用)。
@external(erlang, "vectum_log_ffi", "worker_clear")
pub fn clear_worker() -> Nil

/// `[log]` 設定を適用する。ホットリロードからも呼ばれる。
/// 既存の予約カウンタは維持する(処理中のレコードの解放と整合させるため)。
/// async→sync の切替時は、旧 async キューを先に排水して新規同期レコードが
/// 追い越さないようにする(worker が停止/suspend 中なら上限時間で打ち切り、
/// 後続の同期書き出し・flush が順序を保って排水する)。
pub fn configure(config: LogConfig) -> Nil {
  let #(_, was_async, _) = config_get()
  case was_async && !config.async {
    True -> {
      let _ = drain_sync_backlog(sync_drain_timeout_ms)
      Nil
    }
    False -> Nil
  }
  configure_external(level_rank(config.level), config.async, config.queue_limit)
}

pub fn debug(fields: List(#(String, String))) -> Nil {
  emit(config.Debug, fields)
}

pub fn info(fields: List(#(String, String))) -> Nil {
  emit(config.Info, fields)
}

/// 設定リロード成功など、`[log].level` に関係なく info で必ず記録する
/// ライフサイクルイベント用ログ。レベルフィルタだけを迂回し、現在の
/// sync/async 設定・queue_limit・worker fallback・ドロップ会計・JSON 形式を
/// 通常の info と共有する。
pub fn lifecycle_info(fields: List(#(String, String))) -> Nil {
  let #(_, async, queue_limit) = config_get()
  emit_enabled(config.Info, fields, async, queue_limit)
}

pub fn warn(fields: List(#(String, String))) -> Nil {
  emit(config.Warn, fields)
}

pub fn error(fields: List(#(String, String))) -> Nil {
  emit(config.Error, fields)
}

fn emit(level: LogLevel, fields: List(#(String, String))) -> Nil {
  let rank = level_rank(level)
  let #(configured_rank, async, queue_limit) = config_get()
  case rank >= configured_rank {
    False -> Nil
    True -> emit_enabled(level, fields, async, queue_limit)
  }
}

fn emit_enabled(
  level: LogLevel,
  fields: List(#(String, String)),
  async: Bool,
  queue_limit: Int,
) -> Nil {
  case async {
    False -> write_sync(level, fields)
    True -> emit_async(level, fields, queue_limit)
  }
}

fn emit_async(
  level: LogLevel,
  fields: List(#(String, String)),
  queue_limit: Int,
) -> Nil {
  case async_configured() {
    False -> write_sync(level, fields)
    True ->
      case worker_get() {
        Error(_) -> write_fallback(level, fields)
        Ok(#(subject, pid)) ->
          case worker_alive(pid) {
            False -> write_fallback(level, fields)
            True ->
              case try_reserve(queue_limit) {
                False ->
                  case async_configured() {
                    True -> record_drop()
                    False -> write_sync(level, fields)
                  }
                True ->
                  // 予約直後に設定が同期へ切り替わった場合は枠を返して
                  // 同期出力へ倒す。非同期のままなら、予約後にワーカーが
                  // 死んでいれば同じく枠を返してフォールバックする。
                  case async_configured() {
                    False -> {
                      release()
                      write_sync(level, fields)
                    }
                    True ->
                      case worker_alive(pid) {
                        False -> {
                          release()
                          write_fallback(level, fields)
                        }
                        True -> {
                          let time = clock.now_rfc3339()
                          let dropped = take_dropped()
                          process.send(
                            subject,
                            log_worker.Record(
                              level: level_name(level),
                              time:,
                              fields:,
                              dropped:,
                            ),
                          )
                          Nil
                        }
                      }
                  }
              }
          }
      }
  }
}

fn async_configured() -> Bool {
  let #(_, async, _) = config_get()
  async
}

fn write_sync(level: LogLevel, fields: List(#(String, String))) -> Nil {
  let time = clock.now_rfc3339()
  case queue_count() > 0 {
    False -> {
      emit_pending_drops()
      log_worker.write_line(level_name(level), time, fields)
    }
    True ->
      case drain_sync_backlog(sync_drain_timeout_ms) {
        True -> {
          emit_pending_drops()
          log_worker.write_line(level_name(level), time, fields)
        }
        False ->
          case live_worker() {
            Ok(#(subject, _pid)) ->
              enqueue_sync_record(subject, level, time, fields)
            Error(_) -> log_worker.write_line(level_name(level), time, fields)
          }
      }
  }
}

/// Old async records are already queued in the logger worker mailbox. If the
/// worker cannot drain within timeout_ms (e.g. suspended), enqueue the new
/// synchronous record behind them through the same worker so it cannot
/// overtake the backlog; flush then drains everything in FIFO order.
fn enqueue_sync_record(
  subject: process.Subject(log_worker.Message),
  level: LogLevel,
  time: String,
  fields: List(#(String, String)),
) -> Nil {
  let _ = try_reserve(2_147_483_647)
  let dropped = take_dropped()
  process.send(
    subject,
    log_worker.Record(level: level_name(level), time:, fields:, dropped:),
  )
  Nil
}

fn write_fallback(level: LogLevel, fields: List(#(String, String))) -> Nil {
  write_sync(level, fields)
}

/// 非同期ログをフラッシュする。非同期モードでは Flush 要求を送り、呼出
/// プロセスがそれ以前に送ったレコードの処理完了を timeout_ms まで待つ。
/// 同期モードでも旧非同期キューが残っていれば worker が生きている限り
/// Flush で排水する。保留が無い/worker 不要のときは追加依存なしで True。
/// logger 不在/死亡/タイムアウトは未出力のドロップ集計を同期出力して
/// False を返す(非同期モードではブロックは timeout 以内)。
pub fn flush(timeout_ms: Int) -> Bool {
  case config_get() {
    #(_, True, _) ->
      case worker_get() {
        Error(_) -> flush_unavailable()
        Ok(#(subject, pid)) ->
          case worker_alive(pid) {
            False -> flush_unavailable()
            True -> flush_worker(subject, pid, timeout_ms)
          }
      }
    #(_, False, _) -> flush_sync(timeout_ms)
  }
}

fn flush_sync(timeout_ms: Int) -> Bool {
  case queue_count() > 0 {
    False -> {
      emit_pending_drops()
      True
    }
    True -> {
      let deadline = monotonic_ms() + int.max(timeout_ms, 0)
      case live_worker() {
        Error(_) -> {
          emit_pending_drops()
          False
        }
        Ok(#(subject, pid)) ->
          case flush_worker(subject, pid, remaining_ms(deadline)) {
            False -> False
            True ->
              case wait_queue_empty(pid, deadline) {
                True -> {
                  emit_pending_drops()
                  True
                }
                False -> {
                  emit_pending_drops()
                  False
                }
              }
          }
      }
    }
  }
}

/// Drain any old async reservations via the worker if it is alive. A Flush
/// barrier only proves that records already delivered to the mailbox were
/// processed; a producer preempted between try_reserve and process.send(Record)
/// can still hold a reservation that the barrier overtook. Keep waiting
/// (bounded by timeout_ms) until queue_count reaches 0 so the delayed record
/// is written before any synchronous line. Emits pending drop summaries itself
/// when the worker is missing/dead. Never blocks longer than timeout_ms.
/// A producer that dies between reservation and send cannot release its slot
/// (the atomics counter has no owner identity), so the count can remain
/// positive until the worker restarts; callers stay bounded by timeout_ms
/// instead of blocking forever.
fn drain_sync_backlog(timeout_ms: Int) -> Bool {
  case queue_count() > 0 || dropped_count() > 0 {
    False -> True
    True -> {
      let deadline = monotonic_ms() + int.max(timeout_ms, 0)
      case live_worker() {
        Error(_) -> {
          emit_pending_drops()
          queue_count() == 0
        }
        Ok(#(subject, pid)) ->
          case flush_worker(subject, pid, remaining_ms(deadline)) {
            False -> False
            True ->
              case wait_queue_empty(pid, deadline) {
                True -> True
                False -> {
                  emit_pending_drops()
                  False
                }
              }
          }
      }
    }
  }
}

fn wait_queue_empty(pid: process.Pid, deadline_ms: Int) -> Bool {
  case queue_count() == 0 {
    True -> True
    False ->
      case worker_alive(pid) {
        False -> False
        True ->
          case monotonic_ms() >= deadline_ms {
            True -> False
            False -> {
              process.sleep(5)
              wait_queue_empty(pid, deadline_ms)
            }
          }
      }
  }
}

fn remaining_ms(deadline_ms: Int) -> Int {
  int.max(deadline_ms - monotonic_ms(), 0)
}

fn live_worker() -> Result(
  #(process.Subject(log_worker.Message), process.Pid),
  Nil,
) {
  case worker_get() {
    Error(_) -> Error(Nil)
    Ok(#(subject, pid)) ->
      case worker_alive(pid) {
        True -> Ok(#(subject, pid))
        False -> Error(Nil)
      }
  }
}

type FlushOutcome {
  Flushed
  NotFlushed
}

fn flush_worker(
  subject: process.Subject(log_worker.Message),
  pid: process.Pid,
  timeout_ms: Int,
) -> Bool {
  // Flush の返信は使い捨ての relay プロセスが受け取る。タイムアウト後に
  // logger が遅れて返信しても、呼出プロセスのメールボックスへ未処理の
  // メッセージを残さない(テスト間で mailbox を共有する場合の隔離)。
  let handshake = process.new_subject()
  let relay_pid =
    process.spawn_unlinked(fn() {
      let reply = process.new_subject()
      process.send(handshake, reply)
      let _ = process.receive_forever(reply)
      Nil
    })
  case process.receive(handshake, 1000) {
    Error(_) -> {
      process.kill(relay_pid)
      emit_pending_drops()
      False
    }
    Ok(reply) -> {
      let relay_monitor = process.monitor(relay_pid)
      let logger_monitor = process.monitor(pid)
      // Flush は呼出プロセス自身が送る。同一 sender → receiver の順序保証で、
      // 直前までのログレコードが Flush より先に処理される。
      process.send(subject, log_worker.Flush(reply))
      let selector =
        process.new_selector()
        |> process.select_specific_monitor(relay_monitor, fn(down) {
          case down {
            process.ProcessDown(reason: process.Normal, ..) -> Flushed
            _ -> NotFlushed
          }
        })
        |> process.select_specific_monitor(logger_monitor, fn(_) { NotFlushed })
      let outcome = process.selector_receive(selector, int.max(timeout_ms, 0))
      process.demonitor_process(relay_monitor)
      process.demonitor_process(logger_monitor)
      process.kill(relay_pid)
      case outcome {
        Ok(Flushed) -> True
        _ -> {
          emit_pending_drops()
          False
        }
      }
    }
  }
}

fn flush_unavailable() -> Bool {
  emit_pending_drops()
  False
}

fn emit_pending_drops() -> Nil {
  case take_dropped() {
    count if count > 0 -> log_worker.emit_dropped(count)
    _ -> Nil
  }
}

fn level_rank(level: LogLevel) -> Int {
  case level {
    config.Debug -> 0
    config.Info -> 1
    config.Warn -> 2
    config.Error -> 3
  }
}

fn level_name(level: LogLevel) -> String {
  case level {
    config.Debug -> "debug"
    config.Info -> "info"
    config.Warn -> "warn"
    config.Error -> "error"
  }
}
