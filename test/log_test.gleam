//// 同期/非同期・レベル付きログのテスト。
////
//// - 既定 (同期) の JSON 形式・キー順・時刻形式・レベルフィルタ
//// - 非同期モードの flush、キュー上限 drop-new、ドロップ集計、レベルフィルタ
//// - logger 不在/死亡時の同期フォールバックと flush のタイムアウト境界
//// - 呼び出し時刻の保持とシャットダウンフラッシュ

import gleam/erlang/process
import gleam/int
import gleam/list
import gleam/order
import gleam/otp/actor
import gleam/string
import vectum/clock
import vectum/config
import vectum/log
import vectum/log_worker
import vectum/shutdown

@external(erlang, "log_capture_ffi", "capture")
fn capture_output(body: fn() -> Nil) -> String

@external(erlang, "process_ffi", "suspend")
fn suspend(pid: process.Pid) -> Nil

@external(erlang, "process_ffi", "resume")
fn resume(pid: process.Pid) -> Nil

@external(erlang, "vectum_ffi", "monotonic_ms")
fn monotonic_ms() -> Int

@external(erlang, "vectum_log_ffi", "dropped_count")
fn dropped_count() -> Int

@external(erlang, "vectum_log_ffi", "queue_count")
fn queue_count() -> Int

@external(erlang, "vectum_log_ffi", "queue_reset")
fn queue_reset() -> Nil

@external(erlang, "vectum_log_ffi", "try_reserve")
fn reserve_slot_for_test(queue_limit: Int) -> Bool

@external(erlang, "vectum_log_ffi", "dropped_reset")
fn dropped_reset() -> Nil

fn reset_log() -> Nil {
  log.configure(config.default_log_config())
  log.clear_worker()
  queue_reset()
  dropped_reset()
  Nil
}

fn wait_until(cond: fn() -> Bool, timeout_ms: Int) -> Nil {
  case cond() || timeout_ms <= 0 {
    True -> Nil
    False -> {
      process.sleep(10)
      wait_until(cond, timeout_ms - 10)
    }
  }
}

fn kill_actor(pid: process.Pid) -> Nil {
  process.unlink(pid)
  process.kill(pid)
  wait_until(fn() { !process.is_alive(pid) }, 1000)
  Nil
}

fn stop_logger(pid: process.Pid) -> Nil {
  kill_actor(pid)
  log.clear_worker()
  Nil
}

fn count_occurrences(haystack: String, needle: String) -> Int {
  string.split(haystack, needle) |> list.length |> fn(n) { n - 1 }
}

fn sum_dropped_counts(logs: String) -> Int {
  case string.split(logs, "\"msg\":\"log_dropped\",\"count\":\"") {
    [_first, ..rest] ->
      list.fold(rest, 0, fn(total, part) {
        let assert Ok(#(digits, _rest)) = string.split_once(part, "\"")
        let assert Ok(count) = int.parse(digits)
        total + count
      })
    [] -> 0
  }
}

fn int_range(from: Int, to_exclusive: Int) -> List(Int) {
  int.range(from: from, to: to_exclusive, with: [], run: fn(acc, i) {
    [i, ..acc]
  })
  |> list.reverse
}

fn extract_time(logs: String) -> String {
  let assert Ok(#(_before, after_key)) = string.split_once(logs, "\"time\":\"")
  let assert Ok(#(time, _rest)) = string.split_once(after_key, "\"")
  time
}

fn emit_all() -> Nil {
  log.debug([#("msg", "lvl_debug")])
  log.info([#("msg", "lvl_info")])
  log.warn([#("msg", "lvl_warn")])
  log.error([#("msg", "lvl_error")])
  Nil
}

// ---------------------------------------------------------------------------
// 同期 (既定) ログ
// ---------------------------------------------------------------------------

pub fn sync_log_exact_json_format_and_key_order_test() {
  reset_log()
  let logs =
    capture_output(fn() {
      log.info([
        #("msg", "event_accepted"),
        #("count", "3"),
        #("flag", "true"),
      ])
    })
  assert string.starts_with(logs, "{\"level\":\"info\",\"time\":\"")
  assert string.ends_with(
    logs,
    "\",\"msg\":\"event_accepted\",\"count\":\"3\",\"flag\":\"true\"}\n",
  )
  assert count_occurrences(logs, "\n") == 1
  let time = extract_time(logs)
  assert string.contains(time, "T")
  assert string.ends_with(time, "Z")
  assert string.length(time) >= 20
  // 値はすべて文字列 (数値や bool にしない)。
  assert string.contains(logs, "\"count\":\"3\"")
  assert string.contains(logs, "\"flag\":\"true\"")
  reset_log()
}

pub fn sync_log_level_filter_and_level_names_test() {
  reset_log()
  // info 閾値: debug は出ず、info/warn/error は各自の level 名で出る。
  log.configure(config.LogConfig(config.Info, False, 1024))
  let logs = capture_output(fn() { emit_all() })
  assert !string.contains(logs, "lvl_debug")
  assert string.contains(logs, "{\"level\":\"info\",\"time\":\"")
  assert string.contains(logs, "\"msg\":\"lvl_info\"")
  assert string.contains(logs, "{\"level\":\"warn\",\"time\":\"")
  assert string.contains(logs, "\"msg\":\"lvl_warn\"")
  assert string.contains(logs, "{\"level\":\"error\",\"time\":\"")
  assert string.contains(logs, "\"msg\":\"lvl_error\"")

  // debug 閾値: 全レベルが出る。
  log.configure(config.LogConfig(config.Debug, False, 1024))
  let debug_logs = capture_output(fn() { emit_all() })
  assert string.contains(debug_logs, "{\"level\":\"debug\",\"time\":\"")
  assert string.contains(debug_logs, "\"msg\":\"lvl_debug\"")
  assert count_occurrences(debug_logs, "\n") == 4

  // warn 閾値: debug/info は出ず warn/error のみ。
  log.configure(config.LogConfig(config.Warn, False, 1024))
  let warn_logs = capture_output(fn() { emit_all() })
  assert !string.contains(warn_logs, "lvl_debug")
  assert !string.contains(warn_logs, "lvl_info")
  assert string.contains(warn_logs, "lvl_warn")
  assert string.contains(warn_logs, "lvl_error")
  assert count_occurrences(warn_logs, "\n") == 2

  // error 閾値: それ未満は時刻取得も出力もされない。
  log.configure(config.LogConfig(config.Error, False, 1024))
  let error_logs =
    capture_output(fn() {
      log.debug([#("msg", "lvl_debug")])
      log.info([#("msg", "lvl_info")])
      log.warn([#("msg", "lvl_warn")])
      log.error([#("msg", "lvl_error")])
    })
  assert !string.contains(error_logs, "lvl_debug")
  assert !string.contains(error_logs, "lvl_info")
  assert !string.contains(error_logs, "lvl_warn")
  assert string.contains(error_logs, "lvl_error")
  assert count_occurrences(error_logs, "\n") == 1
  reset_log()
}

pub fn lifecycle_info_bypasses_level_filter_sync_test() {
  reset_log()
  log.configure(config.LogConfig(config.Error, False, 1024))
  let logs =
    capture_output(fn() {
      log.debug([#("msg", "filtered_debug")])
      log.info([#("msg", "filtered_info")])
      log.warn([#("msg", "filtered_warn")])
      log.lifecycle_info([#("msg", "config_reloaded"), #("count", "2")])
      log.error([#("msg", "normal_error")])
    })
  assert !string.contains(logs, "filtered_debug")
  assert !string.contains(logs, "filtered_info")
  assert !string.contains(logs, "filtered_warn")
  assert count_occurrences(logs, "\"msg\":\"config_reloaded\"") == 1
  assert count_occurrences(logs, "\n") == 2
  // lifecycle_info も通常の info と同じ JSON 形式・level 名で出力する。
  assert string.contains(logs, "{\"level\":\"info\",\"time\":\"")
  assert string.contains(
    logs,
    "\",\"msg\":\"config_reloaded\",\"count\":\"2\"}\n{\"level\":\"error\"",
  )
  // 通常ログのレベルは変わらず error のまま。
  assert string.contains(logs, "\"msg\":\"normal_error\"")
  reset_log()
}

pub fn sync_flush_is_noop_true_test() {
  reset_log()
  log.configure(config.LogConfig(config.Info, False, 1024))
  assert log.flush(0) == True
  assert log.flush(10) == True
  reset_log()
}

// ---------------------------------------------------------------------------
// 非同期ログ
// ---------------------------------------------------------------------------

pub fn async_log_flushes_with_level_filter_and_json_format_test() {
  reset_log()
  let logs =
    capture_output(fn() {
      log.configure(config.LogConfig(config.Warn, True, 16))
      let assert Ok(actor.Started(pid:, ..)) = log_worker.start_supervised()
      log.debug([#("msg", "async_debug")])
      log.info([#("msg", "async_info")])
      log.warn([#("msg", "async_warn"), #("n", "1")])
      log.error([#("msg", "async_error"), #("n", "2")])
      assert log.flush(2000) == True
      assert queue_count() == 0
      assert dropped_count() == 0
      stop_logger(pid)
    })
  assert !string.contains(logs, "async_debug")
  assert !string.contains(logs, "async_info")
  assert string.contains(logs, "{\"level\":\"warn\",\"time\":\"")
  assert string.contains(logs, "\",\"msg\":\"async_warn\",\"n\":\"1\"}\n")
  assert string.contains(logs, "{\"level\":\"error\",\"time\":\"")
  assert string.contains(logs, "\",\"msg\":\"async_error\",\"n\":\"2\"}\n")
  assert count_occurrences(logs, "\n") == 2
  let time = extract_time(logs)
  assert string.contains(time, "T") && string.ends_with(time, "Z")
  reset_log()
}

pub fn async_time_captured_at_call_test() {
  reset_log()
  let after_subject = process.new_subject()
  let logs =
    capture_output(fn() {
      log.configure(config.LogConfig(config.Info, True, 8))
      let assert Ok(actor.Started(pid:, ..)) = log_worker.start_supervised()
      suspend(pid)
      log.info([#("msg", "timed_async")])
      process.sleep(80)
      process.send(after_subject, clock.now_rfc3339())
      resume(pid)
      assert log.flush(2000) == True
      stop_logger(pid)
    })
  let assert Ok(after_time) = process.receive(after_subject, 1000)
  let record_time = extract_time(logs)
  // 時刻は logger が処理した時点ではなく呼び出し時点で取得されている。
  assert string.compare(record_time, after_time) == order.Lt
  reset_log()
}

pub fn async_drop_new_when_full_and_emit_log_dropped_on_next_record_test() {
  reset_log()
  let logs =
    capture_output(fn() {
      log.configure(config.LogConfig(config.Info, True, 3))
      let assert Ok(actor.Started(pid:, ..)) = log_worker.start_supervised()
      suspend(pid)
      list.each([1, 2, 3, 4, 5], fn(i) {
        log.info([#("msg", "fill"), #("i", int.to_string(i))])
      })
      assert queue_count() == 3
      assert dropped_count() == 2
      resume(pid)
      wait_until(fn() { queue_count() == 0 }, 2000)
      assert queue_count() == 0
      // 次のレコードにドロップ数を載せて log_dropped を出させる。
      log.info([#("msg", "after_drop")])
      assert log.flush(2000) == True
      assert queue_count() == 0
      assert dropped_count() == 0
      stop_logger(pid)
    })
  assert string.contains(logs, "\"msg\":\"fill\",\"i\":\"1\"")
  assert string.contains(logs, "\"msg\":\"fill\",\"i\":\"2\"")
  assert string.contains(logs, "\"msg\":\"fill\",\"i\":\"3\"")
  assert !string.contains(logs, "\"i\":\"4\"")
  assert !string.contains(logs, "\"i\":\"5\"")
  assert string.contains(logs, "{\"level\":\"warn\",\"time\":\"")
  assert string.contains(logs, "\"msg\":\"log_dropped\",\"count\":\"2\"")
  assert string.contains(logs, "\"msg\":\"after_drop\"")
  // ドロップ警告は次のレコードより前に出る。
  let assert Ok(#(_before, after_drop_msg)) =
    string.split_once(logs, "\"msg\":\"log_dropped\"")
  assert string.contains(after_drop_msg, "\"msg\":\"after_drop\"")
  reset_log()
}

pub fn async_flush_emits_pending_drop_summary_test() {
  reset_log()
  let logs =
    capture_output(fn() {
      log.configure(config.LogConfig(config.Info, True, 2))
      let assert Ok(actor.Started(pid:, ..)) = log_worker.start_supervised()
      suspend(pid)
      log.info([#("msg", "q1")])
      log.info([#("msg", "q2")])
      log.info([#("msg", "q3_dropped")])
      assert queue_count() == 2
      assert dropped_count() == 1
      resume(pid)
      assert log.flush(2000) == True
      assert queue_count() == 0
      assert dropped_count() == 0
      stop_logger(pid)
    })
  assert string.contains(logs, "\"msg\":\"q1\"")
  assert string.contains(logs, "\"msg\":\"q2\"")
  assert !string.contains(logs, "\"msg\":\"q3_dropped\"")
  assert string.contains(logs, "\"msg\":\"log_dropped\",\"count\":\"1\"")
  reset_log()
}

pub fn async_concurrent_producers_respect_queue_bound_test() {
  reset_log()
  let logs =
    capture_output(fn() {
      log.configure(config.LogConfig(config.Info, True, 4))
      let assert Ok(actor.Started(pid:, ..)) = log_worker.start_supervised()
      suspend(pid)
      let done = process.new_subject()
      list.each(int_range(1, 21), fn(producer) {
        let _ =
          process.spawn(fn() {
            list.each(int_range(1, 6), fn(i) {
              log.info([
                #("msg", "concurrent"),
                #("p", int.to_string(producer)),
                #("i", int.to_string(i)),
              ])
            })
            process.send(done, producer)
            Nil
          })
        Nil
      })
      // 全 producer がブロックせず戻る。
      list.each(int_range(1, 21), fn(_) {
        let assert Ok(_producer) = process.receive(done, 2000)
        Nil
      })
      assert queue_count() == 4
      // ドロップ数は次レコードに同梱される分と未出力カウンタに分かれる。
      assert dropped_count() >= 0 && dropped_count() <= 96
      resume(pid)
      assert log.flush(2000) == True
      assert queue_count() == 0
      stop_logger(pid)
    })
  assert count_occurrences(logs, "\"msg\":\"concurrent\"") == 4
  // 同時実行でも drop と記録済みの合計は 100 - 4 = 96 で欠落しない。
  assert sum_dropped_counts(logs) == 96
  reset_log()
}

pub fn async_fallback_sync_when_logger_unavailable_or_dead_test() {
  reset_log()
  log.configure(config.LogConfig(config.Info, True, 8))
  // 未登録 (RootSupervisor 起動前など): 同期出力へフォールバック。
  let no_worker_logs =
    capture_output(fn() {
      log.info([#("msg", "fallback_no_worker")])
      assert log.flush(100) == False
    })
  assert string.contains(no_worker_logs, "{\"level\":\"info\",\"time\":\"")
  assert string.contains(no_worker_logs, "\"msg\":\"fallback_no_worker\"")
  assert count_occurrences(no_worker_logs, "\n") == 1

  // 登録済み Pid が死亡 (再起動ギャップ相当): 同期出力へフォールバック。
  let dead_logs =
    capture_output(fn() {
      let assert Ok(actor.Started(pid:, ..)) = log_worker.start_supervised()
      kill_actor(pid)
      let before = monotonic_ms()
      log.info([#("msg", "fallback_dead_worker")])
      assert log.flush(100) == False
      assert monotonic_ms() - before < 1000
      assert queue_count() == 0
    })
  assert string.contains(dead_logs, "\"msg\":\"fallback_dead_worker\"")
  assert count_occurrences(dead_logs, "\n") == 1
  log.clear_worker()
  reset_log()
}

pub fn lifecycle_info_async_honors_queue_worker_fallback_and_drops_test() {
  reset_log()
  let logs =
    capture_output(fn() {
      // error 閾値でも lifecycle info は async 経路で出力される。
      log.configure(config.LogConfig(config.Error, True, 2))
      // worker 未登録時は同期フォールバックし、失わない。
      log.lifecycle_info([#("msg", "lifecycle_no_worker")])
      assert queue_count() == 0
      assert dropped_count() == 0

      let assert Ok(actor.Started(pid:, ..)) = log_worker.start_supervised()
      suspend(pid)
      log.lifecycle_info([#("msg", "lifecycle_queued_1")])
      log.lifecycle_info([#("msg", "lifecycle_queued_2")])
      assert queue_count() == 2
      // queue_limit=2 を超える 3 件目は drop-new。
      log.lifecycle_info([#("msg", "lifecycle_dropped")])
      assert queue_count() == 2
      assert dropped_count() == 1
      // 通常の info/warn は error 閾値で引き続き抑制される。
      log.info([#("msg", "filtered_info")])
      log.warn([#("msg", "filtered_warn")])
      assert queue_count() == 2

      resume(pid)
      assert log.flush(2000) == True
      assert queue_count() == 0
      assert dropped_count() == 0
      stop_logger(pid)
    })
  assert count_occurrences(logs, "\n") == 4
  assert string.contains(logs, "\"msg\":\"lifecycle_no_worker\"")
  assert string.contains(logs, "\"msg\":\"lifecycle_queued_1\"")
  assert string.contains(logs, "\"msg\":\"lifecycle_queued_2\"")
  assert !string.contains(logs, "lifecycle_dropped")
  assert !string.contains(logs, "filtered_info")
  assert !string.contains(logs, "filtered_warn")
  assert count_occurrences(logs, "\"level\":\"info\",\"time\":\"") == 3
  assert string.contains(logs, "{\"level\":\"warn\",\"time\":\"")
  assert string.contains(logs, "\",\"msg\":\"log_dropped\",\"count\":\"1\"}")
  let assert Ok(#(_before_no_worker, after_no_worker)) =
    string.split_once(logs, "\"msg\":\"lifecycle_no_worker\"")
  let assert Ok(#(_before_queued1, after_queued1)) =
    string.split_once(after_no_worker, "\"msg\":\"lifecycle_queued_1\"")
  let assert Ok(#(between_queue, after_queue2)) =
    string.split_once(after_queued1, "\"msg\":\"lifecycle_queued_2\"")
  assert !string.contains(between_queue, "log_dropped")
  assert string.contains(after_queued1, "\"msg\":\"lifecycle_queued_2\"")
  assert string.contains(after_queue2, "\"msg\":\"log_dropped\"")
  reset_log()
}

pub fn lifecycle_info_async_keeps_fifo_order_with_normal_records_test() {
  reset_log()
  let logs =
    capture_output(fn() {
      log.configure(config.LogConfig(config.Warn, True, 8))
      let assert Ok(actor.Started(pid:, ..)) = log_worker.start_supervised()
      log.lifecycle_info([#("msg", "lifecycle_before")])
      log.info([#("msg", "normal_info_filtered")])
      log.warn([#("msg", "normal_warn_between")])
      log.lifecycle_info([#("msg", "lifecycle_after")])
      assert log.flush(2000) == True
      stop_logger(pid)
    })
  assert count_occurrences(logs, "\n") == 3
  assert !string.contains(logs, "normal_info_filtered")
  assert string.contains(logs, "\"msg\":\"lifecycle_before\"")
  assert string.contains(logs, "\"msg\":\"normal_warn_between\"")
  assert string.contains(logs, "\"msg\":\"lifecycle_after\"")
  let assert Ok(#(_before_lifecycle, after_lifecycle)) =
    string.split_once(logs, "\"msg\":\"lifecycle_before\"")
  let assert Ok(#(between_warn, after_warn)) =
    string.split_once(after_lifecycle, "\"msg\":\"normal_warn_between\"")
  assert !string.contains(between_warn, "lifecycle_after")
  assert string.contains(after_warn, "\"msg\":\"lifecycle_after\"")
  assert count_occurrences(logs, "\"level\":\"info\",\"time\":\"") == 2
  reset_log()
}

pub fn async_flush_timeout_is_bounded_and_emits_pending_drops_test() {
  reset_log()
  let logs =
    capture_output(fn() {
      log.configure(config.LogConfig(config.Info, True, 1))
      let assert Ok(actor.Started(pid:, ..)) = log_worker.start_supervised()
      suspend(pid)
      log.info([#("msg", "slow_record")])
      log.info([#("msg", "dropped_while_suspended")])
      assert queue_count() == 1
      assert dropped_count() == 1
      let before = monotonic_ms()
      let flushed = log.flush(100)
      let elapsed = monotonic_ms() - before
      assert flushed == False
      assert elapsed >= 50 && elapsed < 1500
      // タイムアウト経路でも未出力のドロップ集計を同期出力して 0 に戻す。
      assert dropped_count() == 0
      resume(pid)
      assert log.flush(2000) == True
      stop_logger(pid)
    })
  assert string.contains(logs, "\"msg\":\"slow_record\"")
  assert string.contains(logs, "\"msg\":\"log_dropped\",\"count\":\"1\"")
  assert !string.contains(logs, "\"msg\":\"dropped_while_suspended\"")
  reset_log()
}

pub fn async_flush_dead_worker_emits_pending_drops_test() {
  reset_log()
  let logs =
    capture_output(fn() {
      log.configure(config.LogConfig(config.Info, True, 2))
      let assert Ok(actor.Started(pid:, ..)) = log_worker.start_supervised()
      suspend(pid)
      log.info([#("msg", "queued")])
      log.info([#("msg", "queued2")])
      log.info([#("msg", "dropped")])
      assert dropped_count() == 1
      kill_actor(pid)
      assert log.flush(100) == False
      assert dropped_count() == 0
    })
  assert string.contains(logs, "\"msg\":\"log_dropped\",\"count\":\"1\"")
  assert !string.contains(logs, "\"msg\":\"queued\"")
  log.clear_worker()
  queue_reset()
  reset_log()
}

pub fn async_to_sync_configure_drains_queue_before_sync_write_test() {
  reset_log()
  let logs =
    capture_output(fn() {
      log.configure(config.LogConfig(config.Info, True, 8))
      let assert Ok(actor.Started(pid:, ..)) = log_worker.start_supervised()
      log.info([#("msg", "queued_hello")])
      log.info([#("msg", "queued_world")])
      log.configure(config.LogConfig(config.Info, False, 8))
      assert queue_count() == 0
      log.info([#("msg", "sync_after")])
      assert log.flush(2000) == True
      assert queue_count() == 0
      stop_logger(pid)
    })
  assert count_occurrences(logs, "\n") == 3
  let assert Ok(#(_before, rest)) =
    string.split_once(logs, "\"msg\":\"queued_hello\"")
  assert string.contains(rest, "\"msg\":\"queued_world\"")
  let assert Ok(#(_before2, rest2)) =
    string.split_once(rest, "\"msg\":\"queued_world\"")
  assert string.contains(rest2, "\"msg\":\"sync_after\"")
  reset_log()
}

pub fn async_to_sync_suspended_worker_serializes_queue_and_sync_flush_test() {
  reset_log()
  let logs =
    capture_output(fn() {
      log.configure(config.LogConfig(config.Info, True, 8))
      let assert Ok(actor.Started(pid:, ..)) = log_worker.start_supervised()
      suspend(pid)
      log.info([#("msg", "queued_one")])
      log.info([#("msg", "queued_two")])
      assert queue_count() == 2
      // configure cannot drain a suspended worker, but must preserve the
      // queued reservations for sync flush.
      log.configure(config.LogConfig(config.Info, False, 8))
      assert queue_count() == 2
      // A sync record must serialize behind the pending async queue.
      log.info([#("msg", "sync_after")])
      assert queue_count() == 3
      resume(pid)
      assert log.flush(2000) == True
      assert queue_count() == 0
      stop_logger(pid)
    })
  assert count_occurrences(logs, "\n") == 3
  let assert Ok(#(_before, rest)) =
    string.split_once(logs, "\"msg\":\"queued_one\"")
  assert string.contains(rest, "\"msg\":\"queued_two\"")
  let assert Ok(#(_before2, rest2)) =
    string.split_once(rest, "\"msg\":\"queued_two\"")
  assert string.contains(rest2, "\"msg\":\"sync_after\"")
  reset_log()
}

pub fn finish_shutdown_flushes_after_async_to_sync_reload_test() {
  reset_log()
  let logs =
    capture_output(fn() {
      log.configure(config.LogConfig(config.Info, True, 8))
      let assert Ok(actor.Started(pid:, ..)) = log_worker.start_supervised()
      suspend(pid)
      log.info([#("msg", "queued_before_shutdown_reload")])
      assert queue_count() == 1
      log.configure(config.LogConfig(config.Info, False, 8))
      assert queue_count() == 1
      resume(pid)
      shutdown.finish_shutdown(monotonic_ms() + 1000)
      assert queue_count() == 0
      stop_logger(pid)
    })
  assert count_occurrences(logs, "queued_before_shutdown_reload") == 1
  let assert Ok(#(_before, rest)) =
    string.split_once(logs, "\"msg\":\"queued_before_shutdown_reload\"")
  assert string.contains(rest, "\"msg\":\"shutdown_complete\"")
  reset_log()
}

pub fn async_to_sync_reload_serializes_reserved_record_before_sync_write_test() {
  reset_log()
  let logs =
    capture_output(fn() {
      log.configure(config.LogConfig(config.Info, True, 8))
      let assert Ok(actor.Started(pid:, data: subject)) =
        log_worker.start_supervised()
      // Simulate a producer preempted after try_reserve but before
      // process.send(Record): the reservation is visible, the record is not
      // in the worker mailbox yet.
      assert reserve_slot_for_test(8) == True
      assert queue_count() == 1
      let reload_done = process.new_subject()
      let _ =
        process.spawn_unlinked(fn() {
          log.configure(config.LogConfig(config.Info, False, 8))
          log.info([#("msg", "sync_after_reload")])
          process.send(reload_done, True)
          Nil
        })
      // Let configure/sync write reach the Flush barrier while the
      // reservation is still outstanding.
      process.sleep(80)
      process.send(
        subject,
        log_worker.Record(
          level: "info",
          time: clock.now_rfc3339(),
          fields: [#("msg", "reserved_async")],
          dropped: 0,
        ),
      )
      let assert Ok(True) = process.receive(reload_done, 2000)
      assert log.flush(2000) == True
      assert queue_count() == 0
      stop_logger(pid)
    })
  assert count_occurrences(logs, "\n") == 2
  let assert Ok(#(_before, rest)) =
    string.split_once(logs, "\"msg\":\"reserved_async\"")
  assert string.contains(rest, "\"msg\":\"sync_after_reload\"")
  reset_log()
}

pub fn sync_flush_does_not_return_true_with_pending_reservation_test() {
  reset_log()
  let logs =
    capture_output(fn() {
      log.configure(config.LogConfig(config.Info, False, 8))
      let assert Ok(actor.Started(pid:, data: subject)) =
        log_worker.start_supervised()
      assert reserve_slot_for_test(8) == True
      assert queue_count() == 1
      let started = monotonic_ms()
      let early = log.flush(50)
      let elapsed = monotonic_ms() - started
      assert early == False
      assert queue_count() == 1
      assert elapsed >= 30 && elapsed < 1000
      // Delayed producer finally delivers its Record; worker releases the slot.
      process.send(
        subject,
        log_worker.Record(
          level: "info",
          time: clock.now_rfc3339(),
          fields: [#("msg", "reserved_flushed")],
          dropped: 0,
        ),
      )
      assert log.flush(2000) == True
      assert queue_count() == 0
      stop_logger(pid)
    })
  assert string.contains(logs, "\"msg\":\"reserved_flushed\"")
  reset_log()
}

// ---------------------------------------------------------------------------
// シャットダウン連携
// ---------------------------------------------------------------------------

pub fn finish_shutdown_flushes_queued_async_logs_test() {
  reset_log()
  let logs =
    capture_output(fn() {
      log.configure(config.LogConfig(config.Info, True, 8))
      let assert Ok(actor.Started(pid:, ..)) = log_worker.start_supervised()
      log.info([#("msg", "queued_before_shutdown")])
      // flush を明示せず shutdown の後処理だけで書き出されること。
      shutdown.finish_shutdown(monotonic_ms() + 1000)
      assert queue_count() == 0
      stop_logger(pid)
    })
  assert string.contains(logs, "\"msg\":\"queued_before_shutdown\"")
  assert string.contains(logs, "\"msg\":\"shutdown_complete\"")
  let assert Ok(#(_before, after_pre)) =
    string.split_once(logs, "queued_before_shutdown")
  assert string.contains(after_pre, "shutdown_complete")
  reset_log()
}

pub fn finish_shutdown_with_expired_grace_is_bounded_test() {
  reset_log()
  let elapsed_subject = process.new_subject()
  capture_output(fn() {
    log.configure(config.LogConfig(config.Info, True, 4))
    let assert Ok(actor.Started(pid:, ..)) = log_worker.start_supervised()
    suspend(pid)
    let before = monotonic_ms()
    // 猶予切れ: flush(0) は待たずに戻る。
    shutdown.finish_shutdown(monotonic_ms() - 10)
    process.send(elapsed_subject, monotonic_ms() - before)
    kill_actor(pid)
  })
  let assert Ok(elapsed) = process.receive(elapsed_subject, 1000)
  assert elapsed < 500
  log.clear_worker()
  queue_reset()
  reset_log()
}
