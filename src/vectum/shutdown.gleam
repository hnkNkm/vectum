//// Graceful shutdown の調整。
////
//// - 受付停止フラグ(persistent_term):Ingress と dispatcher が参照する
//// - 実行中配送ワーカー / in-flight POST 受付 / 非同期タスク(自動 prune 等)の
////   カウンタ:終了時に完了を待つために使う
//// - SIGTERM / SIGINT の graceful shutdown と SIGHUP の設定 reload ハンドラのインストール
////
//// ワーカーが panic してカウンタを減らし忘れた場合でも、猶予時間で打ち切り
//// になるため終了は止まらない。

import gleam/erlang/process
import gleam/int
import vectum/env
import vectum/log

@external(erlang, "vectum_ffi", "shutdown_flag_get")
pub fn is_shutting_down() -> Bool

@external(erlang, "vectum_ffi", "shutdown_flag_set")
pub fn set_shutting_down(value: Bool) -> Nil

@external(erlang, "vectum_ffi", "worker_started")
pub fn worker_started() -> Nil

@external(erlang, "vectum_ffi", "worker_finished")
pub fn worker_finished() -> Nil

/// spawn からワーカーの worker_started() までの予約を含めて spawn する。
/// spawn 失敗時は予約を解放する。ワーカーは先頭で worker_started() の後に
/// spawn_pending_finished() を呼ぶ。
@external(erlang, "vectum_ffi", "spawn_pending_worker")
pub fn spawn_pending_worker(body: fn() -> Nil) -> Nil

@external(erlang, "vectum_ffi", "spawn_pending_finished")
pub fn spawn_pending_finished() -> Nil

/// 起動中 (spawn 済みだが worker_started 未完了) のワーカー予約数。
@external(erlang, "vectum_ffi", "pending_spawn_count")
pub fn pending_spawns() -> Int

/// 実行中の配送ワーカー数。
@external(erlang, "vectum_ffi", "active_worker_count")
pub fn active_workers() -> Int

/// 実行中の POST 受付数(read_and_persist 実行中)。
@external(erlang, "vectum_ffi", "active_accept_count")
pub fn active_accepts() -> Int

/// POST 受付全体を数えるガード。終了・panic のいずれでも枠を返す。
/// 例外は再送出するため振る舞いは変わらない。
@external(erlang, "vectum_ffi", "with_accept_guard")
pub fn with_accept_guard(body: fn() -> a) -> a

/// 非同期バックグラウンドタスク(自動 prune ワーカー、source worker 等)の
/// 開始を記録する。対応する終了は `task_finished()` で必ず呼ぶ
/// (panic 時はガードの after、source worker は終了監視で解放)。
@external(erlang, "vectum_ffi", "task_started")
pub fn task_started() -> Nil

@external(erlang, "vectum_ffi", "task_finished")
pub fn task_finished() -> Nil

/// 実行中の非同期タスク数。shutdown の drain 対象に含める。
@external(erlang, "vectum_ffi", "active_task_count")
pub fn active_tasks() -> Int

/// カウンタの参照を起動時に一本化しておく。
/// 初回アクセスが複数プロセスから同時に起こると参照が分裂し得るため、
/// run_server 冒頭で必ず呼ぶ。
pub fn init() -> Nil {
  let _ = active_workers()
  let _ = pending_spawns()
  let _ = active_accepts()
  let _ = active_tasks()
  Nil
}

/// SIGTERM / SIGINT を捕捉して `on_shutdown` を、SIGHUP を捕捉して
/// `on_reload` を呼ぶハンドラをインストールする。
@external(erlang, "vectum_ffi", "install_signal_handlers")
pub fn install_handler(on_shutdown: fn() -> Nil, on_reload: fn() -> Nil) -> Nil

const default_grace_ms = 10_000

@external(erlang, "vectum_destination_ffi", "shutdown_hook_put")
fn hook_put(hook: fn(Int) -> Nil) -> Nil

@external(erlang, "vectum_destination_ffi", "shutdown_hook_get")
fn hook_get() -> Result(fn(Int) -> Nil, Nil)

@external(erlang, "vectum_destination_ffi", "shutdown_hook_clear")
fn hook_clear() -> Nil

/// drain 完了後に実行する shutdown hook を登録する。destination manager は
/// ここに永続 session の停止処理を登録し、worker drain 中は session を
/// 閉じず、drain 後に残り猶予内で閉じる。
pub fn install_post_drain_hook(hook: fn(Int) -> Nil) -> Nil {
  hook_put(hook)
}

pub fn clear_post_drain_hook() -> Nil {
  hook_clear()
}

/// 登録済み post-drain hook を残り猶予 (ms) 付きで実行する。
pub fn run_post_drain_hook(remaining_ms: Int) -> Nil {
  case hook_get() {
    Ok(hook) -> hook(int.max(remaining_ms, 0))
    Error(_) -> Nil
  }
}

@external(erlang, "vectum_ffi", "monotonic_ms")
fn monotonic_ms() -> Int

/// 猶予時間(ミリ秒)。環境変数 `VECTUM_SHUTDOWN_GRACE_MS`、既定 10 秒。
/// 不正値 (非数値・負数) は警告ログを出して既定に倒す。
/// `0` は drain なし (即時 halt) を意味する。
pub fn grace_ms() -> Int {
  case env.get("VECTUM_SHUTDOWN_GRACE_MS") {
    Ok(raw) ->
      case int.parse(raw) {
        Ok(ms) if ms >= 0 -> ms
        _ -> {
          log.info([
            #("msg", "invalid_shutdown_grace"),
            #("value", raw),
            #("fallback_ms", int.to_string(default_grace_ms)),
          ])
          default_grace_ms
        }
      }
    Error(_) -> default_grace_ms
  }
}

/// シグナル受信時の停止シーケンス。
///
/// 1. 受付停止フラグを立てる(Ingress は 503、dispatcher は新規 claim を止める)
/// 2. 実行中ワーカー・spawn 予約・in-flight POST 受付・非同期タスク(prune 等)の
///    完了を猶予時間内で待つ
/// 3. プロセス全体を正常終了させる
pub fn run_shutdown_sequence() -> Nil {
  set_shutting_down(True)
  log.info([
    #("msg", "shutdown_started"),
    #("grace_ms", int.to_string(grace_ms())),
    #("active_workers", int.to_string(active_workers())),
    #("pending_spawns", int.to_string(pending_spawns())),
    #("active_accepts", int.to_string(active_accepts())),
    #("active_tasks", int.to_string(active_tasks())),
  ])
  // 締切は monotonic 基準。wall-clock (NTP ステップ) の影響を受けない。
  let deadline = monotonic_ms() + grace_ms()
  wait_for_drain(deadline)
  finish_shutdown(deadline)
  env.halt(0)
}

/// drain 完了後の終了処理。永続 destination session を締切内で閉じ、
/// `shutdown_complete` を記録した後、残り猶予 (最大 2000ms) で async ログを
/// フラッシュする。env.halt を含まないためテストからも検証できる。
pub fn finish_shutdown(deadline_ms: Int) -> Nil {
  // 配送ワーカーの drain が完了してから永続 destination session を閉じる。
  // 残り猶予を超えない範囲で socket close / exit を待つ。
  run_post_drain_hook(int.max(deadline_ms - monotonic_ms(), 0))
  log.info([#("msg", "shutdown_complete")])
  let remaining_ms = int.max(deadline_ms - monotonic_ms(), 0)
  let _ = log.flush(int.min(remaining_ms, 2000))
  Nil
}

/// 配送ワーカー・起動中予約・in-flight POST 受付・非同期タスクが全て
/// 終わっているか。spawn 直後のワーカーがまだ worker_started() を呼ぶ前でも
/// pending_spawns が残るため、drain 対象が 0 と誤認しない(F5)。
/// 自動 prune ワーカーは active_tasks に計上され、shutdown 中はバッチ境界で
/// 停止するため、中断後の終了まで drain が待つ。NATS/MQTT source worker も
/// active_tasks に計上され、source manager が shutdown を検知して Stop を送り、
/// worker の drop ログ出力と終了を監視して解放するため drain が待つ。
pub fn draining_complete() -> Bool {
  active_workers() <= 0
  && pending_spawns() <= 0
  && active_accepts() <= 0
  && active_tasks() <= 0
}

pub fn wait_for_drain(deadline_ms: Int) -> Nil {
  case draining_complete() || monotonic_ms() >= deadline_ms {
    True -> Nil
    False -> {
      process.sleep(50)
      wait_for_drain(deadline_ms)
    }
  }
}
