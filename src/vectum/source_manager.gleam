//// NATS / MQTT Source Adapter の共通 manager。
////
//// RootSupervisor 配下では manager だけが supervised actor で、各 worker は
//// manager が `process.spawn_unlinked` で起動・監視する。live config snapshot を
//// 200ms ごとに照合し、Source の追加・削除・設定変更、worker 異常終了時の
//// capped backoff 再起動、shutdown 時の停止を adapter 非依存に実行する。

import gleam/dict
import gleam/erlang/process.{type Pid, type Subject}
import gleam/int
import gleam/list
import gleam/otp/actor
import vectum/clock
import vectum/config.{type Config, type Source}
import vectum/log
import vectum/shutdown
import vectum/source_worker

const reconcile_interval_ms = 200

@external(erlang, "vectum_ffi", "run_guarded_value")
fn run_guarded_value(body: fn() -> a, after: fn() -> Nil) -> Result(a, Nil)

pub type Adapter {
  Adapter(
    kind: source_worker.Kind,
    sources: fn(Config) -> List(Source),
    broker_of: fn(Source) -> String,
    spawn_worker: fn(Config, Source, Pid) -> Pid,
    stop_worker: fn(Pid) -> Nil,
  )
}

/// tracker プロセスを起動する関数。テストでは失敗注入のため差し替える。
pub type TrackerSpawner =
  fn(fn() -> Nil) -> Result(Pid, Nil)

pub opaque type Manager {
  Manager(subject: Subject(Msg))
}

type Worker {
  Worker(source: Source, pid: Pid, failures: Int, started_at: Int)
}

type Backoff {
  Backoff(source: Source, failures: Int, next_at: Int)
}

type State {
  State(
    config: Config,
    adapter: Adapter,
    subject: Subject(Msg),
    workers: dict.Dict(String, Worker),
    backoffs: dict.Dict(String, Backoff),
    spawn_tracker: TrackerSpawner,
  )
}

pub type Msg {
  Tick
  GetWorkers(reply: Subject(List(#(String, Pid))))
  Stop
}

type TrackerMessage {
  TrackerStarted(pid: Pid)
  TrackerFailed
}

type TrackerEvent {
  TrackerReplied(TrackerMessage)
  TrackerDown
}

type TrackerWatch {
  WorkerDown
  ManagerDown
}

/// Supervisor 配下で manager actor を起動する。
pub fn start_supervised(
  config: Config,
  adapter: Adapter,
) -> Result(actor.Started(Manager), actor.StartError) {
  start_supervised_with_tracker(config, adapter, default_spawn_tracker)
}

/// tracker 起動関数を差し替えて manager を起動する(テスト用)。
/// 通常は `start_supervised` を使う。
pub fn start_supervised_with_tracker(
  config: Config,
  adapter: Adapter,
  spawn_tracker: TrackerSpawner,
) -> Result(actor.Started(Manager), actor.StartError) {
  actor.new_with_initialiser(2000, fn(subject) {
    let state =
      State(
        config:,
        adapter:,
        subject:,
        workers: dict.new(),
        backoffs: dict.new(),
        spawn_tracker:,
      )
    let _ = process.send_after(subject, 0, Tick)
    actor.initialised(state)
    |> actor.returning(Manager(subject))
    |> Ok
  })
  |> actor.on_message(handle)
  |> actor.start
}

fn default_spawn_tracker(body: fn() -> Nil) -> Result(Pid, Nil) {
  run_guarded_value(fn() { process.spawn_unlinked(body) }, fn() { Nil })
}

/// manager を停止し、管理下の worker に stop を送る。
pub fn stop(manager: Manager) -> Nil {
  process.send(manager.subject, Stop)
}

pub fn manager_pid(manager: Manager) -> Result(Pid, Nil) {
  process.subject_owner(manager.subject)
}

/// 現在の worker 一覧 (source 名 → worker pid)。テスト・観測用。
pub fn worker_pids(manager: Manager) -> List(#(String, Pid)) {
  let reply = process.new_subject()
  process.send(manager.subject, GetWorkers(reply))
  case process.receive(reply, 1000) {
    Ok(entries) -> entries
    Error(_) -> []
  }
}

/// worker 再起動の delay を failures 回数から計算する(capped backoff)。
pub fn restart_delay_ms(failures: Int) -> Int {
  restart_delay_loop(failures, 250)
}

fn restart_delay_loop(failures: Int, delay: Int) -> Int {
  case failures <= 1 || delay >= 5000 {
    True -> int.min(delay, 5000)
    False -> restart_delay_loop(failures - 1, delay * 2)
  }
}

fn handle(state: State, message: Msg) -> actor.Next(State, Msg) {
  case message {
    Tick -> {
      let state = reconcile(state)
      let _ = process.send_after(state.subject, reconcile_interval_ms, Tick)
      actor.continue(state)
    }
    GetWorkers(reply) -> {
      let entries =
        state.workers
        |> dict.to_list
        |> list.map(fn(entry) { #(entry.0, entry.1.pid) })
      process.send(reply, entries)
      actor.continue(state)
    }
    Stop -> {
      stop_workers(state, "manager_stop")
      actor.stop()
    }
  }
}

fn reconcile(state: State) -> State {
  case shutdown.is_shutting_down() {
    True -> {
      let state = stop_workers(state, "shutdown")
      State(..state, workers: dict.new(), backoffs: dict.new())
    }
    False -> {
      let adapter = state.adapter
      let now = clock.now_ms()
      let config = source_worker.current_config(state.config)
      let desired = adapter.sources(config)
      // 1. 不要・変更された worker を停止し、死んだ worker は backoff 予約する。
      let state =
        dict.fold(state.workers, state, fn(acc, name, worker) {
          case list.find(desired, fn(source) { source.name == name }) {
            Error(_) -> {
              adapter.stop_worker(worker.pid)
              log_stopped(adapter.kind, name, "removed")
              State(..acc, workers: dict.delete(acc.workers, name))
            }
            Ok(source) ->
              case source == worker.source {
                True ->
                  case process.is_alive(worker.pid) {
                    True -> {
                      let worker = case
                        worker.failures > 0 && now - worker.started_at >= 10_000
                      {
                        True -> Worker(..worker, failures: 0)
                        False -> worker
                      }
                      State(
                        ..acc,
                        workers: dict.insert(acc.workers, name, worker),
                      )
                    }
                    False -> {
                      let failures = worker.failures + 1
                      let delay = restart_delay_ms(failures)
                      log.error([
                        #("msg", worker_log(adapter.kind, "exited")),
                        #("source", name),
                      ])
                      log.error([
                        #("msg", worker_log(adapter.kind, "restarting")),
                        #("source", name),
                        #("failures", int.to_string(failures)),
                        #("delay_ms", int.to_string(delay)),
                      ])
                      State(
                        ..acc,
                        workers: dict.delete(acc.workers, name),
                        backoffs: dict.insert(
                          acc.backoffs,
                          name,
                          Backoff(source:, failures:, next_at: now + delay),
                        ),
                      )
                    }
                  }
                False -> {
                  adapter.stop_worker(worker.pid)
                  log_stopped(adapter.kind, name, "config_changed")
                  State(..acc, workers: dict.delete(acc.workers, name))
                }
              }
          }
        })
      // 2. 不要になった backoff を破棄する。
      let state =
        dict.fold(state.backoffs, state, fn(acc, name, backoff) {
          case list.find(desired, fn(source) { source.name == name }) {
            Ok(source) if source == backoff.source -> acc
            _ -> State(..acc, backoffs: dict.delete(acc.backoffs, name))
          }
        })
      // 3. 未起動の desired source を起動する(backoff 待ちなら待つ)。
      list.fold(desired, state, fn(acc, source) {
        case dict.get(acc.workers, source.name) {
          Ok(_) -> acc
          Error(_) ->
            case dict.get(acc.backoffs, source.name) {
              Ok(backoff) ->
                case backoff.source == source && now < backoff.next_at {
                  True -> acc
                  False ->
                    start_worker(
                      State(
                        ..acc,
                        backoffs: dict.delete(acc.backoffs, source.name),
                      ),
                      source,
                      backoff.failures,
                    )
                }
              Error(_) -> start_worker(acc, source, 0)
            }
        }
      })
    }
  }
}

fn start_worker(state: State, source: Source, failures: Int) -> State {
  // guard 取得後に停止フラグを確認する。start 開始前に shutdown が完了しても
  // guard が active_accepts を保持しているため drain は先へ進まない。
  shutdown.with_accept_guard(fn() {
    case shutdown.is_shutting_down() {
      True -> state
      False -> start_worker_admitted(state, source, failures)
    }
  })
}

/// shutdown 未開始を確認済み(accept guard 保持中)の worker 起動。
/// tracker プロセスが先に active_tasks 枠を確保して worker を spawn・監視する。
/// tracker 起動自体が失敗した場合は枠も worker も作られない。
fn start_worker_admitted(state: State, source: Source, failures: Int) -> State {
  let run_config = source_worker.current_config(state.config)
  let manager_pid = process.self()
  let result: Subject(TrackerMessage) = process.new_subject()
  let spawn_worker = state.adapter.spawn_worker
  let stop_worker = state.adapter.stop_worker
  let tracker_body = fn() {
    worker_tracker(
      manager_pid,
      fn() { spawn_worker(run_config, source, manager_pid) },
      stop_worker,
      result,
    )
  }
  case state.spawn_tracker(tracker_body) {
    Error(_) -> state
    Ok(tracker_pid) -> {
      let tracker_monitor = process.monitor(tracker_pid)
      let selector =
        process.new_selector()
        |> process.select_map(result, fn(message) { TrackerReplied(message) })
        |> process.select_specific_monitor(tracker_monitor, fn(_) {
          TrackerDown
        })
      case process.selector_receive_forever(selector) {
        TrackerReplied(TrackerStarted(pid)) -> {
          process.demonitor_process(tracker_monitor)
          log.info([
            #("msg", worker_log(state.adapter.kind, "started")),
            #("source", source.name),
            #("broker", state.adapter.broker_of(source)),
          ])
          let worker =
            Worker(source:, pid:, failures:, started_at: clock.now_ms())
          State(
            ..state,
            workers: dict.insert(state.workers, source.name, worker),
          )
        }
        TrackerReplied(TrackerFailed) -> {
          process.demonitor_process(tracker_monitor)
          state
        }
        TrackerDown -> state
      }
    }
  }
}

/// worker のタスク枠と終了監視を所有する tracker。manager より先に起動され、
/// 枠確保後に worker を spawn するため、manager 死亡や spawn 失敗でも枠を残さない。
/// 枠の解放は外側の run_guarded_value の after で必ず一度だけ行う。
fn worker_tracker(
  manager_pid: Pid,
  spawn_worker: fn() -> Pid,
  stop_worker: fn(Pid) -> Nil,
  result: Subject(TrackerMessage),
) -> Nil {
  shutdown.task_started()
  let _ =
    run_guarded_value(
      fn() { tracker_main(manager_pid, spawn_worker, stop_worker, result) },
      fn() { shutdown.task_finished() },
    )
  Nil
}

fn tracker_main(
  manager_pid: Pid,
  spawn_worker: fn() -> Pid,
  stop_worker: fn(Pid) -> Nil,
  result: Subject(TrackerMessage),
) -> Nil {
  let manager_monitor = process.monitor(manager_pid)
  case process.is_alive(manager_pid) {
    False -> {
      process.send(result, TrackerFailed)
      Nil
    }
    True ->
      case run_guarded_value(spawn_worker, fn() { Nil }) {
        Error(_) -> {
          process.send(result, TrackerFailed)
          Nil
        }
        Ok(pid) -> {
          let worker_monitor =
            run_guarded_value(fn() { process.monitor(pid) }, fn() { Nil })
          case worker_monitor {
            Error(_) -> {
              // monitor を作れない場合は worker を残さず起動失敗として扱う。
              let _ = run_guarded_value(fn() { stop_worker(pid) }, fn() { Nil })
              process.kill(pid)
              process.send(result, TrackerFailed)
              Nil
            }
            Ok(monitor) -> {
              process.send(result, TrackerStarted(pid))
              watch_worker(manager_monitor, monitor, pid, stop_worker)
            }
          }
        }
      }
  }
}

/// worker の終了または manager 死亡を監視する。manager が先に死んだ場合は
/// worker へ停止を送り、終了を待ってから枠を返す。応答しない worker は最終手段で
/// kill してプロセスを残さない。
fn watch_worker(
  manager_monitor: process.Monitor,
  worker_monitor: process.Monitor,
  worker_pid: Pid,
  stop_worker: fn(Pid) -> Nil,
) -> Nil {
  let selector =
    process.new_selector()
    |> process.select_specific_monitor(worker_monitor, fn(_) { WorkerDown })
    |> process.select_specific_monitor(manager_monitor, fn(_) { ManagerDown })
  case process.selector_receive_forever(selector) {
    WorkerDown -> Nil
    ManagerDown -> {
      let _ = run_guarded_value(fn() { stop_worker(worker_pid) }, fn() { Nil })
      let worker_selector =
        process.new_selector()
        |> process.select_specific_monitor(worker_monitor, fn(_) { Nil })
      case process.selector_receive(worker_selector, 1000) {
        Ok(_) -> Nil
        Error(_) -> {
          process.kill(worker_pid)
          let _ = process.selector_receive_forever(worker_selector)
          Nil
        }
      }
    }
  }
}

fn stop_workers(state: State, reason: String) -> State {
  dict.fold(state.workers, state, fn(acc, name, worker) {
    state.adapter.stop_worker(worker.pid)
    log_stopped(state.adapter.kind, name, reason)
    State(..acc, workers: dict.delete(acc.workers, name))
  })
}

fn log_stopped(kind: source_worker.Kind, name: String, reason: String) -> Nil {
  log.info([
    #("msg", worker_log(kind, "stopped")),
    #("source", name),
    #("reason", reason),
  ])
}

fn worker_log(kind: source_worker.Kind, suffix: String) -> String {
  source_worker.kind_prefix(kind) <> "_worker_" <> suffix
}
