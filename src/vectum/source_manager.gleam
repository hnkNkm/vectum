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
  )
}

pub type Msg {
  Tick
  GetWorkers(reply: Subject(List(#(String, Pid))))
  Stop
}

/// Supervisor 配下で manager actor を起動する。
pub fn start_supervised(
  config: Config,
  adapter: Adapter,
) -> Result(actor.Started(Manager), actor.StartError) {
  actor.new_with_initialiser(2000, fn(subject) {
    let state =
      State(
        config:,
        adapter:,
        subject:,
        workers: dict.new(),
        backoffs: dict.new(),
      )
    let _ = process.send_after(subject, 0, Tick)
    actor.initialised(state)
    |> actor.returning(Manager(subject))
    |> Ok
  })
  |> actor.on_message(handle)
  |> actor.start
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
  let run_config = source_worker.current_config(state.config)
  let manager_pid = process.self()
  // spawn 前にタスク枠を確保し、worker が生きている間は shutdown の
  // wait_for_drain が完了しないようにする。manager の shutdown 検知後は
  // worker が Stop を処理して drop ログを出し終えるまで drain が待つ。
  shutdown.task_started()
  case
    run_guarded_value(
      fn() { state.adapter.spawn_worker(run_config, source, manager_pid) },
      fn() { Nil },
    )
  {
    Ok(pid) -> {
      // manager が先に死んでも worker の DOWN を拾って枠を返す。
      track_worker_exit(pid)
      log.info([
        #("msg", worker_log(state.adapter.kind, "started")),
        #("source", source.name),
        #("broker", state.adapter.broker_of(source)),
      ])
      let worker = Worker(source:, pid:, failures:, started_at: clock.now_ms())
      State(..state, workers: dict.insert(state.workers, source.name, worker))
    }
    Error(_) -> {
      shutdown.task_finished()
      panic as "source worker spawn failed"
    }
  }
}

/// worker の終了(正常停止・panic・kill・manager 死亡伴う終了すべて)を監視し、
/// active_tasks の枠を一度だけ解放する watcher。manager から unlinked で起動し、
/// manager が先に落ちても枠を残さない。
fn track_worker_exit(pid: Pid) -> Nil {
  let _ =
    process.spawn_unlinked(fn() {
      let monitor = process.monitor(pid)
      let selector =
        process.new_selector()
        |> process.select_specific_monitor(monitor, fn(_) { Nil })
      let _ = process.selector_receive_forever(selector)
      shutdown.task_finished()
      Nil
    })
  Nil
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
