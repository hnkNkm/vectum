import gleam/dynamic.{type Dynamic}
import gleam/dynamic/decode
import gleam/erlang/process
import gleam/list
import gleam/option.{type Option, None, Some}
import gleam/string
import vectum/config
import vectum/shutdown
import vectum/source_manager
import vectum/source_worker

@external(erlang, "log_capture_ffi", "capture")
fn capture_output(body: fn() -> Nil) -> String

@external(erlang, "source_test_ffi", "send_raw_string")
fn send_raw_string(pid: process.Pid, message: String) -> Nil

@external(erlang, "source_test_ffi", "send_worker_stop")
fn send_worker_stop(pid: process.Pid) -> Nil

@external(erlang, "vectum_ffi", "monotonic_ms")
fn monotonic_ms() -> Int

pub fn restart_delay_sequence_is_capped_test() {
  let delays =
    list.map([1, 2, 3, 4, 5, 6, 7, 20], fn(failures) {
      source_manager.restart_delay_ms(failures)
    })
  assert delays == [250, 500, 1000, 2000, 4000, 5000, 5000, 5000]
  assert source_manager.restart_delay_ms(0) == 250
}

const manager_toml = "
[storage]
path = \":memory:\"

[[sources]]
name = \"bus\"
type = \"nats\"
broker = \"nats://127.0.0.1:4222\"
subject = \"events\"
type_fixed = \"ping\"

[[destinations]]
name = \"out\"
type = \"http\"
url = \"http://127.0.0.1:9/out\"

[[routes]]
name = \"all\"
source = \"bus\"
event = \"*\"
destinations = [\"out\"]
"

fn decode_string(dynamic: Dynamic) -> Result(String, Nil) {
  case decode.run(dynamic, decode.string) {
    Ok(value) -> Ok(value)
    Error(_) -> Error(Nil)
  }
}

fn batchable(event: String) -> Option(Int) {
  case string.starts_with(event, "b:") {
    True -> Some(string.byte_size(event))
    False -> None
  }
}

fn test_ops(
  blocked: process.Subject(process.Subject(Nil)),
  dropped: process.Subject(List(String)),
  panic_on_drop: Bool,
) -> source_worker.Ops(String) {
  source_worker.Ops(
    kind: source_worker.Nats,
    broker_of: fn(_source) { "nats://127.0.0.1:4222" },
    connecting_fields: fn(_source) { [] },
    socket_start: fn(_cfg, _source, owner) {
      source_worker.SocketStarted(owner)
    },
    socket_is_alive: fn(_pid) { True },
    socket_set_max_bytes: fn(_pid, _max_bytes) { Nil },
    socket_close: fn(_pid) { Nil },
    resume: fn(_pid) { Nil },
    decode_event: decode_string,
    handle_event: fn(_state, event) {
      // test が worker の処理を任意のタイミングで再開できるよう、
      // worker 自身が所有する release subject を通知して待つ。
      case event {
        "block" -> {
          let release = process.new_subject()
          process.send(blocked, release)
          let _ = process.receive(release, 2000)
          Nil
        }
        _ -> Nil
      }
    },
    batchable: batchable,
    handle_batch: fn(_state, _events) { Nil },
    drop_batch: fn(_state, events) {
      process.send(dropped, events)
      list.each(events, fn(event) {
        source_worker.log_message_dropped(
          source_worker.Nats,
          "bus",
          event,
          "shutting down",
        )
      })
      case panic_on_drop {
        True -> panic as "drop boom"
        False -> Nil
      }
    },
  )
}

fn test_adapter(
  blocked: process.Subject(process.Subject(Nil)),
  dropped: process.Subject(List(String)),
  panic_on_drop: Bool,
) -> source_manager.Adapter {
  source_manager.Adapter(
    kind: source_worker.Nats,
    sources: fn(cfg) { config.nats_sources(cfg) },
    broker_of: fn(source) {
      source_worker.broker_of(source_worker.Nats, source)
    },
    spawn_worker: fn(run_config, source, manager_pid) {
      process.spawn_unlinked(fn() {
        source_worker.run(
          run_config,
          source,
          manager_pid,
          test_ops(blocked, dropped, panic_on_drop),
        )
      })
    },
    stop_worker: fn(pid) { send_worker_stop(pid) },
  )
}

fn start_manager(
  blocked: process.Subject(process.Subject(Nil)),
  dropped: process.Subject(List(String)),
  panic_on_drop: Bool,
) -> source_manager.Manager {
  start_manager_with_adapter(test_adapter(blocked, dropped, panic_on_drop))
}

fn manager_config() -> config.Config {
  let assert Ok(cfg) = config.parse_with(manager_toml, fn(_) { Error(Nil) })
  cfg
}

fn start_manager_with_adapter(
  adapter: source_manager.Adapter,
) -> source_manager.Manager {
  let assert Ok(started) =
    source_manager.start_supervised(manager_config(), adapter)
  started.data
}

fn start_manager_with_tracker(
  adapter: source_manager.Adapter,
  spawn_tracker: source_manager.TrackerSpawner,
) -> source_manager.Manager {
  let assert Ok(started) =
    source_manager.start_supervised_with_tracker(
      manager_config(),
      adapter,
      spawn_tracker,
    )
  started.data
}

fn recording_adapter(
  blocked: process.Subject(process.Subject(Nil)),
  dropped: process.Subject(List(String)),
  spawned: process.Subject(process.Pid),
) -> source_manager.Adapter {
  source_manager.Adapter(
    kind: source_worker.Nats,
    sources: fn(cfg) { config.nats_sources(cfg) },
    broker_of: fn(source) {
      source_worker.broker_of(source_worker.Nats, source)
    },
    spawn_worker: fn(run_config, source, manager_pid) {
      let pid =
        process.spawn_unlinked(fn() {
          source_worker.run(
            run_config,
            source,
            manager_pid,
            test_ops(blocked, dropped, False),
          )
        })
      process.send(spawned, pid)
      pid
    },
    stop_worker: fn(pid) { send_worker_stop(pid) },
  )
}

fn drain(subject: process.Subject(a)) -> Nil {
  case process.receive(subject, 0) {
    Ok(_) -> drain(subject)
    Error(_) -> Nil
  }
}

fn wait_until(cond: fn() -> Bool, timeout_ms: Int) -> Bool {
  case cond() {
    True -> True
    False ->
      case timeout_ms <= 0 {
        True -> False
        False -> {
          process.sleep(10)
          wait_until(cond, timeout_ms - 10)
        }
      }
  }
}

fn count_occurrences(haystack: String, needle: String) -> Int {
  list.length(string.split(haystack, needle)) - 1
}

fn stop_and_wait(manager: source_manager.Manager) -> Nil {
  let assert Ok(pid) = source_manager.manager_pid(manager)
  source_manager.stop(manager)
  assert wait_until(fn() { !process.is_alive(pid) }, 2000)
  Nil
}

/// shutdown 中の pending source batch は manager の Stop 経由で元の順に
/// *_message_dropped ログを出し、その完了まで wait_for_drain が待ってから
/// shutdown_complete を記録する。manager の tick 待ち (最大200ms) を含む。
pub fn shutdown_waits_for_source_worker_drop_logs_before_complete_test() {
  let saved_shutdown = shutdown.is_shutting_down()
  shutdown.set_shutting_down(False)
  let baseline = shutdown.active_tasks()
  let blocked = process.new_subject()
  let dropped = process.new_subject()
  let logs =
    capture_output(fn() {
      let manager = start_manager(blocked, dropped, False)
      assert wait_until(
        fn() { list.length(source_manager.worker_pids(manager)) == 1 },
        2000,
      )
      let assert [entry] = source_manager.worker_pids(manager)
      let worker = entry.1
      assert wait_until(fn() { shutdown.active_tasks() == baseline + 1 }, 1000)

      // worker を block イベント内で待機させ、後続の batch 2 件と Stop を
      // mailbox に並べる。manager の 200ms tick を待たずに drain を開始し、
      // manager が shutdown を観測して Stop を送り終えたら処理を再開する。
      send_raw_string(worker, "block")
      let assert Ok(release) = process.receive(blocked, 1000)
      send_raw_string(worker, "b:1")
      send_raw_string(worker, "b:2")
      let resumer_done = process.new_subject()
      let _ =
        process.spawn_unlinked(fn() {
          let _ =
            wait_until(fn() { source_manager.worker_pids(manager) == [] }, 2000)
          process.send(release, Nil)
          process.send(resumer_done, Nil)
          Nil
        })
      shutdown.set_shutting_down(True)
      assert shutdown.active_tasks() == baseline + 1
      assert !shutdown.draining_complete()

      shutdown.wait_for_drain(monotonic_ms() + 2000)
      assert shutdown.draining_complete()
      let assert Ok(Nil) = process.receive(resumer_done, 1000)
      assert wait_until(fn() { !process.is_alive(worker) }, 1000)
      let assert Ok(["b:1", "b:2"]) = process.receive(dropped, 1000)
      assert process.receive(dropped, 50) == Error(Nil)

      shutdown.finish_shutdown(monotonic_ms() + 1000)
      stop_and_wait(manager)
      shutdown.set_shutting_down(saved_shutdown)
      Nil
    })
  assert shutdown.active_tasks() == baseline
  assert count_occurrences(logs, "\"msg\":\"nats_message_dropped\"") == 2
  let assert Ok(#(before_complete, _after_complete)) =
    string.split_once(logs, "\"msg\":\"shutdown_complete\"")
  assert count_occurrences(before_complete, "\"msg\":\"nats_message_dropped\"")
    == 2
  let assert Ok(#(_before_first, after_first)) =
    string.split_once(before_complete, "\"subject\":\"b:1\"")
  assert string.contains(after_first, "\"subject\":\"b:2\"")
  shutdown.set_shutting_down(saved_shutdown)
  Nil
}

/// shutdown 中の drop が panic しても guard・active_tasks は解放され、
/// adapter error を記録して drain が完了する。
pub fn shutdown_contains_panicking_source_drop_and_completes_test() {
  let saved_shutdown = shutdown.is_shutting_down()
  shutdown.set_shutting_down(False)
  let baseline = shutdown.active_tasks()
  let blocked = process.new_subject()
  let dropped = process.new_subject()
  let logs =
    capture_output(fn() {
      let manager = start_manager(blocked, dropped, True)
      assert wait_until(
        fn() { list.length(source_manager.worker_pids(manager)) == 1 },
        2000,
      )
      let assert [entry] = source_manager.worker_pids(manager)
      let worker = entry.1
      assert wait_until(fn() { shutdown.active_tasks() == baseline + 1 }, 1000)

      send_raw_string(worker, "block")
      let assert Ok(release) = process.receive(blocked, 1000)
      send_raw_string(worker, "b:panic")
      let resumer_done = process.new_subject()
      let _ =
        process.spawn_unlinked(fn() {
          let _ =
            wait_until(fn() { source_manager.worker_pids(manager) == [] }, 2000)
          process.send(release, Nil)
          process.send(resumer_done, Nil)
          Nil
        })
      shutdown.set_shutting_down(True)
      shutdown.wait_for_drain(monotonic_ms() + 2000)
      assert shutdown.draining_complete()
      let assert Ok(Nil) = process.receive(resumer_done, 1000)
      assert wait_until(fn() { !process.is_alive(worker) }, 1000)
      let assert Ok(["b:panic"]) = process.receive(dropped, 1000)
      assert process.receive(dropped, 50) == Error(Nil)

      shutdown.finish_shutdown(monotonic_ms() + 1000)
      stop_and_wait(manager)
      shutdown.set_shutting_down(saved_shutdown)
      Nil
    })
  assert shutdown.active_tasks() == baseline
  assert count_occurrences(logs, "\"msg\":\"nats_error\"") == 1
  assert string.contains(logs, "message processing panicked")
  assert count_occurrences(logs, "\"msg\":\"nats_message_dropped\"") == 1
  let assert Ok(#(before_complete, _after_complete)) =
    string.split_once(logs, "\"msg\":\"shutdown_complete\"")
  assert count_occurrences(before_complete, "\"msg\":\"nats_error\"") == 1
  assert count_occurrences(before_complete, "\"msg\":\"nats_message_dropped\"")
    == 1
  shutdown.set_shutting_down(saved_shutdown)
  Nil
}

/// manager が worker を kill された場合も終了監視がタスク枠を返し、
/// 再起動後の worker は再び drain 対象になる。
pub fn source_worker_exit_releases_and_restart_retracks_task_test() {
  let saved_shutdown = shutdown.is_shutting_down()
  shutdown.set_shutting_down(False)
  let baseline = shutdown.active_tasks()
  let blocked = process.new_subject()
  let dropped = process.new_subject()
  let manager = start_manager(blocked, dropped, False)
  assert wait_until(
    fn() { list.length(source_manager.worker_pids(manager)) == 1 },
    2000,
  )
  let assert [entry] = source_manager.worker_pids(manager)
  let first_worker = entry.1
  assert wait_until(fn() { shutdown.active_tasks() == baseline + 1 }, 1000)

  process.kill(first_worker)
  assert wait_until(fn() { shutdown.active_tasks() == baseline }, 1000)
  assert wait_until(
    fn() {
      case source_manager.worker_pids(manager) {
        [next] -> next.1 != first_worker
        _ -> False
      }
    },
    2000,
  )
  assert wait_until(fn() { shutdown.active_tasks() == baseline + 1 }, 1000)

  stop_and_wait(manager)
  assert wait_until(fn() { shutdown.active_tasks() == baseline }, 2000)
  shutdown.set_shutting_down(saved_shutdown)
  Nil
}

fn blocking_sources_adapter(
  blocked: process.Subject(process.Subject(Nil)),
  sources_returned: process.Subject(Nil),
  spawned: process.Subject(process.Pid),
) -> source_manager.Adapter {
  source_manager.Adapter(
    kind: source_worker.Nats,
    sources: fn(cfg) {
      let release = process.new_subject()
      process.send(blocked, release)
      let _ = process.receive(release, 2000)
      process.send(sources_returned, Nil)
      config.nats_sources(cfg)
    },
    broker_of: fn(source) {
      source_worker.broker_of(source_worker.Nats, source)
    },
    spawn_worker: fn(_run_config, _source, _manager_pid) {
      let pid =
        process.spawn_unlinked(fn() {
          process.sleep(100)
          Nil
        })
      process.send(spawned, pid)
      pid
    },
    stop_worker: fn(pid) { send_worker_stop(pid) },
  )
}

/// reconcile 冒頭の shutdown 確認後に sources がブロックしている間に shutdown が
/// 完了しても、start_worker の guard 内再確認で worker を起動・計上しない。
pub fn shutdown_before_worker_start_skips_spawn_test() {
  let saved_shutdown = shutdown.is_shutting_down()
  shutdown.set_shutting_down(False)
  let baseline = shutdown.active_tasks()
  let base_accepts = shutdown.active_accepts()
  let blocked = process.new_subject()
  let sources_returned = process.new_subject()
  let spawned = process.new_subject()
  let manager =
    start_manager_with_adapter(blocking_sources_adapter(
      blocked,
      sources_returned,
      spawned,
    ))
  let assert Ok(release) = process.receive(blocked, 1000)
  assert shutdown.active_tasks() == baseline
  assert shutdown.active_accepts() == base_accepts

  shutdown.set_shutting_down(True)
  assert shutdown.draining_complete()
  shutdown.wait_for_drain(monotonic_ms() + 200)

  process.send(release, Nil)
  let assert Ok(Nil) = process.receive(sources_returned, 1000)
  // GetWorkers RPC は進行中 reconcile の完了後に応答する。
  assert source_manager.worker_pids(manager) == []
  assert process.receive(spawned, 50) == Error(Nil)
  assert shutdown.active_tasks() == baseline
  assert shutdown.active_accepts() == base_accepts
  assert shutdown.draining_complete()

  stop_and_wait(manager)
  shutdown.set_shutting_down(saved_shutdown)
  Nil
}

/// tracker 起動前(accept guard 保持中)に shutdown が始まっても drain は guard を
/// 待ち、開始済み worker の停止・tracker の枠解放まで完了しない。
pub fn shutdown_waits_for_admitted_start_and_tracker_guard_test() {
  let saved_shutdown = shutdown.is_shutting_down()
  shutdown.set_shutting_down(False)
  let baseline = shutdown.active_tasks()
  let base_accepts = shutdown.active_accepts()
  let blocked = process.new_subject()
  let dropped = process.new_subject()
  let spawned = process.new_subject()
  let tracker_blocked = process.new_subject()
  let spawner: source_manager.TrackerSpawner = fn(body) {
    let release = process.new_subject()
    process.send(tracker_blocked, release)
    let _ = process.receive(release, 2000)
    Ok(process.spawn_unlinked(body))
  }
  let manager =
    start_manager_with_tracker(
      recording_adapter(blocked, dropped, spawned),
      spawner,
    )
  let assert Ok(release) = process.receive(tracker_blocked, 1000)
  // tracker 未起動でも manager が accept guard を保持している。
  assert shutdown.active_tasks() == baseline
  assert shutdown.active_accepts() == base_accepts + 1
  assert !shutdown.draining_complete()

  shutdown.set_shutting_down(True)
  assert shutdown.active_tasks() == baseline
  assert shutdown.active_accepts() == base_accepts + 1
  assert !shutdown.draining_complete()

  let drain_started = process.new_subject()
  let drain_done = process.new_subject()
  let _ =
    process.spawn_unlinked(fn() {
      process.send(drain_started, Nil)
      shutdown.wait_for_drain(monotonic_ms() + 2000)
      process.send(drain_done, Nil)
      Nil
    })
  let assert Ok(Nil) = process.receive(drain_started, 1000)
  assert process.receive(drain_done, 100) == Error(Nil)

  process.send(release, Nil)
  let assert Ok(worker) = process.receive(spawned, 1000)
  assert wait_until(fn() { shutdown.active_tasks() == baseline + 1 }, 1000)
  assert !shutdown.draining_complete()

  // manager の次 tick が Stop を送り、worker 終了と tracker 解放まで待つ。
  let assert Ok(Nil) = process.receive(drain_done, 3000)
  assert shutdown.draining_complete()
  assert wait_until(fn() { !process.is_alive(worker) }, 1000)
  assert shutdown.active_tasks() == baseline
  assert shutdown.active_accepts() == base_accepts

  stop_and_wait(manager)
  shutdown.set_shutting_down(saved_shutdown)
  Nil
}

/// tracker 起動関数の失敗では task 枠も worker も作られず、manager は生存する。
pub fn tracker_spawn_failure_keeps_no_task_or_worker_test() {
  let saved_shutdown = shutdown.is_shutting_down()
  shutdown.set_shutting_down(False)
  let baseline = shutdown.active_tasks()
  let base_accepts = shutdown.active_accepts()
  let sources_checked = process.new_subject()
  let spawned = process.new_subject()
  let adapter =
    source_manager.Adapter(
      kind: source_worker.Nats,
      sources: fn(cfg) {
        process.send(sources_checked, Nil)
        config.nats_sources(cfg)
      },
      broker_of: fn(source) {
        source_worker.broker_of(source_worker.Nats, source)
      },
      spawn_worker: fn(_run_config, _source, _manager_pid) {
        let pid = process.spawn_unlinked(fn() { Nil })
        process.send(spawned, pid)
        pid
      },
      stop_worker: fn(pid) { send_worker_stop(pid) },
    )
  let manager = start_manager_with_tracker(adapter, fn(_body) { Error(Nil) })
  let assert Ok(Nil) = process.receive(sources_checked, 1000)
  stop_and_wait(manager)
  drain(sources_checked)
  assert process.receive(spawned, 50) == Error(Nil)
  assert shutdown.active_tasks() == baseline
  assert shutdown.active_accepts() == base_accepts
  assert shutdown.draining_complete()
  shutdown.set_shutting_down(saved_shutdown)
  Nil
}

/// worker spawn が panic しても tracker が枠を解放し、manager は再試行可能なまま。
pub fn worker_spawn_failure_releases_tracker_slot_test() {
  let saved_shutdown = shutdown.is_shutting_down()
  shutdown.set_shutting_down(False)
  let baseline = shutdown.active_tasks()
  let base_accepts = shutdown.active_accepts()
  let attempted = process.new_subject()
  let adapter =
    source_manager.Adapter(
      kind: source_worker.Nats,
      sources: fn(cfg) { config.nats_sources(cfg) },
      broker_of: fn(source) {
        source_worker.broker_of(source_worker.Nats, source)
      },
      spawn_worker: fn(_run_config, _source, _manager_pid) {
        process.send(attempted, Nil)
        panic as "worker spawn boom"
      },
      stop_worker: fn(_pid) { Nil },
    )
  let manager = start_manager_with_adapter(adapter)
  let assert Ok(Nil) = process.receive(attempted, 1000)
  stop_and_wait(manager)
  drain(attempted)
  assert wait_until(fn() { shutdown.active_tasks() == baseline }, 1000)
  assert shutdown.active_accepts() == base_accepts
  assert shutdown.draining_complete()
  shutdown.set_shutting_down(saved_shutdown)
  Nil
}

/// manager が死亡しても tracker が枠を解放し、管理下 worker も停止する。
pub fn manager_death_releases_tracker_slot_and_stops_worker_test() {
  let saved_shutdown = shutdown.is_shutting_down()
  shutdown.set_shutting_down(False)
  let baseline = shutdown.active_tasks()
  let base_accepts = shutdown.active_accepts()
  let blocked = process.new_subject()
  let dropped = process.new_subject()
  let spawned = process.new_subject()
  let manager =
    start_manager_with_adapter(recording_adapter(blocked, dropped, spawned))
  let assert Ok(worker) = process.receive(spawned, 1000)
  assert wait_until(fn() { shutdown.active_tasks() == baseline + 1 }, 1000)
  // GetWorkers RPC で start 時の accept guard 解放後であることを確認する。
  assert wait_until(
    fn() { list.length(source_manager.worker_pids(manager)) == 1 },
    1000,
  )
  assert shutdown.active_accepts() == base_accepts
  let assert Ok(manager_pid) = source_manager.manager_pid(manager)
  process.unlink(manager_pid)
  process.kill(manager_pid)

  assert wait_until(fn() { shutdown.active_tasks() == baseline }, 2000)
  assert wait_until(fn() { !process.is_alive(worker) }, 1000)
  assert shutdown.active_accepts() == base_accepts
  shutdown.set_shutting_down(saved_shutdown)
  Nil
}
