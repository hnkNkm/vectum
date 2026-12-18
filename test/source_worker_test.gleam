import gleam/dynamic.{type Dynamic}
import gleam/dynamic/decode
import gleam/erlang/process.{type Pid}
import gleam/int
import gleam/list
import gleam/option.{type Option, None, Some}
import gleam/string
import vectum/config
import vectum/shutdown
import vectum/source_worker

@external(erlang, "source_test_ffi", "send_raw_string")
fn send_raw_string(pid: Pid, message: String) -> Nil

@external(erlang, "source_test_ffi", "send_raw_int")
fn send_raw_int(pid: Pid, value: Int) -> Nil

@external(erlang, "source_test_ffi", "send_worker_stop")
fn send_worker_stop(pid: Pid) -> Nil

@external(erlang, "source_test_ffi", "suspend")
fn suspend(pid: Pid) -> Nil

@external(erlang, "source_test_ffi", "resume")
fn resume(pid: Pid) -> Nil

@external(erlang, "source_test_ffi", "range")
fn int_range(from: Int, to: Int) -> List(Int)

pub fn socket_start_retry_delay_sequence_is_capped_test() {
  let delays =
    list.map([1, 2, 3, 4, 5, 6, 7, 20], fn(failures) {
      source_worker.socket_start_retry_delay_ms(failures)
    })
  assert delays == [250, 500, 1000, 2000, 4000, 5000, 5000, 5000]
  assert source_worker.socket_start_retry_delay_ms(0) == 250
  assert source_worker.socket_start_retry_delay_ms(-1) == 250
}

const worker_toml = "[storage]\npath = \":memory:\"\n\n"
  <> "[[sources]]\nname = \"bus\"\ntype = \"nats\"\n"
  <> "broker = \"nats://127.0.0.1:4222\"\n"
  <> "subject = \"events\"\ntype_fixed = \"ping\"\n\n"
  <> "[[destinations]]\nname = \"out\"\ntype = \"http\"\n"
  <> "url = \"http://127.0.0.1:9/out\"\n\n"
  <> "[[routes]]\nname = \"all\"\nsource = \"bus\"\n"
  <> "event = \"*\"\ndestinations = [\"out\"]\n"

fn decode_string(dynamic: Dynamic) -> Result(String, Nil) {
  case decode.run(dynamic, decode.string) {
    Ok(value) -> Ok(value)
    Error(_) -> Error(Nil)
  }
}

pub fn raw_events_resume_socket_even_when_decode_drops_test() {
  let assert Ok(cfg) = config.parse_with(worker_toml, fn(_) { Error(Nil) })
  let assert Ok(source) = config.find_source(cfg, "bus")
  let handled = process.new_subject()
  let resumed = process.new_subject()
  let ops =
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
      resume: fn(_pid) { process.send(resumed, Nil) },
      decode_event: decode_string,
      handle_event: fn(_state, event) { process.send(handled, event) },
      batchable: fn(_event) { None },
      handle_batch: fn(_state, _events) { Nil },
      drop_batch: fn(_state, _events) { Nil },
    )
  let manager = process.self()
  let worker =
    process.spawn_unlinked(fn() { source_worker.run(cfg, source, manager, ops) })
  send_raw_string(worker, "valid")
  send_raw_int(worker, 42)
  let assert Ok(event) = process.receive(handled, 2000)
  assert event == "valid"
  assert process.receive(handled, 100) == Error(Nil)
  let assert Ok(_) = process.receive(resumed, 2000)
  let assert Ok(_) = process.receive(resumed, 2000)
  process.kill(worker)
  Nil
}

type Observed {
  Batch(List(String))
  Immediate(String)
  Dropped(List(String))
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

fn batchable(event: String) -> Option(Int) {
  case event {
    "2m" -> Some(2_000_000)
    "4m" -> Some(4_194_304)
    "over" -> Some(5_000_000)
    _ ->
      case string.starts_with(event, "b:") {
        True -> Some(string.byte_size(event))
        False -> None
      }
  }
}

fn test_ops(
  observed: process.Subject(Observed),
  resumed: process.Subject(Nil),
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
    resume: fn(_pid) { process.send(resumed, Nil) },
    decode_event: decode_string,
    handle_event: fn(_state, event) { process.send(observed, Immediate(event)) },
    batchable: batchable,
    handle_batch: fn(_state, events) { process.send(observed, Batch(events)) },
    drop_batch: fn(_state, events) { process.send(observed, Dropped(events)) },
  )
}

fn start_test_worker(
  observed: process.Subject(Observed),
  resumed: process.Subject(Nil),
) -> Pid {
  let assert Ok(cfg) = config.parse_with(worker_toml, fn(_) { Error(Nil) })
  let assert Ok(source) = config.find_source(cfg, "bus")
  let manager = process.self()
  process.spawn_unlinked(fn() {
    source_worker.run(cfg, source, manager, test_ops(observed, resumed))
  })
}

pub fn batch_constants_and_helpers_test() {
  assert source_worker.source_batch_max_items == 32
  assert source_worker.source_batch_max_bytes == 4_194_304
  assert source_worker.source_batch_wait_ms == 2
  assert source_worker.batch_receive_timeout(None, 1000, 200) == 200
  assert source_worker.batch_receive_timeout(Some(1002), 1000, 200) == 2
  assert source_worker.batch_receive_timeout(Some(1000), 1000, 200) == 0
  assert source_worker.batch_receive_timeout(Some(1500), 1000, 200) == 200
  assert !source_worker.batch_should_flush_before(0, 0, 5_000_000)
  assert source_worker.batch_should_flush_before(1, 0, 4_194_305)
  assert !source_worker.batch_should_flush_before(31, 100, 1)
  assert source_worker.batch_should_flush_before(32, 100, 1)
  assert source_worker.batch_reached_limit(32, 0)
  assert source_worker.batch_reached_limit(31, 4_194_304)
  assert !source_worker.batch_reached_limit(31, 4_194_303)
}

pub fn batch_flushes_at_item_limit_test() {
  let observed = process.new_subject()
  let resumed = process.new_subject()
  let worker = start_test_worker(observed, resumed)
  let total = source_worker.source_batch_max_items
  let ids = int_range(1, total)
  list.each(ids, fn(n) { send_raw_string(worker, "b:" <> int.to_string(n)) })
  let assert Ok(Batch(items)) = process.receive(observed, 2000)
  assert items == list.map(ids, fn(n) { "b:" <> int.to_string(n) })
  assert process.receive(observed, 50) == Error(Nil)
  list.each(ids, fn(_) {
    let assert Ok(Nil) = process.receive(resumed, 1000)
    Nil
  })
  assert process.receive(resumed, 50) == Error(Nil)
  process.kill(worker)
  Nil
}

pub fn batch_flushes_on_byte_limit_and_oversized_first_item_test() {
  let observed = process.new_subject()
  let resumed = process.new_subject()
  let worker = start_test_worker(observed, resumed)
  send_raw_string(worker, "2m")
  send_raw_string(worker, "2m")
  send_raw_string(worker, "2m")
  let assert Ok(Batch(first)) = process.receive(observed, 2000)
  assert first == ["2m", "2m"]
  let assert Ok(Batch(second)) = process.receive(observed, 2000)
  assert second == ["2m"]
  send_raw_string(worker, "over")
  let assert Ok(Batch(third)) = process.receive(observed, 2000)
  assert third == ["over"]
  send_raw_string(worker, "4m")
  let assert Ok(Batch(fourth)) = process.receive(observed, 2000)
  assert fourth == ["4m"]
  process.kill(worker)
  Nil
}

pub fn batch_flushes_on_wait_control_and_decode_error_in_order_test() {
  let observed = process.new_subject()
  let resumed = process.new_subject()
  let worker = start_test_worker(observed, resumed)

  send_raw_string(worker, "b:1")
  let assert Ok(Batch(first)) = process.receive(observed, 1000)
  assert first == ["b:1"]

  send_raw_string(worker, "b:2")
  send_raw_string(worker, "ctl")
  let assert Ok(Batch(second)) = process.receive(observed, 1000)
  assert second == ["b:2"]
  let assert Ok(Immediate("ctl")) = process.receive(observed, 1000)

  send_raw_string(worker, "b:3")
  send_raw_int(worker, 42)
  let assert Ok(Batch(third)) = process.receive(observed, 1000)
  assert third == ["b:3"]
  assert process.receive(observed, 50) == Error(Nil)

  // b:1, b:2, ctl, b:3, decode-dropped 42 の全 Raw で resume が呼ばれる。
  list.each(int_range(1, 5), fn(_) {
    let assert Ok(Nil) = process.receive(resumed, 1000)
    Nil
  })
  assert process.receive(resumed, 50) == Error(Nil)
  process.kill(worker)
  Nil
}

pub fn pending_batch_dropped_on_stop_and_manager_down_test() {
  // Stop: pending batch を persist/ack せず破棄して終了する。
  let observed = process.new_subject()
  let resumed = process.new_subject()
  let worker = start_test_worker(observed, resumed)
  suspend(worker)
  send_raw_string(worker, "b:stop")
  send_worker_stop(worker)
  resume(worker)
  assert wait_until(fn() { !process.is_alive(worker) }, 2000)
  assert process.receive(observed, 100) == Error(Nil)

  // ManagerDown: manager が Raw を送ってから落ちた場合も batch を破棄する。
  let observed2 = process.new_subject()
  let resumed2 = process.new_subject()
  let assert Ok(cfg) = config.parse_with(worker_toml, fn(_) { Error(Nil) })
  let assert Ok(source) = config.find_source(cfg, "bus")
  let ready = process.new_subject()
  let manager =
    process.spawn_unlinked(fn() {
      let cmd_subject = process.new_subject()
      process.send(ready, cmd_subject)
      case process.receive(cmd_subject, 2000) {
        Ok(target) -> {
          send_raw_string(target, "b:down")
          Nil
        }
        Error(_) -> Nil
      }
    })
  let assert Ok(cmd_subject) = process.receive(ready, 1000)
  let worker2 =
    process.spawn_unlinked(fn() {
      source_worker.run(cfg, source, manager, test_ops(observed2, resumed2))
    })
  suspend(worker2)
  process.send(cmd_subject, worker2)
  assert wait_until(fn() { !process.is_alive(manager) }, 2000)
  resume(worker2)
  assert wait_until(fn() { !process.is_alive(worker2) }, 2000)
  assert process.receive(observed2, 100) == Error(Nil)
  Nil
}

pub fn pending_batch_dropped_on_shutdown_before_flush_test() {
  let saved_shutdown = shutdown.is_shutting_down()
  shutdown.set_shutting_down(False)
  let observed = process.new_subject()
  let resumed = process.new_subject()
  let worker = start_test_worker(observed, resumed)
  suspend(worker)
  send_raw_string(worker, "b:shutdown")
  shutdown.set_shutting_down(True)
  resume(worker)
  let assert Ok(Dropped(items)) = process.receive(observed, 1000)
  assert items == ["b:shutdown"]
  assert process.receive(observed, 50) == Error(Nil)
  process.kill(worker)
  shutdown.set_shutting_down(saved_shutdown)
  Nil
}

fn guard_observing_ops(
  observed: process.Subject(Observed),
  guard_counts: process.Subject(Int),
  resumed: process.Subject(Nil),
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
    resume: fn(_pid) { process.send(resumed, Nil) },
    decode_event: decode_string,
    handle_event: fn(_state, event) { process.send(observed, Immediate(event)) },
    batchable: batchable,
    handle_batch: fn(_state, events) {
      process.send(guard_counts, shutdown.active_accepts())
      process.send(observed, Batch(events))
    },
    drop_batch: fn(_state, events) {
      process.send(guard_counts, shutdown.active_accepts())
      process.send(observed, Dropped(events))
    },
  )
}

fn start_guard_test_worker(
  observed: process.Subject(Observed),
  guard_counts: process.Subject(Int),
  resumed: process.Subject(Nil),
) -> Pid {
  let assert Ok(cfg) = config.parse_with(worker_toml, fn(_) { Error(Nil) })
  let assert Ok(source) = config.find_source(cfg, "bus")
  let manager = process.self()
  process.spawn_unlinked(fn() {
    source_worker.run(
      cfg,
      source,
      manager,
      guard_observing_ops(observed, guard_counts, resumed),
    )
  })
}

pub fn shutdown_drop_batch_runs_inside_accept_guard_test() {
  let saved_shutdown = shutdown.is_shutting_down()
  shutdown.set_shutting_down(False)
  let base_accepts = shutdown.active_accepts()
  let observed = process.new_subject()
  let guard_counts = process.new_subject()
  let resumed = process.new_subject()
  let worker = start_guard_test_worker(observed, guard_counts, resumed)
  suspend(worker)
  send_raw_string(worker, "b:shutdown")
  shutdown.set_shutting_down(True)
  resume(worker)
  // drop 判定が guard 取得後に行われていれば、drop_batch 実行中は
  // active_accepts が 1 増えている(旧実装は guard 前判定で base のまま)。
  let assert Ok(count) = process.receive(guard_counts, 2000)
  assert count == base_accepts + 1
  let assert Ok(Dropped(items)) = process.receive(observed, 1000)
  assert items == ["b:shutdown"]
  assert process.receive(observed, 50) == Error(Nil)
  assert wait_until(fn() { shutdown.active_accepts() == base_accepts }, 2000)
  process.kill(worker)
  shutdown.set_shutting_down(saved_shutdown)
  Nil
}

pub fn batch_handle_runs_inside_accept_guard_test() {
  let saved_shutdown = shutdown.is_shutting_down()
  shutdown.set_shutting_down(False)
  let base_accepts = shutdown.active_accepts()
  let observed = process.new_subject()
  let guard_counts = process.new_subject()
  let resumed = process.new_subject()
  let worker = start_guard_test_worker(observed, guard_counts, resumed)
  send_raw_string(worker, "b:guarded")
  let assert Ok(count) = process.receive(guard_counts, 2000)
  assert count == base_accepts + 1
  let assert Ok(Batch(items)) = process.receive(observed, 1000)
  assert items == ["b:guarded"]
  assert wait_until(fn() { shutdown.active_accepts() == base_accepts }, 2000)
  process.kill(worker)
  shutdown.set_shutting_down(saved_shutdown)
  Nil
}
