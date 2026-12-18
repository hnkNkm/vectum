import gleam/dynamic.{type Dynamic}
import gleam/dynamic/decode
import gleam/erlang/process.{type Pid}
import gleam/list
import vectum/config
import vectum/source_worker

@external(erlang, "source_test_ffi", "send_raw_string")
fn send_raw_string(pid: Pid, message: String) -> Nil

@external(erlang, "source_test_ffi", "send_raw_int")
fn send_raw_int(pid: Pid, value: Int) -> Nil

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
