import gleam/bit_array
import gleam/dict
import gleam/erlang/process
import gleam/int
import gleam/list
import gleam/option.{None, Some}
import gleam/string
import mist
import simplifile
import vectum/clock
import vectum/config
import vectum/config_store
import vectum/delivery
import vectum/dispatcher
import vectum/event
import vectum/ingress
import vectum/metrics
import vectum/nats_manager
import vectum/registry
import vectum/shutdown
import vectum/storage

@external(erlang, "log_capture_ffi", "capture")
fn capture_output(body: fn() -> Nil) -> String

@external(erlang, "log_capture_ffi", "await_log")
fn await_log(pattern: String, timeout_ms: Int) -> Bool

@external(erlang, "source_test_ffi", "bytes")
fn raw_bytes(bytes: List(Int)) -> String

@external(erlang, "source_test_ffi", "range")
fn int_range(from: Int, to: Int) -> List(Int)

@external(erlang, "source_test_ffi", "queue_len")
fn queue_len(pid: process.Pid) -> Int

@external(erlang, "source_test_ffi", "suspend")
fn suspend(pid: process.Pid) -> Nil

@external(erlang, "source_test_ffi", "resume")
fn resume(pid: process.Pid) -> Nil

@external(erlang, "nats_ffi", "start")
fn server_start() -> Int

@external(erlang, "nats_ffi", "start_on")
fn server_start_on(port: Int) -> Int

@external(erlang, "nats_ffi", "stop")
fn server_stop(port: Int) -> Nil

@external(erlang, "nats_ffi", "publish")
fn server_publish(port: Int, subject: String, payload: String) -> Nil

@external(erlang, "nats_ffi", "publish_with_reply")
fn server_publish_with_reply(
  port: Int,
  subject: String,
  reply: String,
  payload: String,
) -> Nil

@external(erlang, "nats_ffi", "send_raw")
fn server_send_raw(port: Int, frame: String) -> Nil

@external(erlang, "nats_ffi", "send_ping")
fn server_send_ping(port: Int) -> Nil

@external(erlang, "nats_ffi", "drop_connections")
fn server_drop_connections(port: Int) -> Nil

@external(erlang, "nats_ffi", "connections")
fn server_connections(port: Int) -> Int

@external(erlang, "nats_ffi", "active_connections")
fn server_active_connections(port: Int) -> Int

@external(erlang, "nats_ffi", "connects")
fn server_connects(port: Int) -> List(String)

@external(erlang, "nats_ffi", "subscribes")
fn server_subscribes(port: Int) -> List(String)

@external(erlang, "nats_ffi", "pongs")
fn server_pongs(port: Int) -> Int

@external(erlang, "http_ffi", "send_raw_fast")
fn http_send_raw(port: Int, packet: BitArray) -> BitArray

type Saved {
  Saved(
    live: Result(config.Config, Nil),
    store: Result(storage.Store, Nil),
    metrics: Result(metrics.Metrics, Nil),
    shutdown: Bool,
  )
}

fn save_globals() -> Saved {
  let saved_shutdown = shutdown.is_shutting_down()
  shutdown.set_shutting_down(False)
  Saved(
    live: config_store.current(),
    store: registry.get_store(),
    metrics: registry.get_metrics(),
    shutdown: saved_shutdown,
  )
}

fn restore_globals(saved: Saved) -> Nil {
  case saved.live {
    Ok(live) -> config_store.publish(live)
    Error(_) -> config_store.clear()
  }
  case saved.store {
    Ok(store) -> registry.put_store(store)
    Error(_) -> Nil
  }
  case saved.metrics {
    Ok(m) -> registry.put_metrics(m)
    Error(_) -> Nil
  }
  shutdown.set_shutting_down(saved.shutdown)
  Nil
}

fn kill_subject(subject: process.Subject(a)) -> Nil {
  case process.subject_owner(subject) {
    Ok(pid) -> {
      process.unlink(pid)
      process.kill(pid)
    }
    Error(_) -> Nil
  }
  Nil
}

fn broker(port: Int) -> String {
  "nats://127.0.0.1:" <> int.to_string(port)
}

fn base_toml(
  port: Int,
  source_subject: String,
  queue_group: String,
  max_body_bytes: Int,
  routes: String,
) -> String {
  "[server]\n"
  <> "host = \"127.0.0.1\"\n"
  <> "max_body_bytes = "
  <> int.to_string(max_body_bytes)
  <> "\n\n"
  <> "[storage]\n"
  <> "path = \":memory:\"\n\n"
  <> "[[sources]]\n"
  <> "name = \"bus\"\n"
  <> "type = \"nats\"\n"
  <> "broker = \""
  <> broker(port)
  <> "\"\n"
  <> "subject = \""
  <> source_subject
  <> "\"\n"
  <> queue_group
  <> "type_from_json = \"type\"\n\n"
  <> "[[destinations]]\n"
  <> "name = \"http-out\"\n"
  <> "type = \"http\"\n"
  <> "url = \"http://127.0.0.1:9/out\"\n\n"
  <> routes
  <> "\n[delivery]\n"
  <> "jitter = false\n"
}

fn parse_config(
  toml: String,
  getenv: fn(String) -> Result(String, Nil),
) -> config.Config {
  let assert Ok(parsed) = config.parse_with(toml, getenv)
  parsed
}

fn no_env(_name: String) -> Result(String, Nil) {
  Error(Nil)
}

fn wait_until(cond: fn() -> Bool, timeout_ms: Int) -> Bool {
  case cond() {
    True -> True
    False ->
      case timeout_ms <= 0 {
        True -> False
        False -> {
          process.sleep(25)
          wait_until(cond, timeout_ms - 25)
        }
      }
  }
}

fn subscribed(port: Int, fragment: String) -> Bool {
  list.any(server_subscribes(port), fn(line) { string.contains(line, fragment) })
}

fn event_count(store: storage.Store) -> Int {
  case storage.call_list_events(store, None, None, 100) {
    Ok(events) -> list.length(events)
    Error(_) -> -1
  }
}

fn status_line(response: BitArray) -> String {
  let text = case bit_array.to_string(response) {
    Ok(text) -> text
    Error(_) -> ""
  }
  case string.split(text, "\r\n") {
    [first, ..] -> first
    [] -> text
  }
}

fn post_packet(path: String, body: String) -> BitArray {
  bit_array.from_string(
    "POST "
    <> path
    <> " HTTP/1.1\r\n"
    <> "host: 127.0.0.1\r\n"
    <> "content-type: application/json\r\n"
    <> "content-length: "
    <> int.to_string(string.byte_size(body))
    <> "\r\n"
    <> "connection: close\r\n\r\n"
    <> body,
  )
}

fn get_packet(path: String) -> BitArray {
  bit_array.from_string(
    "GET "
    <> path
    <> " HTTP/1.1\r\n"
    <> "host: 127.0.0.1\r\n"
    <> "connection: close\r\n\r\n",
  )
}

fn msg_frame(subject: String, payload: String) -> String {
  "MSG "
  <> subject
  <> " 1 "
  <> int.to_string(string.byte_size(payload))
  <> "\r\n"
  <> payload
  <> "\r\n"
}

fn source_setup(
  port: Int,
  toml: String,
) -> Result(
  #(config.Config, storage.Store, metrics.Metrics, nats_manager.Manager),
  Nil,
) {
  let cfg = parse_config(toml, no_env)
  let assert Ok(store) = storage.start(":memory:")
  let assert Ok(m) = metrics.start()
  registry.put_store(store)
  registry.put_metrics(m)
  config_store.publish(cfg)
  let assert Ok(started) = nats_manager.start_supervised(cfg)
  let manager = started.data
  let ready =
    wait_until(
      fn() {
        server_active_connections(port) >= 1
        && list.length(server_subscribes(port)) >= 1
      },
      5000,
    )
  case ready {
    True -> Ok(#(cfg, store, m, manager))
    False -> Error(Nil)
  }
}

fn source_teardown(
  manager: nats_manager.Manager,
  store: storage.Store,
  m: metrics.Metrics,
  saved: Saved,
  port: Int,
) -> Nil {
  nats_manager.stop(manager)
  let _ = wait_until(fn() { server_active_connections(port) == 0 }, 2000)
  server_stop(port)
  restore_globals(saved)
  kill_subject(store.subject)
  kill_subject(m.subject)
  Nil
}

pub fn source_message_persisted_routed_and_transformed_test() {
  let saved = save_globals()
  let port = server_start()
  let routes =
    "[[routes]]\n"
    <> "name = \"orders\"\n"
    <> "source = \"bus\"\n"
    <> "event = \"order.created\"\n"
    <> "destinations = [\"http-out\"]\n\n"
    <> "[routes.transform]\n"
    <> "set.\"routed_by\" = \"vectum\"\n"
  let toml =
    base_toml(port, "events.>", "queue_group = \"workers\"\n", 1024, routes)
  let assert Ok(#(_cfg, store, m, manager)) = source_setup(port, toml)
  assert subscribed(port, "SUB events.> workers 1")
  let assert [json] = server_connects(port)
  assert string.contains(json, "\"verbose\":false")
  assert string.contains(json, "\"pedantic\":false")
  assert string.contains(json, "\"protocol\":1")

  let _ =
    server_publish(
      port,
      "events.orders",
      "{\"type\":\"order.created\",\"orderNo\":\"A-1\"}",
    )
  let stored = wait_until(fn() { event_count(store) == 1 }, 4000)
  assert stored
  let assert Ok([persisted]) = storage.call_list_events(store, None, None, 10)
  assert persisted.source == "bus"
  assert persisted.event_type == "order.created"
  assert dict.get(persisted.metadata, "nats.subject") == Ok("events.orders")
  assert dict.get(persisted.metadata, "nats.queue_group") == Ok("workers")
  assert event.get_path(persisted.data, "orderNo") == Ok(event.String("A-1"))
  assert event.get_path(persisted.data, "routed_by") == Error(Nil)

  let assert Ok([delivery]) =
    storage.call_list_event_deliveries(store, persisted.id)
  assert delivery.destination == "http-out"
  assert delivery.status == storage.Pending
  let assert Ok([claimed]) = storage.call_claim_due(store, clock.now_ms(), 10)
  assert claimed.event_id == persisted.id
  let assert Some(payload) = claimed.payload
  let assert Ok(transformed) = event.parse_json(payload)
  assert event.get_path(transformed, "data.routed_by")
    == Ok(event.String("vectum"))
  assert event.get_path(transformed, "data.orderNo") == Ok(event.String("A-1"))

  let assert Ok(snap) = metrics.snapshot(m)
  assert snap.events_received == 1
  assert snap.events_rejected == 0
  source_teardown(manager, store, m, saved, port)
}

pub fn source_metadata_reply_filter_and_no_route_rejection_test() {
  let saved = save_globals()
  let port = server_start()
  let routes =
    "[[routes]]\n"
    <> "name = \"matched\"\n"
    <> "source = \"bus\"\n"
    <> "event = \"matched\"\n"
    <> "destinations = [\"http-out\"]\n\n"
    <> "[[routes.filters]]\n"
    <> "path = \"metadata.nats.subject\"\n"
    <> "op = \"eq\"\n"
    <> "value = \"events.matched\"\n"
  let toml = base_toml(port, "events.>", "", 1024, routes)
  let assert Ok(#(_cfg, store, m, manager)) = source_setup(port, toml)

  let _ =
    server_publish_with_reply(
      port,
      "events.matched",
      "reply.to",
      "{\"type\":\"matched\"}",
    )
  assert wait_until(fn() { event_count(store) == 1 }, 4000)
  let assert Ok([persisted]) = storage.call_list_events(store, None, None, 10)
  assert dict.get(persisted.metadata, "nats.subject") == Ok("events.matched")
  assert dict.get(persisted.metadata, "nats.reply") == Ok("reply.to")
  assert dict.get(persisted.metadata, "nats.queue_group") == Error(Nil)
  let assert Ok(deliveries) =
    storage.call_list_event_deliveries(store, persisted.id)
  assert list.length(deliveries) == 1

  // metadata フィルタに一致しない subject は route が無く拒否される。
  let _ = server_publish(port, "events.other", "{\"type\":\"matched\"}")
  assert wait_until(
    fn() {
      case metrics.snapshot(m) {
        Ok(snap) -> snap.events_rejected == 1
        Error(_) -> False
      }
    },
    4000,
  )
  assert event_count(store) == 1
  let assert Ok(snap) = metrics.snapshot(m)
  assert snap.events_received == 1
  source_teardown(manager, store, m, saved, port)
}

pub fn source_rejects_bad_messages_counts_and_keeps_adapter_alive_test() {
  let saved = save_globals()
  let port = server_start()
  let routes =
    "[[routes]]\n"
    <> "name = \"ok\"\n"
    <> "source = \"bus\"\n"
    <> "event = \"ok\"\n"
    <> "destinations = [\"http-out\"]\n\n"
    <> "[[routes]]\n"
    <> "name = \"fail\"\n"
    <> "source = \"bus\"\n"
    <> "event = \"fail\"\n"
    <> "destinations = [\"http-out\"]\n\n"
    <> "[routes.transform]\n"
    <> "rename.\"a\" = \"b\"\n"
  let toml = base_toml(port, "events.>", "", 64, routes)
  let cfg = parse_config(toml, no_env)
  let assert Ok(store) = storage.start(":memory:")
  let assert Ok(m) = metrics.start()
  registry.put_store(store)
  registry.put_metrics(m)
  config_store.publish(cfg)

  let logs =
    capture_output(fn() {
      let assert Ok(started) = nats_manager.start_supervised(cfg)
      let manager = started.data
      assert wait_until(
        fn() {
          server_active_connections(port) == 1
          && list.length(server_subscribes(port)) >= 1
        },
        5000,
      )

      // invalid JSON (400)
      let _ = server_publish(port, "events.x", "not-json")
      assert wait_until(fn() { rejected_count(m) >= 1 }, 3000)
      // missing type (400)
      let _ = server_publish(port, "events.x", "{\"foo\":1}")
      assert wait_until(fn() { rejected_count(m) >= 2 }, 3000)
      // transform failure (422)
      let _ =
        server_publish(port, "events.x", "{\"type\":\"fail\",\"a\":1,\"b\":2}")
      assert wait_until(fn() { rejected_count(m) >= 3 }, 3000)
      // no matching route (422)
      let _ = server_publish(port, "events.x", "{\"type\":\"unrouted\"}")
      assert wait_until(fn() { rejected_count(m) >= 4 }, 3000)
      // oversize payload (413; max_body_bytes = 64)
      let big =
        "{\"type\":\"ok\",\"pad\":\""
        <> string.join(list.repeat("x", 80), "")
        <> "\"}"
      assert string.byte_size(big) > 64
      let _ = server_publish(port, "events.x", big)
      assert wait_until(fn() { rejected_count(m) >= 5 }, 3000)

      assert event_count(store) == 0
      assert server_active_connections(port) == 1
      assert subscribed(port, "events.>")

      // 有効なメッセージは引き続き受理される。
      let _ = server_publish(port, "events.ok", "{\"type\":\"ok\",\"v\":1}")
      assert wait_until(fn() { event_count(store) == 1 }, 4000)
      let assert Ok(snap) = metrics.snapshot(m)
      assert snap.events_received == 1
      assert snap.events_rejected == 5

      nats_manager.stop(manager)
      assert wait_until(fn() { server_active_connections(port) == 0 }, 2000)
      Nil
    })
  server_stop(port)
  restore_globals(saved)
  kill_subject(store.subject)
  kill_subject(m.subject)

  assert string.contains(logs, "nats_connected")
  assert string.contains(logs, "nats_message_rejected")
  assert string.contains(logs, "event_rejected")
  assert string.contains(logs, "payload size exceeded")
  assert string.contains(logs, "invalid json")
  assert string.contains(logs, "missing event type")
  assert string.contains(logs, "no matching routes")
  assert string.contains(logs, "transform failed")
}

fn rejected_count(m: metrics.Metrics) -> Int {
  case metrics.snapshot(m) {
    Ok(snap) -> snap.events_rejected
    Error(_) -> -1
  }
}

pub fn source_reconnects_resubscribes_after_drop_test() {
  let saved = save_globals()
  let port = server_start()
  let routes =
    "[[routes]]\n"
    <> "name = \"ok\"\n"
    <> "source = \"bus\"\n"
    <> "event = \"ok\"\n"
    <> "destinations = [\"http-out\"]\n"
  let toml = base_toml(port, "events.>", "", 1024, routes)
  let cfg = parse_config(toml, no_env)
  let assert Ok(store) = storage.start(":memory:")
  let assert Ok(m) = metrics.start()
  registry.put_store(store)
  registry.put_metrics(m)
  config_store.publish(cfg)

  let logs =
    capture_output(fn() {
      let assert Ok(started) = nats_manager.start_supervised(cfg)
      let manager = started.data
      assert wait_until(
        fn() {
          server_active_connections(port) == 1
          && list.length(server_subscribes(port)) >= 1
        },
        5000,
      )

      let _ = server_drop_connections(port)
      assert wait_until(
        fn() {
          server_connections(port) >= 2
          && server_active_connections(port) == 1
          && list.length(server_subscribes(port)) >= 2
        },
        5000,
      )

      let _ = server_publish(port, "events.ok", "{\"type\":\"ok\"}")
      assert wait_until(fn() { event_count(store) == 1 }, 4000)

      nats_manager.stop(manager)
      assert wait_until(fn() { server_active_connections(port) == 0 }, 2000)
      Nil
    })
  server_stop(port)
  restore_globals(saved)
  kill_subject(store.subject)
  kill_subject(m.subject)

  assert string.contains(logs, "nats_disconnected")
  assert string.contains(logs, "nats_reconnecting")
  assert list.length(string.split(logs, "\"msg\":\"nats_connected\"")) >= 3
}

pub fn source_waits_for_broker_to_become_available_test() {
  let saved = save_globals()
  let port = server_start()
  server_stop(port)
  let routes =
    "[[routes]]\n"
    <> "name = \"ok\"\n"
    <> "source = \"bus\"\n"
    <> "event = \"ok\"\n"
    <> "destinations = [\"http-out\"]\n"
  let toml = base_toml(port, "events.>", "", 1024, routes)
  let cfg = parse_config(toml, no_env)
  let assert Ok(store) = storage.start(":memory:")
  let assert Ok(m) = metrics.start()
  registry.put_store(store)
  registry.put_metrics(m)
  config_store.publish(cfg)
  let assert Ok(started) = nats_manager.start_supervised(cfg)
  let manager = started.data
  process.sleep(200)
  assert list.length(nats_manager.worker_pids(manager)) == 1

  let started_port = server_start_on(port)
  assert started_port == port
  assert wait_until(
    fn() {
      server_active_connections(port) == 1
      && list.length(server_subscribes(port)) >= 1
    },
    5000,
  )
  let _ = server_publish(port, "events.ok", "{\"type\":\"ok\"}")
  assert wait_until(fn() { event_count(store) == 1 }, 4000)

  source_teardown(manager, store, m, saved, port)
}

pub fn source_hot_reload_removes_and_reconfigures_worker_test() {
  let saved = save_globals()
  let port = server_start()
  let path = "tmp/vectum-nats-reload-test.toml"
  let _ = simplifile.delete(path)
  let routes =
    "[[routes]]\n"
    <> "name = \"ok\"\n"
    <> "source = \"bus\"\n"
    <> "event = \"ok\"\n"
    <> "destinations = [\"http-out\"]\n"
  let initial_toml = base_toml(port, "events.>", "", 1024, routes)
  let assert Ok(_) = simplifile.write(path, initial_toml)
  let assert Ok(cfg) = config_store.reload_with(path, no_env)
  let assert Ok(store) = storage.start(":memory:")
  let assert Ok(m) = metrics.start()
  registry.put_store(store)
  registry.put_metrics(m)
  let assert Ok(started) = nats_manager.start_supervised(cfg)
  let manager = started.data
  assert wait_until(
    fn() {
      server_active_connections(port) == 1 && subscribed(port, "events.>")
    },
    5000,
  )

  // NATS source を削除する reload → worker 停止。
  let no_nats_toml =
    "[server]\nhost = \"127.0.0.1\"\nmax_body_bytes = 1024\n\n"
    <> "[storage]\npath = \":memory:\"\n\n"
    <> "[[sources]]\nname = \"internal\"\ntype_from_json = \"type\"\n\n"
    <> "[[destinations]]\nname = \"http-out\"\ntype = \"http\"\n"
    <> "url = \"http://127.0.0.1:9/out\"\n\n"
    <> "[[routes]]\nname = \"internal\"\nsource = \"internal\"\n"
    <> "event = \"*\"\ndestinations = [\"http-out\"]\n"
  let assert Ok(_) = simplifile.write(path, no_nats_toml)
  let assert Ok(_) = config_store.reload_with(path, no_env)
  assert wait_until(
    fn() {
      server_active_connections(port) == 0
      && nats_manager.worker_pids(manager) == []
    },
    5000,
  )

  // subject を変えて再追加 → 新しい購読で再接続。
  let changed_routes =
    "[[routes]]\n"
    <> "name = \"ok\"\n"
    <> "source = \"bus\"\n"
    <> "event = \"ok\"\n"
    <> "destinations = [\"http-out\"]\n"
  let changed_toml = base_toml(port, "changed.>", "", 1024, changed_routes)
  let assert Ok(_) = simplifile.write(path, changed_toml)
  let assert Ok(_) = config_store.reload_with(path, no_env)
  assert wait_until(
    fn() {
      server_active_connections(port) == 1 && subscribed(port, "changed.>")
    },
    5000,
  )
  let _ = server_publish(port, "changed.x", "{\"type\":\"ok\"}")
  assert wait_until(fn() { event_count(store) == 1 }, 4000)

  nats_manager.stop(manager)
  let _ = wait_until(fn() { server_active_connections(port) == 0 }, 2000)
  server_stop(port)
  let _ = simplifile.delete(path)
  restore_globals(saved)
  kill_subject(store.subject)
  kill_subject(m.subject)
}

pub fn worker_kill_isolated_from_http_ingress_and_restarts_test() {
  let saved = save_globals()
  let port = server_start()
  let toml =
    "[server]\n"
    <> "host = \"127.0.0.1\"\n"
    <> "max_body_bytes = 1024\n\n"
    <> "[storage]\n"
    <> "path = \":memory:\"\n\n"
    <> "[[sources]]\n"
    <> "name = \"bus\"\n"
    <> "type = \"nats\"\n"
    <> "broker = \""
    <> broker(port)
    <> "\"\n"
    <> "subject = \"events.>\"\n"
    <> "type_from_json = \"type\"\n\n"
    <> "[[sources]]\n"
    <> "name = \"internal\"\n"
    <> "type_from_json = \"type\"\n\n"
    <> "[[destinations]]\n"
    <> "name = \"http-out\"\n"
    <> "type = \"http\"\n"
    <> "url = \"http://127.0.0.1:9/out\"\n\n"
    <> "[[routes]]\n"
    <> "name = \"bus\"\n"
    <> "source = \"bus\"\n"
    <> "event = \"*\"\n"
    <> "destinations = [\"http-out\"]\n\n"
    <> "[[routes]]\n"
    <> "name = \"internal\"\n"
    <> "source = \"internal\"\n"
    <> "event = \"*\"\n"
    <> "destinations = [\"http-out\"]\n\n"
    <> "[delivery]\n"
    <> "jitter = false\n"
  let cfg = parse_config(toml, no_env)
  let assert Ok(store) = storage.start(":memory:")
  let assert Ok(m) = metrics.start()
  registry.put_store(store)
  registry.put_metrics(m)
  config_store.publish(cfg)
  let assert Ok(started) = nats_manager.start_supervised(cfg)
  let manager = started.data
  assert wait_until(
    fn() {
      server_active_connections(port) == 1 && subscribed(port, "events.>")
    },
    5000,
  )

  let port_subject = process.new_subject()
  let assert Ok(ingress_started) =
    ingress.service_from_registry()
    |> mist.new
    |> mist.after_start(fn(port, _scheme, _address) {
      process.send(port_subject, port)
      Nil
    })
    |> mist.bind("127.0.0.1")
    |> mist.port(0)
    |> mist.start
  let assert Ok(http_port) = process.receive(port_subject, 5000)

  let workers = nats_manager.worker_pids(manager)
  let assert [first_worker] = workers
  assert first_worker.0 == "bus"
  let first_pid = first_worker.1
  process.kill(first_pid)
  assert wait_until(
    fn() {
      server_connections(port) >= 2
      && server_active_connections(port) == 1
      && list.length(server_subscribes(port)) >= 2
      && case nats_manager.worker_pids(manager) {
        [entry] -> entry.1 != first_pid
        _ -> False
      }
    },
    5000,
  )

  // HTTP ingress は adapter kill 中も healthy。
  let ready = http_send_raw(http_port, get_packet("/ready"))
  assert string.starts_with(status_line(ready), "HTTP/1.1 200")
  let post =
    http_send_raw(
      http_port,
      post_packet("/events/internal", "{\"type\":\"ping\"}"),
    )
  assert string.starts_with(status_line(post), "HTTP/1.1 202")
  assert wait_until(fn() { event_count(store) == 1 }, 2000)

  // Dispatcher / storage も通常どおり動く。
  let assert Ok(1) =
    dispatcher.tick(cfg, store, m, fn(_outgoing) { delivery.Status(200, None) })
  assert wait_until(
    fn() {
      case metrics.snapshot(m) {
        Ok(snap) -> snap.deliveries_success >= 1
        Error(_) -> False
      }
    },
    3000,
  )

  // Restart 後の adapter もメッセージを処理できる。
  let _ = server_publish(port, "events.after", "{\"type\":\"ping\"}")
  assert wait_until(fn() { event_count(store) == 2 }, 4000)

  process.unlink(ingress_started.pid)
  process.kill(ingress_started.pid)
  source_teardown(manager, store, m, saved, port)
}

pub fn shutdown_drops_messages_closes_socket_and_resumes_test() {
  let saved = save_globals()
  let port = server_start()
  let routes =
    "[[routes]]\n"
    <> "name = \"ok\"\n"
    <> "source = \"bus\"\n"
    <> "event = \"ok\"\n"
    <> "destinations = [\"http-out\"]\n"
  let toml = base_toml(port, "events.>", "", 1024, routes)
  let assert Ok(#(_cfg, store, m, manager)) = source_setup(port, toml)
  let initial_subscribes = list.length(server_subscribes(port))

  shutdown.set_shutting_down(True)
  let _ = server_publish(port, "events.ok", "{\"type\":\"ok\"}")
  assert wait_until(
    fn() {
      server_active_connections(port) == 0
      && nats_manager.worker_pids(manager) == []
    },
    4000,
  )
  process.sleep(100)
  assert event_count(store) == 0

  shutdown.set_shutting_down(False)
  assert wait_until(
    fn() {
      server_active_connections(port) == 1
      && list.length(server_subscribes(port)) > initial_subscribes
    },
    5000,
  )
  let _ = server_publish(port, "events.ok", "{\"type\":\"ok\"}")
  assert wait_until(fn() { event_count(store) == 1 }, 4000)

  source_teardown(manager, store, m, saved, port)
}

pub fn source_auth_credentials_and_no_secret_logs_test() {
  let saved = save_globals()
  let port = server_start()
  let token_secret = "nats-source-token-secret"
  let password_secret = "nats-source-pass-secret"
  let toml =
    "[storage]\npath = \":memory:\"\n\n"
    <> "[[sources]]\nname = \"token-bus\"\ntype = \"nats\"\n"
    <> "broker = \""
    <> broker(port)
    <> "\"\nsubject = \"a.>\"\n"
    <> "token_env = \"NATS_SRC_TOKEN\"\ntype_fixed = \"ping\"\n\n"
    <> "[[sources]]\nname = \"pass-bus\"\ntype = \"nats\"\n"
    <> "broker = \""
    <> broker(port)
    <> "\"\nsubject = \"b.>\"\n"
    <> "username = \"alice\"\npassword_env = \"NATS_SRC_PASS\"\n"
    <> "type_fixed = \"ping\"\n"
  let getenv = fn(name: String) {
    case name {
      "NATS_SRC_TOKEN" -> Ok(token_secret)
      "NATS_SRC_PASS" -> Ok(password_secret)
      _ -> Error(Nil)
    }
  }
  let cfg = parse_config(toml, getenv)
  let assert Ok(store) = storage.start(":memory:")
  let assert Ok(m) = metrics.start()
  registry.put_store(store)
  registry.put_metrics(m)
  config_store.publish(cfg)
  let logs =
    capture_output(fn() {
      let assert Ok(started) = nats_manager.start_supervised(cfg)
      let manager = started.data
      assert wait_until(
        fn() {
          server_active_connections(port) == 2
          && list.length(server_subscribes(port)) >= 2
        },
        5000,
      )
      let assert 2 = list.length(server_connects(port))
      assert list.any(server_connects(port), fn(json) {
        string.contains(json, "\"auth_token\":\"" <> token_secret <> "\"")
      })
      assert list.any(server_connects(port), fn(json) {
        string.contains(json, "\"user\":\"alice\"")
        && string.contains(json, "\"pass\":\"" <> password_secret <> "\"")
      })
      nats_manager.stop(manager)
      assert wait_until(fn() { server_active_connections(port) == 0 }, 2000)
      Nil
    })
  server_stop(port)
  restore_globals(saved)
  kill_subject(store.subject)
  kill_subject(m.subject)
  assert string.contains(logs, "nats_connected")
  assert !string.contains(logs, token_secret)
  assert !string.contains(logs, password_secret)
}

pub fn source_handles_fragmented_coalesced_frames_and_err_reconnect_test() {
  let saved = save_globals()
  let port = server_start()
  let routes =
    "[[routes]]\n"
    <> "name = \"ok\"\n"
    <> "source = \"bus\"\n"
    <> "event = \"ok\"\n"
    <> "destinations = [\"http-out\"]\n"
  let toml = base_toml(port, "events.>", "", 1024, routes)
  let assert Ok(#(_cfg, store, m, manager)) = source_setup(port, toml)

  // 2 frames を 1 TCP write に連結して送る。
  let coalesced =
    msg_frame("events.one", "{\"type\":\"ok\",\"n\":1}")
    <> msg_frame("events.two", "{\"type\":\"ok\",\"n\":2}")
  let _ = server_send_raw(port, coalesced)
  assert wait_until(fn() { event_count(store) == 2 }, 4000)

  // 1 frame を 2 回に分けて送る。
  let frame = msg_frame("events.frag", "{\"type\":\"ok\",\"n\":3}")
  let split_at = 12
  let first = string.slice(frame, 0, split_at)
  let rest = string.drop_start(frame, split_at)
  let _ = server_send_raw(port, first)
  process.sleep(60)
  let _ = server_send_raw(port, rest)
  assert wait_until(fn() { event_count(store) == 3 }, 4000)

  // server PING → client PONG
  let _ = server_send_ping(port)
  assert wait_until(fn() { server_pongs(port) >= 1 }, 3000)

  // -ERR で切断され再接続・再購読する。
  let _ = server_send_raw(port, "-ERR 'Stale Connection'\r\n")
  assert wait_until(
    fn() {
      server_connections(port) >= 2
      && server_active_connections(port) == 1
      && list.length(server_subscribes(port)) >= 2
    },
    5000,
  )
  let _ = server_publish(port, "events.after", "{\"type\":\"ok\",\"n\":4}")
  assert wait_until(fn() { event_count(store) == 4 }, 4000)

  source_teardown(manager, store, m, saved, port)
}

pub fn source_discards_oversize_coalesced_frames_and_recovers_from_malformed_line_test() {
  let saved = save_globals()
  let port = server_start()
  let routes =
    "[[routes]]\n"
    <> "name = \"ok\"\n"
    <> "source = \"bus\"\n"
    <> "event = \"ok\"\n"
    <> "destinations = [\"http-out\"]\n"
  let toml = base_toml(port, "events.>", "", 64, routes)
  let cfg = parse_config(toml, no_env)
  let assert Ok(store) = storage.start(":memory:")
  let assert Ok(m) = metrics.start()
  registry.put_store(store)
  registry.put_metrics(m)
  config_store.publish(cfg)

  let logs =
    capture_output(fn() {
      let assert Ok(started) = nats_manager.start_supervised(cfg)
      let manager = started.data
      assert wait_until(
        fn() {
          server_active_connections(port) == 1
          && list.length(server_subscribes(port)) >= 1
        },
        5000,
      )

      // Oversize MSG (payload > max_body_bytes 64) coalesced with a valid
      // MSG: the oversize body is discarded and the parser resynchronizes on
      // the following frame without dropping the connection.
      let big_payload =
        "{\"type\":\"ok\",\"pad\":\""
        <> string.join(list.repeat("x", 80), "")
        <> "\"}"
      let valid_payload = "{\"type\":\"ok\",\"v\":1}"
      let raw =
        "MSG events.big 1 "
        <> int.to_string(string.byte_size(big_payload))
        <> "\r\n"
        <> big_payload
        <> "\r\n"
        <> "MSG events.ok 1 "
        <> int.to_string(string.byte_size(valid_payload))
        <> "\r\n"
        <> valid_payload
        <> "\r\n"
      let _ = server_send_raw(port, raw)
      assert wait_until(
        fn() { rejected_count(m) >= 1 && event_count(store) == 1 },
        4000,
      )
      let assert Ok([stored]) = storage.call_list_events(store, None, None, 10)
      assert event.get_path(stored.data, "v") == Ok(event.Int(1))
      assert server_active_connections(port) == 1

      // Malformed MSG size line is a protocol error: log, disconnect,
      // reconnect, resubscribe, and keep processing later messages.
      let _ = server_send_raw(port, "MSG events.bad 1 nope\r\n")
      assert wait_until(
        fn() {
          server_connections(port) >= 2
          && server_active_connections(port) == 1
          && list.length(server_subscribes(port)) >= 2
        },
        5000,
      )
      let _ = server_publish(port, "events.after", "{\"type\":\"ok\",\"v\":2}")
      assert wait_until(fn() { event_count(store) == 2 }, 4000)

      let workers =
        list.map(nats_manager.worker_pids(manager), fn(item) { item.1 })
      nats_manager.stop(manager)
      assert wait_until(
        fn() {
          !process.is_alive(started.pid)
          && list.all(workers, fn(pid) { !process.is_alive(pid) })
          && server_active_connections(port) == 0
        },
        4000,
      )
      Nil
    })
  server_stop(port)
  restore_globals(saved)
  kill_subject(store.subject)
  kill_subject(m.subject)

  assert string.contains(logs, "nats_message_rejected")
  assert string.contains(logs, "payload size exceeded")
  assert string.contains(logs, "nats_error")
  assert string.contains(logs, "invalid MSG size")
}

pub fn source_rejects_invalid_utf8_without_dropping_connection_test() {
  let saved = save_globals()
  let port = server_start()
  let routes =
    "[[routes]]\n"
    <> "name = \"ok\"\n"
    <> "source = \"bus\"\n"
    <> "event = \"ok\"\n"
    <> "destinations = [\"http-out\"]\n"
  let toml = base_toml(port, "events.>", "", 1024, routes)
  let cfg = parse_config(toml, no_env)
  let assert Ok(store) = storage.start(":memory:")
  let assert Ok(m) = metrics.start()
  registry.put_store(store)
  registry.put_metrics(m)
  config_store.publish(cfg)

  let logs =
    capture_output(fn() {
      let assert Ok(started) = nats_manager.start_supervised(cfg)
      let manager = started.data
      assert wait_until(
        fn() {
          server_active_connections(port) == 1
          && list.length(server_subscribes(port)) >= 1
        },
        5000,
      )

      let invalid = raw_bytes([0xff, 0xfe, 0xfd, 0x80])
      let frame =
        "MSG events.bad 1 "
        <> int.to_string(string.byte_size(invalid))
        <> "\r\n"
        <> invalid
        <> "\r\n"
      let _ = server_send_raw(port, frame)
      assert wait_until(fn() { rejected_count(m) == 1 }, 3000)
      assert event_count(store) == 0
      assert server_active_connections(port) == 1

      // 不正 UTF-8 を拒否した後も同じ接続で正常メッセージを処理できる。
      let _ = server_publish(port, "events.ok", "{\"type\":\"ok\"}")
      assert wait_until(fn() { event_count(store) == 1 }, 4000)
      let assert Ok(snap) = metrics.snapshot(m)
      assert snap.events_received == 1
      assert snap.events_rejected == 1

      nats_manager.stop(manager)
      assert wait_until(fn() { server_active_connections(port) == 0 }, 2000)
      Nil
    })
  server_stop(port)
  restore_globals(saved)
  kill_subject(store.subject)
  kill_subject(m.subject)

  assert string.contains(logs, "nats_message_rejected")
  assert string.contains(logs, "invalid json")
  assert string.contains(logs, "\"size\":\"4\"")
}

pub fn source_burst_backpressure_persists_every_message_test() {
  let saved = save_globals()
  let port = server_start()
  let routes =
    "[[routes]]\n"
    <> "name = \"ok\"\n"
    <> "source = \"bus\"\n"
    <> "event = \"ok\"\n"
    <> "destinations = [\"http-out\"]\n"
  let toml = base_toml(port, "events.burst", "", 1024, routes)
  let assert Ok(#(_cfg, store, m, manager)) = source_setup(port, toml)
  let total = 180
  list.each(int_range(1, total), fn(n) {
    server_publish(
      port,
      "events.burst",
      "{\"type\":\"ok\",\"n\":" <> int.to_string(n) <> "}",
    )
  })
  assert wait_until(
    fn() {
      case storage.call_list_events(store, None, None, 1000) {
        Ok(events) -> list.length(events) == total
        Error(_) -> False
      }
    },
    8000,
  )
  let assert Ok(events) = storage.call_list_events(store, None, None, 1000)
  assert list.length(events) == total
  let ns =
    list.map(events, fn(item) {
      case event.get_path(item.data, "n") {
        Ok(event.Int(n)) -> n
        _ -> -1
      }
    })
  assert list.all(ns, fn(n) { n >= 1 && n <= total })
  let seen = list.fold(ns, dict.new(), fn(acc, n) { dict.insert(acc, n, True) })
  assert dict.size(seen) == total
  source_teardown(manager, store, m, saved, port)
}

pub fn batch_mixed_persistence_and_rejections_preserve_metadata_test() {
  let saved = save_globals()
  let port = server_start()
  let routes =
    "[[routes]]\n"
    <> "name = \"ok\"\n"
    <> "source = \"bus\"\n"
    <> "event = \"ok\"\n"
    <> "destinations = [\"http-out\"]\n"
  let toml = base_toml(port, "events.batch", "", 1024, routes)
  let logs =
    capture_output(fn() {
      let assert Ok(#(_cfg, store, m, manager)) = source_setup(port, toml)
      let workers = nats_manager.worker_pids(manager)
      let assert [entry] = workers
      let worker = entry.1
      suspend(worker)
      let base = queue_len(worker)
      let _ = server_publish(port, "events.batch", "{\"type\":\"ok\",\"n\":1}")
      let _ = server_publish(port, "events.batch", "{invalid")
      let _ = server_publish(port, "events.batch", "{\"type\":\"ok\",\"n\":2}")
      let _ = server_publish(port, "events.batch", "{\"type\":\"unrouted\"}")
      let _ = server_publish(port, "events.batch", "{\"type\":\"ok\",\"n\":3}")
      assert wait_until(fn() { queue_len(worker) >= base + 5 }, 3000)
      resume(worker)
      assert wait_until(
        fn() { event_count(store) == 3 && rejected_count(m) == 2 },
        4000,
      )
      let assert Ok(events) = storage.call_list_events(store, None, None, 10)
      assert list.length(events) == 3
      let ns =
        list.map(events, fn(item) {
          case event.get_path(item.data, "n") {
            Ok(event.Int(n)) -> n
            _ -> -1
          }
        })
      assert list.sort(ns, int.compare) == [1, 2, 3]
      assert list.all(events, fn(item) {
        dict.get(item.metadata, "nats.subject") == Ok("events.batch")
      })
      let assert Ok(snap) = metrics.snapshot(m)
      assert snap.events_received == 3
      assert snap.events_rejected == 2
      source_teardown(manager, store, m, saved, port)
      Nil
    })
  assert string.contains(logs, "nats_message_rejected")
  assert string.contains(logs, "invalid json")
  assert string.contains(logs, "no matching routes")
  assert string.contains(logs, "event_accepted")
  Nil
}

/// Metrics actor の再起動中(死んだ handle が registry に残る状態)でも、
/// Store が生存していれば NATS source は受理・永続化・拒否ログを継続する。
pub fn source_persists_when_metrics_actor_is_unavailable_test() {
  let saved = save_globals()
  let port = server_start()
  let routes =
    "[[routes]]\n"
    <> "name = \"ok\"\n"
    <> "source = \"bus\"\n"
    <> "event = \"ok\"\n"
    <> "destinations = [\"http-out\"]\n"
  let toml = base_toml(port, "events.>", "", 1024, routes)
  let logs =
    capture_output(fn() {
      let assert Ok(#(_cfg, store, m, manager)) = source_setup(port, toml)
      // Metrics actor だけを停止し、registry には死んだ handle を残す。
      kill_subject(m.subject)
      assert wait_until(
        fn() {
          case registry.get_metrics_alive() {
            Error(_) -> True
            Ok(_) -> False
          }
        },
        2000,
      )

      let _ = server_publish(port, "events.ok", "{\"type\":\"ok\",\"n\":1}")
      assert wait_until(fn() { event_count(store) == 1 }, 4000)
      let assert Ok([stored]) = storage.call_list_events(store, None, None, 10)
      assert event.get_path(stored.data, "n") == Ok(event.Int(1))

      // 拒否経路も Metrics 不在でログを出して継続する。
      let _ = server_publish(port, "events.no-route", "{\"type\":\"other\"}")
      assert await_log("nats_message_rejected", 3000)
      assert event_count(store) == 1

      source_teardown(manager, store, m, saved, port)
      Nil
    })
  assert string.contains(logs, "event_accepted")
  assert string.contains(logs, "event_rejected")
  assert string.contains(logs, "nats_message_rejected")
  assert !string.contains(logs, "storage unavailable")
  Nil
}
