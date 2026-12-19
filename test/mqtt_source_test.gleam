import gleam/bit_array
import gleam/dict
import gleam/erlang/process
import gleam/int
import gleam/list
import gleam/option.{None, Some}
import gleam/string
import mist
import simplifile
import sqlight
import vectum/clock
import vectum/config
import vectum/config_store
import vectum/delivery
import vectum/dispatcher
import vectum/event
import vectum/ingress
import vectum/metrics
import vectum/mqtt_manager
import vectum/nats_manager
import vectum/registry
import vectum/shutdown
import vectum/storage

@external(erlang, "log_capture_ffi", "capture")
fn capture_output(body: fn() -> Nil) -> String

@external(erlang, "source_test_ffi", "bytes")
fn raw_bytes(bytes: List(Int)) -> String

@external(erlang, "source_test_ffi", "range")
fn int_range(from: Int, to: Int) -> List(Int)

@external(erlang, "source_test_ffi", "mqtt_publish_packet")
fn mqtt_publish_packet(
  topic: String,
  payload: String,
  qos: Int,
  retain: Bool,
  packet_id: Int,
  dup: Bool,
) -> String

@external(erlang, "log_capture_ffi", "await_log")
fn await_log(pattern: String, timeout_ms: Int) -> Bool

@external(erlang, "source_test_ffi", "queue_len")
fn queue_len(pid: process.Pid) -> Int

@external(erlang, "source_test_ffi", "suspend")
fn suspend(pid: process.Pid) -> Nil

@external(erlang, "source_test_ffi", "resume")
fn resume(pid: process.Pid) -> Nil

@external(erlang, "source_test_ffi", "send_invalid_reply")
fn send_invalid_reply(
  subject: process.Subject(
    Result(List(Result(List(storage.Delivery), sqlight.Error)), sqlight.Error),
  ),
) -> Nil

@external(erlang, "mqtt_ffi", "start")
fn server_start() -> Int

@external(erlang, "mqtt_ffi", "start_on")
fn server_start_on(port: Int) -> Int

@external(erlang, "mqtt_ffi", "stop")
fn server_stop(port: Int) -> Nil

@external(erlang, "mqtt_ffi", "publish_qos")
fn server_publish_qos(
  port: Int,
  topic: String,
  payload: String,
  qos: Int,
  retain: Bool,
) -> Nil

@external(erlang, "mqtt_ffi", "publish_fragmented")
fn server_publish_fragmented(
  port: Int,
  topic: String,
  payload: String,
  qos: Int,
  retain: Bool,
  split_at: Int,
) -> Nil

@external(erlang, "mqtt_ffi", "publish_coalesced")
fn server_publish_coalesced(
  port: Int,
  topic1: String,
  payload1: String,
  topic2: String,
  payload2: String,
  qos: Int,
  retain: Bool,
) -> Nil

@external(erlang, "mqtt_ffi", "send_raw")
fn server_send_raw(port: Int, packet: String) -> Nil

@external(erlang, "mqtt_ffi", "drop_connections")
fn server_drop_connections(port: Int) -> Nil

@external(erlang, "mqtt_ffi", "connections")
fn server_connections(port: Int) -> Int

@external(erlang, "mqtt_ffi", "active_connections")
fn server_active_connections(port: Int) -> Int

@external(erlang, "mqtt_ffi", "connects")
fn server_connects(port: Int) -> List(#(String, String, String, Int, Bool))

@external(erlang, "mqtt_ffi", "subscribes")
fn server_subscribes(port: Int) -> List(#(Int, String, Int))

@external(erlang, "mqtt_ffi", "pubacks")
fn server_pubacks(port: Int) -> List(Int)

@external(erlang, "mqtt_ffi", "pingreqs")
fn server_pingreqs(port: Int) -> Int

@external(erlang, "http_ffi", "send_raw_fast")
fn http_send_raw(port: Int, packet: BitArray) -> BitArray

@external(erlang, "nats_ffi", "start")
fn nats_server_start() -> Int

@external(erlang, "nats_ffi", "stop")
fn nats_server_stop(port: Int) -> Nil

@external(erlang, "nats_ffi", "publish")
fn nats_server_publish(port: Int, subject: String, payload: String) -> Nil

@external(erlang, "nats_ffi", "active_connections")
fn nats_server_active(port: Int) -> Int

@external(erlang, "nats_ffi", "subscribes")
fn nats_server_subscribes(port: Int) -> List(String)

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
  "mqtt://127.0.0.1:" <> int.to_string(port)
}

fn base_toml(
  port: Int,
  topic: String,
  qos: Int,
  keepalive: Int,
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
  <> "type = \"mqtt\"\n"
  <> "broker = \""
  <> broker(port)
  <> "\"\n"
  <> "topic = \""
  <> topic
  <> "\"\n"
  <> "qos = "
  <> int.to_string(qos)
  <> "\n"
  <> "keepalive = "
  <> int.to_string(keepalive)
  <> "\n"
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

fn subscribed(port: Int, topic_filter: String) -> Bool {
  list.any(server_subscribes(port), fn(entry) {
    let #(_packet_id, topic, _qos) = entry
    topic == topic_filter
  })
}

fn event_count(store: storage.Store) -> Int {
  case storage.call_list_events(store, None, None, 100) {
    Ok(events) -> list.length(events)
    Error(_) -> -1
  }
}

fn rejected_count(m: metrics.Metrics) -> Int {
  case metrics.snapshot(m) {
    Ok(snap) -> snap.events_rejected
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

fn source_setup(
  port: Int,
  topic: String,
  toml: String,
) -> Result(
  #(config.Config, storage.Store, metrics.Metrics, mqtt_manager.Manager),
  Nil,
) {
  let cfg = parse_config(toml, no_env)
  let assert Ok(store) = storage.start(":memory:")
  let assert Ok(m) = metrics.start()
  registry.put_store(store)
  registry.put_metrics(m)
  config_store.publish(cfg)
  let assert Ok(started) = mqtt_manager.start_supervised(cfg)
  let manager = started.data
  let ready =
    wait_until(
      fn() { server_active_connections(port) >= 1 && subscribed(port, topic) },
      5000,
    )
  case ready {
    True -> Ok(#(cfg, store, m, manager))
    False -> Error(Nil)
  }
}

fn source_teardown(
  manager: mqtt_manager.Manager,
  store: storage.Store,
  m: metrics.Metrics,
  saved: Saved,
  port: Int,
) -> Nil {
  mqtt_manager.stop(manager)
  let _ = wait_until(fn() { server_active_connections(port) == 0 }, 2000)
  server_stop(port)
  restore_globals(saved)
  kill_subject(store.subject)
  kill_subject(m.subject)
  Nil
}

pub fn source_message_persisted_routed_transformed_and_pubacked_test() {
  let saved = save_globals()
  let port = server_start()
  let routes =
    "[[routes]]\n"
    <> "name = \"telemetry\"\n"
    <> "source = \"bus\"\n"
    <> "event = \"reading\"\n"
    <> "destinations = [\"http-out\"]\n\n"
    <> "[routes.transform]\n"
    <> "set.\"routed_by\" = \"vectum\"\n"
  let toml = base_toml(port, "sensors/+/telemetry", 1, 60, 1024, routes)
  let assert Ok(#(_cfg, store, m, manager)) =
    source_setup(port, "sensors/+/telemetry", toml)
  assert server_subscribes(port) == [#(1, "sensors/+/telemetry", 1)]

  server_publish_qos(
    port,
    "sensors/room1/telemetry",
    "{\"type\":\"reading\",\"v\":21}",
    1,
    True,
  )
  assert wait_until(
    fn() { event_count(store) == 1 && server_pubacks(port) == [1] },
    4000,
  )
  let assert Ok([persisted]) = storage.call_list_events(store, None, None, 10)
  assert persisted.source == "bus"
  assert persisted.event_type == "reading"
  assert dict.get(persisted.metadata, "mqtt.topic")
    == Ok("sensors/room1/telemetry")
  assert dict.get(persisted.metadata, "mqtt.qos") == Ok("1")
  assert dict.get(persisted.metadata, "mqtt.retain") == Ok("true")
  assert event.get_path(persisted.data, "v") == Ok(event.Int(21))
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
  assert event.get_path(transformed, "data.v") == Ok(event.Int(21))

  let assert Ok(snap) = metrics.snapshot(m)
  assert snap.events_received == 1
  assert snap.events_rejected == 0
  source_teardown(manager, store, m, saved, port)
}

pub fn source_metadata_filter_and_qos0_metadata_test() {
  let saved = save_globals()
  let port = server_start()
  let routes =
    "[[routes]]\n"
    <> "name = \"matched\"\n"
    <> "source = \"bus\"\n"
    <> "event = \"matched\"\n"
    <> "destinations = [\"http-out\"]\n\n"
    <> "[[routes.filters]]\n"
    <> "path = \"metadata.mqtt.topic\"\n"
    <> "op = \"eq\"\n"
    <> "value = \"sensors/room1/temp\"\n"
  let toml = base_toml(port, "sensors/#", 0, 60, 1024, routes)
  let assert Ok(#(_cfg, store, m, manager)) =
    source_setup(port, "sensors/#", toml)

  server_publish_qos(
    port,
    "sensors/room1/temp",
    "{\"type\":\"matched\",\"v\":1}",
    0,
    False,
  )
  assert wait_until(fn() { event_count(store) == 1 }, 4000)
  let assert Ok([persisted]) = storage.call_list_events(store, None, None, 10)
  assert dict.get(persisted.metadata, "mqtt.topic") == Ok("sensors/room1/temp")
  assert dict.get(persisted.metadata, "mqtt.qos") == Ok("0")
  assert dict.get(persisted.metadata, "mqtt.retain") == Ok("false")

  server_publish_qos(
    port,
    "sensors/other/temp",
    "{\"type\":\"matched\"}",
    0,
    False,
  )
  assert wait_until(fn() { rejected_count(m) == 1 }, 4000)
  assert event_count(store) == 1
  source_teardown(manager, store, m, saved, port)
}

pub fn source_rejects_bad_messages_counts_and_keeps_alive_test() {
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
  let toml = base_toml(port, "sensors/#", 1, 60, 64, routes)
  let cfg = parse_config(toml, no_env)
  let assert Ok(store) = storage.start(":memory:")
  let assert Ok(m) = metrics.start()
  registry.put_store(store)
  registry.put_metrics(m)
  config_store.publish(cfg)

  let logs =
    capture_output(fn() {
      let assert Ok(started) = mqtt_manager.start_supervised(cfg)
      let manager = started.data
      assert wait_until(
        fn() {
          server_active_connections(port) == 1 && subscribed(port, "sensors/#")
        },
        5000,
      )

      // invalid JSON (400)
      server_publish_qos(port, "sensors/x", "not-json", 1, False)
      assert wait_until(fn() { rejected_count(m) >= 1 }, 3000)
      // missing type (400)
      server_publish_qos(port, "sensors/x", "{\"foo\":1}", 1, False)
      assert wait_until(fn() { rejected_count(m) >= 2 }, 3000)
      // transform failure (422)
      server_publish_qos(
        port,
        "sensors/x",
        "{\"type\":\"fail\",\"a\":1,\"b\":2}",
        1,
        False,
      )
      assert wait_until(fn() { rejected_count(m) >= 3 }, 3000)
      // no matching route (422)
      server_publish_qos(port, "sensors/x", "{\"type\":\"unrouted\"}", 1, False)
      assert wait_until(fn() { rejected_count(m) >= 4 }, 3000)
      // oversize payload (413; max_body_bytes = 64)
      let big =
        "{\"type\":\"ok\",\"pad\":\""
        <> string.join(list.repeat("x", 80), "")
        <> "\"}"
      assert string.byte_size(big) > 64
      server_publish_qos(port, "sensors/x", big, 1, False)
      assert wait_until(fn() { rejected_count(m) >= 5 }, 3000)

      assert event_count(store) == 0
      assert server_active_connections(port) == 1
      assert subscribed(port, "sensors/#")

      // 拒否された QoS1 メッセージも poison message で無限再配信しないよう ack される。
      assert wait_until(fn() { list.length(server_pubacks(port)) == 5 }, 3000)

      // 有効なメッセージは引き続き受理される。
      server_publish_qos(
        port,
        "sensors/ok",
        "{\"type\":\"ok\",\"v\":1}",
        1,
        False,
      )
      assert wait_until(
        fn() {
          event_count(store) == 1 && list.length(server_pubacks(port)) == 6
        },
        4000,
      )
      let assert Ok(snap) = metrics.snapshot(m)
      assert snap.events_received == 1
      assert snap.events_rejected == 5

      mqtt_manager.stop(manager)
      assert wait_until(fn() { server_active_connections(port) == 0 }, 2000)
      Nil
    })
  server_stop(port)
  restore_globals(saved)
  kill_subject(store.subject)
  kill_subject(m.subject)

  assert string.contains(logs, "mqtt_connected")
  assert string.contains(logs, "mqtt_message_rejected")
  assert string.contains(logs, "event_rejected")
  assert string.contains(logs, "payload size exceeded")
  assert string.contains(logs, "invalid json")
  assert string.contains(logs, "missing event type")
  assert string.contains(logs, "no matching routes")
  assert string.contains(logs, "transform failed")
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
  let toml = base_toml(port, "sensors/#", 1, 60, 1024, routes)
  let cfg = parse_config(toml, no_env)
  let assert Ok(store) = storage.start(":memory:")
  let assert Ok(m) = metrics.start()
  registry.put_store(store)
  registry.put_metrics(m)
  config_store.publish(cfg)

  let logs =
    capture_output(fn() {
      let assert Ok(started) = mqtt_manager.start_supervised(cfg)
      let manager = started.data
      assert wait_until(
        fn() {
          server_active_connections(port) == 1 && subscribed(port, "sensors/#")
        },
        5000,
      )

      server_drop_connections(port)
      assert wait_until(
        fn() {
          server_connections(port) >= 2
          && server_active_connections(port) == 1
          && list.length(server_subscribes(port)) >= 2
        },
        5000,
      )

      server_publish_qos(port, "sensors/ok", "{\"type\":\"ok\"}", 1, False)
      assert wait_until(fn() { event_count(store) == 1 }, 4000)
      mqtt_manager.stop(manager)
      assert wait_until(fn() { server_active_connections(port) == 0 }, 2000)
      Nil
    })
  server_stop(port)
  restore_globals(saved)
  kill_subject(store.subject)
  kill_subject(m.subject)

  assert string.contains(logs, "mqtt_disconnected")
  assert string.contains(logs, "mqtt_reconnecting")
  assert string.contains(logs, "\"backoff_ms\":\"500\"")
  assert list.length(string.split(logs, "\"msg\":\"mqtt_connected\"")) >= 3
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
  let toml = base_toml(port, "sensors/#", 0, 60, 1024, routes)
  let cfg = parse_config(toml, no_env)
  let assert Ok(store) = storage.start(":memory:")
  let assert Ok(m) = metrics.start()
  registry.put_store(store)
  registry.put_metrics(m)
  config_store.publish(cfg)
  let assert Ok(started) = mqtt_manager.start_supervised(cfg)
  let manager = started.data
  process.sleep(200)
  assert list.length(mqtt_manager.worker_pids(manager)) == 1

  assert server_start_on(port) == port
  assert wait_until(
    fn() {
      server_active_connections(port) == 1 && subscribed(port, "sensors/#")
    },
    5000,
  )
  server_publish_qos(port, "sensors/ok", "{\"type\":\"ok\"}", 0, False)
  assert wait_until(fn() { event_count(store) == 1 }, 4000)
  source_teardown(manager, store, m, saved, port)
}

pub fn source_hot_reload_removes_and_reconfigures_worker_test() {
  let saved = save_globals()
  let port = server_start()
  let path = "tmp/vectum-mqtt-reload-test.toml"
  let _ = simplifile.delete(path)
  let routes =
    "[[routes]]\n"
    <> "name = \"ok\"\n"
    <> "source = \"bus\"\n"
    <> "event = \"ok\"\n"
    <> "destinations = [\"http-out\"]\n"
  let initial_toml = base_toml(port, "sensors/#", 1, 60, 1024, routes)
  let assert Ok(_) = simplifile.write(path, initial_toml)
  let assert Ok(cfg) = config_store.reload_with(path, no_env)
  let assert Ok(store) = storage.start(":memory:")
  let assert Ok(m) = metrics.start()
  registry.put_store(store)
  registry.put_metrics(m)
  let assert Ok(started) = mqtt_manager.start_supervised(cfg)
  let manager = started.data
  assert wait_until(
    fn() {
      server_active_connections(port) == 1 && subscribed(port, "sensors/#")
    },
    5000,
  )

  // MQTT source を削除する reload → worker 停止。
  let no_mqtt_toml =
    "[server]\nhost = \"127.0.0.1\"\nmax_body_bytes = 1024\n\n"
    <> "[storage]\npath = \":memory:\"\n\n"
    <> "[[sources]]\nname = \"internal\"\ntype_from_json = \"type\"\n\n"
    <> "[[destinations]]\nname = \"http-out\"\ntype = \"http\"\n"
    <> "url = \"http://127.0.0.1:9/out\"\n\n"
    <> "[[routes]]\nname = \"internal\"\nsource = \"internal\"\n"
    <> "event = \"*\"\ndestinations = [\"http-out\"]\n"
  let assert Ok(_) = simplifile.write(path, no_mqtt_toml)
  let assert Ok(_) = config_store.reload_with(path, no_env)
  assert wait_until(
    fn() {
      server_active_connections(port) == 0
      && mqtt_manager.worker_pids(manager) == []
    },
    5000,
  )

  // topic を変えて再追加 → 新しい購読で再接続。
  let changed_toml = base_toml(port, "telemetry/#", 0, 60, 1024, routes)
  let assert Ok(_) = simplifile.write(path, changed_toml)
  let assert Ok(_) = config_store.reload_with(path, no_env)
  assert wait_until(
    fn() {
      server_active_connections(port) == 1 && subscribed(port, "telemetry/#")
    },
    5000,
  )
  server_publish_qos(port, "telemetry/ok", "{\"type\":\"ok\"}", 0, False)
  assert wait_until(fn() { event_count(store) == 1 }, 4000)

  mqtt_manager.stop(manager)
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
    <> "type = \"mqtt\"\n"
    <> "broker = \""
    <> broker(port)
    <> "\"\n"
    <> "topic = \"sensors/#\"\n"
    <> "qos = 1\n"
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
  let assert Ok(started) = mqtt_manager.start_supervised(cfg)
  let manager = started.data
  assert wait_until(
    fn() {
      server_active_connections(port) == 1 && subscribed(port, "sensors/#")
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

  let assert [first_worker] = mqtt_manager.worker_pids(manager)
  assert first_worker.0 == "bus"
  let first_pid = first_worker.1
  process.kill(first_pid)
  assert wait_until(
    fn() {
      server_connections(port) >= 2
      && server_active_connections(port) == 1
      && list.length(server_subscribes(port)) >= 2
      && case mqtt_manager.worker_pids(manager) {
        [entry] -> entry.1 != first_pid
        _ -> False
      }
    },
    5000,
  )

  let ready = http_send_raw(http_port, get_packet("/ready"))
  assert string.starts_with(status_line(ready), "HTTP/1.1 200")
  let post =
    http_send_raw(
      http_port,
      post_packet("/events/internal", "{\"type\":\"ping\"}"),
    )
  assert string.starts_with(status_line(post), "HTTP/1.1 202")
  assert wait_until(fn() { event_count(store) == 1 }, 2000)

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

  server_publish_qos(port, "sensors/after", "{\"type\":\"ping\"}", 1, False)
  assert wait_until(fn() { event_count(store) == 2 }, 4000)
  assert wait_until(fn() { server_pubacks(port) == [1] }, 3000)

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
  let toml = base_toml(port, "sensors/#", 1, 60, 1024, routes)
  let assert Ok(#(_cfg, store, m, manager)) =
    source_setup(port, "sensors/#", toml)
  let initial_subscribes = list.length(server_subscribes(port))

  shutdown.set_shutting_down(True)
  server_publish_qos(port, "sensors/ok", "{\"type\":\"ok\"}", 1, False)
  assert wait_until(
    fn() {
      server_active_connections(port) == 0
      && mqtt_manager.worker_pids(manager) == []
    },
    4000,
  )
  process.sleep(100)
  assert event_count(store) == 0
  assert server_pubacks(port) == []

  shutdown.set_shutting_down(False)
  assert wait_until(
    fn() {
      server_active_connections(port) == 1
      && list.length(server_subscribes(port)) > initial_subscribes
    },
    5000,
  )
  server_publish_qos(port, "sensors/ok", "{\"type\":\"ok\"}", 1, False)
  assert wait_until(
    fn() { event_count(store) == 1 && server_pubacks(port) == [1] },
    4000,
  )
  source_teardown(manager, store, m, saved, port)
}

pub fn source_auth_credentials_and_no_secret_logs_test() {
  let saved = save_globals()
  let port = server_start()
  let secret = "mqtt-source-env-secret"
  let toml =
    "[storage]\npath = \":memory:\"\n\n"
    <> "[[sources]]\nname = \"bus\"\ntype = \"mqtt\"\n"
    <> "broker = \""
    <> broker(port)
    <> "\"\n"
    <> "topic = \"sensors/#\"\n"
    <> "qos = 1\n"
    <> "client_id = \"edge-src-1\"\n"
    <> "username = \"alice\"\n"
    <> "password_env = \"MQTT_SRC_PASSWORD\"\n"
    <> "type_fixed = \"ping\"\n"
  let getenv = fn(name: String) {
    case name {
      "MQTT_SRC_PASSWORD" -> Ok(secret)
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
      let assert Ok(started) = mqtt_manager.start_supervised(cfg)
      let manager = started.data
      assert wait_until(
        fn() {
          server_active_connections(port) == 1 && subscribed(port, "sensors/#")
        },
        5000,
      )
      let assert [#(client_id, username, password, _keepalive, clean)] =
        server_connects(port)
      assert client_id == "edge-src-1"
      assert username == "alice"
      assert password == secret
      assert clean
      mqtt_manager.stop(manager)
      assert wait_until(fn() { server_active_connections(port) == 0 }, 2000)
      Nil
    })
  server_stop(port)
  restore_globals(saved)
  kill_subject(store.subject)
  kill_subject(m.subject)
  assert string.contains(logs, "mqtt_connected")
  assert !string.contains(logs, secret)
}

pub fn nats_and_mqtt_managers_coexist_test() {
  let saved = save_globals()
  let mqtt_port = server_start()
  let nats_port = nats_server_start()
  let toml =
    "[storage]\npath = \":memory:\"\n\n"
    <> "[[sources]]\nname = \"mqtt-bus\"\ntype = \"mqtt\"\n"
    <> "broker = \""
    <> broker(mqtt_port)
    <> "\"\n"
    <> "topic = \"sensors/#\"\n"
    <> "qos = 1\n"
    <> "type_from_json = \"type\"\n\n"
    <> "[[sources]]\nname = \"nats-bus\"\ntype = \"nats\"\n"
    <> "broker = \"nats://127.0.0.1:"
    <> int.to_string(nats_port)
    <> "\"\n"
    <> "subject = \"events.>\"\n"
    <> "type_from_json = \"type\"\n\n"
    <> "[[destinations]]\nname = \"http-out\"\ntype = \"http\"\n"
    <> "url = \"http://127.0.0.1:9/out\"\n\n"
    <> "[[routes]]\nname = \"mqtt\"\nsource = \"mqtt-bus\"\n"
    <> "event = \"*\"\ndestinations = [\"http-out\"]\n\n"
    <> "[[routes]]\nname = \"nats\"\nsource = \"nats-bus\"\n"
    <> "event = \"*\"\ndestinations = [\"http-out\"]\n"
  let cfg = parse_config(toml, no_env)
  let assert Ok(store) = storage.start(":memory:")
  let assert Ok(m) = metrics.start()
  registry.put_store(store)
  registry.put_metrics(m)
  config_store.publish(cfg)
  let assert Ok(mqtt_started) = mqtt_manager.start_supervised(cfg)
  let assert Ok(nats_started) = nats_manager.start_supervised(cfg)
  let mqtt_mgr = mqtt_started.data
  let nats_mgr = nats_started.data
  assert wait_until(
    fn() {
      server_active_connections(mqtt_port) == 1
      && subscribed(mqtt_port, "sensors/#")
      && nats_server_active(nats_port) == 1
      && list.any(nats_server_subscribes(nats_port), fn(line) {
        string.contains(line, "events.>")
      })
    },
    5000,
  )
  server_publish_qos(mqtt_port, "sensors/x", "{\"type\":\"ping\"}", 1, False)
  nats_server_publish(nats_port, "events.x", "{\"type\":\"ping\"}")
  assert wait_until(fn() { event_count(store) == 2 }, 4000)
  let assert Ok(snap) = metrics.snapshot(m)
  assert snap.events_received == 2

  mqtt_manager.stop(mqtt_mgr)
  nats_manager.stop(nats_mgr)
  let _ =
    wait_until(
      fn() {
        server_active_connections(mqtt_port) == 0
        && nats_server_active(nats_port) == 0
      },
      2000,
    )
  server_stop(mqtt_port)
  nats_server_stop(nats_port)
  restore_globals(saved)
  kill_subject(store.subject)
  kill_subject(m.subject)
}

pub fn source_handles_fragmented_coalesced_frames_and_keepalive_test() {
  let saved = save_globals()
  let port = server_start()
  let routes =
    "[[routes]]\n"
    <> "name = \"ok\"\n"
    <> "source = \"bus\"\n"
    <> "event = \"ok\"\n"
    <> "destinations = [\"http-out\"]\n"
  let toml = base_toml(port, "sensors/#", 1, 1, 1024, routes)
  let assert Ok(#(_cfg, store, m, manager)) =
    source_setup(port, "sensors/#", toml)

  server_publish_fragmented(
    port,
    "sensors/frag",
    "{\"type\":\"ok\"}",
    1,
    False,
    7,
  )
  assert wait_until(fn() { event_count(store) == 1 }, 4000)

  server_publish_coalesced(
    port,
    "sensors/one",
    "{\"type\":\"ok\",\"n\":1}",
    "sensors/two",
    "{\"type\":\"ok\",\"n\":2}",
    1,
    False,
  )
  assert wait_until(fn() { event_count(store) == 3 }, 4000)
  assert wait_until(fn() { list.length(server_pubacks(port)) == 3 }, 3000)

  // keepalive = 1 秒で PINGREQ が送られ、PINGRESP で接続維持される。
  assert wait_until(fn() { server_pingreqs(port) >= 1 }, 3000)
  process.sleep(150)
  assert server_active_connections(port) == 1

  source_teardown(manager, store, m, saved, port)
}

pub fn storage_failure_does_not_ack_qos1_then_recovers_test() {
  let saved = save_globals()
  let port = server_start()
  let routes =
    "[[routes]]\n"
    <> "name = \"ok\"\n"
    <> "source = \"bus\"\n"
    <> "event = \"ok\"\n"
    <> "destinations = [\"http-out\"]\n"
  let toml = base_toml(port, "sensors/#", 1, 60, 1024, routes)
  let cfg = parse_config(toml, no_env)
  let assert Ok(store) = storage.start(":memory:")
  let assert Ok(m) = metrics.start()
  registry.put_store(store)
  registry.put_metrics(m)
  config_store.publish(cfg)

  let logs =
    capture_output(fn() {
      let assert Ok(started) = mqtt_manager.start_supervised(cfg)
      let manager = started.data
      assert wait_until(
        fn() {
          server_active_connections(port) == 1 && subscribed(port, "sensors/#")
        },
        5000,
      )

      // Storage actor dies while registry still points at it: QoS1 must NOT be
      // acked because persistence failed.
      kill_subject(store.subject)
      assert wait_until(
        fn() {
          case registry.get_store_alive() {
            Error(_) -> True
            Ok(_) -> False
          }
        },
        2000,
      )
      server_publish_qos(port, "sensors/fail", "{\"type\":\"ok\"}", 1, False)
      assert await_log("storage unavailable", 3000)
      assert server_pubacks(port) == []

      // Restoring storage lets a new QoS1 message persist and be acked; the
      // failed message is still unacked and was never persisted.
      let assert Ok(new_store) = storage.start(":memory:")
      registry.put_store(new_store)
      server_publish_qos(
        port,
        "sensors/ok",
        "{\"type\":\"ok\",\"v\":2}",
        1,
        False,
      )
      assert wait_until(
        fn() { server_pubacks(port) == [2] && event_count(new_store) == 1 },
        4000,
      )
      let assert Ok([stored]) =
        storage.call_list_events(new_store, None, None, 10)
      assert event.get_path(stored.data, "v") == Ok(event.Int(2))

      let workers =
        list.map(mqtt_manager.worker_pids(manager), fn(item) { item.1 })
      mqtt_manager.stop(manager)
      assert wait_until(
        fn() {
          !process.is_alive(started.pid)
          && list.all(workers, fn(pid) { !process.is_alive(pid) })
          && server_active_connections(port) == 0
        },
        4000,
      )
      kill_subject(new_store.subject)
      Nil
    })
  server_stop(port)
  restore_globals(saved)
  kill_subject(m.subject)

  assert string.contains(logs, "storage unavailable")
  assert string.contains(logs, "mqtt_message_rejected")
}

pub fn source_rejects_invalid_utf8_acks_qos1_and_keeps_connection_test() {
  let saved = save_globals()
  let port = server_start()
  let routes =
    "[[routes]]\n"
    <> "name = \"ok\"\n"
    <> "source = \"bus\"\n"
    <> "event = \"ok\"\n"
    <> "destinations = [\"http-out\"]\n"
  let toml = base_toml(port, "sensors/#", 1, 60, 1024, routes)
  let cfg = parse_config(toml, no_env)
  let assert Ok(store) = storage.start(":memory:")
  let assert Ok(m) = metrics.start()
  registry.put_store(store)
  registry.put_metrics(m)
  config_store.publish(cfg)

  let logs =
    capture_output(fn() {
      let assert Ok(started) = mqtt_manager.start_supervised(cfg)
      let manager = started.data
      assert wait_until(
        fn() {
          server_active_connections(port) == 1 && subscribed(port, "sensors/#")
        },
        5000,
      )

      let invalid = raw_bytes([0xff, 0xfe, 0xfd, 0x80])
      let frame =
        mqtt_publish_packet("sensors/bad", invalid, 1, False, 7, False)
      let _ = server_send_raw(port, frame)
      assert wait_until(
        fn() { rejected_count(m) == 1 && server_pubacks(port) == [7] },
        3000,
      )
      assert event_count(store) == 0
      assert server_active_connections(port) == 1

      // 拒否した QoS1 を PUBACK した後も同じ接続で正常メッセージを処理する。
      server_publish_qos(port, "sensors/ok", "{\"type\":\"ok\"}", 1, False)
      assert wait_until(
        fn() {
          event_count(store) == 1 && list.length(server_pubacks(port)) == 2
        },
        4000,
      )
      assert list.any(server_pubacks(port), fn(packet_id) { packet_id == 1 })
      let assert Ok(snap) = metrics.snapshot(m)
      assert snap.events_received == 1
      assert snap.events_rejected == 1

      mqtt_manager.stop(manager)
      assert wait_until(fn() { server_active_connections(port) == 0 }, 2000)
      Nil
    })
  server_stop(port)
  restore_globals(saved)
  kill_subject(store.subject)
  kill_subject(m.subject)

  assert string.contains(logs, "mqtt_message_rejected")
  assert string.contains(logs, "invalid json")
  assert string.contains(logs, "\"size\":\"4\"")
  assert !string.contains(logs, "\"size\":\"-1\"")
}

pub fn source_burst_backpressure_persists_all_and_acks_qos1_test() {
  let saved = save_globals()
  let port = server_start()
  let routes =
    "[[routes]]\n"
    <> "name = \"ok\"\n"
    <> "source = \"bus\"\n"
    <> "event = \"ok\"\n"
    <> "destinations = [\"http-out\"]\n"
  let toml = base_toml(port, "sensors/burst", 1, 60, 1024, routes)
  let assert Ok(#(_cfg, store, m, manager)) =
    source_setup(port, "sensors/burst", toml)
  let total = 180
  list.each(int_range(1, total), fn(n) {
    server_publish_qos(
      port,
      "sensors/burst",
      "{\"type\":\"ok\",\"n\":" <> int.to_string(n) <> "}",
      1,
      False,
    )
  })
  assert wait_until(
    fn() {
      let stored = case storage.call_list_events(store, None, None, 1000) {
        Ok(events) -> list.length(events) == total
        Error(_) -> False
      }
      stored && list.length(server_pubacks(port)) == total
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
  assert list.length(server_pubacks(port)) == total
  source_teardown(manager, store, m, saved, port)
}

// ---- source batching / MQTT ACK matrix ----

fn start_fake_store(
  handler: fn(
    process.Subject(
      Result(List(Result(List(storage.Delivery), sqlight.Error)), sqlight.Error),
    ),
    List(storage.AcceptItem),
  ) -> Nil,
) -> #(storage.Store, process.Pid) {
  let ready = process.new_subject()
  let pid =
    process.spawn_unlinked(fn() {
      let subject = process.new_subject()
      process.send(ready, subject)
      fake_store_loop(subject, handler)
    })
  let assert Ok(subject) = process.receive(ready, 1000)
  #(storage.Store(subject), pid)
}

fn fake_store_loop(
  subject: process.Subject(storage.Message),
  handler: fn(
    process.Subject(
      Result(List(Result(List(storage.Delivery), sqlight.Error)), sqlight.Error),
    ),
    List(storage.AcceptItem),
  ) -> Nil,
) -> Nil {
  case process.receive(subject, 5000) {
    Ok(message) -> {
      case message {
        storage.AcceptMany(reply:, items:, ..) -> handler(reply, items)
        _ -> Nil
      }
      fake_store_loop(subject, handler)
    }
    Error(_) -> Nil
  }
}

fn source_setup_fake_store(
  port: Int,
  topic: String,
  toml: String,
  store: storage.Store,
) -> Result(#(config.Config, metrics.Metrics, mqtt_manager.Manager), Nil) {
  let cfg = parse_config(toml, no_env)
  let assert Ok(m) = metrics.start()
  registry.put_store(store)
  registry.put_metrics(m)
  config_store.publish(cfg)
  let assert Ok(started) = mqtt_manager.start_supervised(cfg)
  let manager = started.data
  let ready =
    wait_until(
      fn() { server_active_connections(port) >= 1 && subscribed(port, topic) },
      5000,
    )
  case ready {
    True -> Ok(#(cfg, m, manager))
    False -> Error(Nil)
  }
}

fn worker_pid(manager: mqtt_manager.Manager) -> process.Pid {
  let assert [entry] = mqtt_manager.worker_pids(manager)
  entry.1
}

fn publish_batch_qos(
  port: Int,
  worker: process.Pid,
  qos: Int,
  messages: List(#(String, String)),
) -> Nil {
  suspend(worker)
  let base = queue_len(worker)
  list.each(messages, fn(entry) {
    server_publish_qos(port, entry.0, entry.1, qos, False)
  })
  assert wait_until(
    fn() { queue_len(worker) >= base + list.length(messages) },
    3000,
  )
  resume(worker)
  Nil
}

fn kill_fake_store(pid: process.Pid) -> Nil {
  process.unlink(pid)
  process.kill(pid)
  Nil
}

pub fn batch_puback_waits_for_commit_and_acks_all_items_test() {
  let saved = save_globals()
  let port = server_start()
  let routes =
    "[[routes]]\n"
    <> "name = \"ok\"\n"
    <> "source = \"bus\"\n"
    <> "event = \"ok\"\n"
    <> "destinations = [\"http-out\"]\n"
  let toml = base_toml(port, "sensors/#", 1, 60, 1024, routes)
  let started_inbox = process.new_subject()
  let #(store, fake_pid) =
    start_fake_store(fn(reply, items) {
      let gate = process.new_subject()
      process.send(started_inbox, #(list.length(items), gate))
      let assert Ok(Nil) = process.receive(gate, 5000)
      process.send(reply, Ok(list.map(items, fn(_) { Ok([]) })))
      Nil
    })
  let assert Ok(#(_cfg, m, manager)) =
    source_setup_fake_store(port, "sensors/#", toml, store)
  let worker = worker_pid(manager)
  publish_batch_qos(port, worker, 1, [
    #("sensors/ok", "{\"type\":\"ok\",\"n\":1}"),
    #("sensors/ok", "{\"type\":\"ok\",\"n\":2}"),
  ])
  let assert Ok(#(batch_size, gate)) = process.receive(started_inbox, 2000)
  assert batch_size == 2
  process.sleep(50)
  assert server_pubacks(port) == []
  process.send(gate, Nil)
  assert wait_until(fn() { list.length(server_pubacks(port)) == 2 }, 3000)
  assert list.sort(server_pubacks(port), int.compare) == [1, 2]
  assert wait_until(
    fn() {
      case metrics.snapshot(m) {
        Ok(snap) -> snap.events_received == 2 && snap.events_rejected == 0
        Error(_) -> False
      }
    },
    2000,
  )
  mqtt_manager.stop(manager)
  let _ = wait_until(fn() { server_active_connections(port) == 0 }, 2000)
  kill_fake_store(fake_pid)
  restore_globals(saved)
  kill_subject(m.subject)
  server_stop(port)
  Nil
}

pub fn batch_constraint_isolated_failure_acks_only_success_test() {
  let saved = save_globals()
  let port = server_start()
  let routes =
    "[[routes]]\n"
    <> "name = \"ok\"\n"
    <> "source = \"bus\"\n"
    <> "event = \"ok\"\n"
    <> "destinations = [\"http-out\"]\n"
  let toml = base_toml(port, "sensors/#", 1, 60, 1024, routes)
  let #(store, fake_pid) =
    start_fake_store(fn(reply, items) {
      let results =
        list.index_map(items, fn(_item, index) {
          case index {
            0 -> Ok([])
            _ ->
              Error(sqlight.SqlightError(
                sqlight.ConstraintUnique,
                "UNIQUE constraint failed: events.id",
                -1,
              ))
          }
        })
      process.send(reply, Ok(results))
      Nil
    })
  let logs =
    capture_output(fn() {
      let assert Ok(#(_cfg, m, manager)) =
        source_setup_fake_store(port, "sensors/#", toml, store)
      let worker = worker_pid(manager)
      publish_batch_qos(port, worker, 1, [
        #("sensors/ok", "{\"type\":\"ok\",\"n\":1}"),
        #("sensors/ok", "{\"type\":\"ok\",\"n\":2}"),
      ])
      assert wait_until(
        fn() {
          list.length(server_pubacks(port)) == 1 && rejected_count(m) == 1
        },
        3000,
      )
      process.sleep(100)
      assert server_pubacks(port) == [1]
      assert wait_until(
        fn() {
          case metrics.snapshot(m) {
            Ok(snap) -> snap.events_received == 1 && snap.events_rejected == 1
            Error(_) -> False
          }
        },
        2000,
      )
      mqtt_manager.stop(manager)
      let _ = wait_until(fn() { server_active_connections(port) == 0 }, 2000)
      kill_fake_store(fake_pid)
      restore_globals(saved)
      kill_subject(m.subject)
      server_stop(port)
      Nil
    })
  assert string.contains(logs, "persist_failed")
  assert string.contains(logs, "mqtt_message_rejected")
  Nil
}

pub fn batch_outer_storage_failure_never_acks_and_rejects_each_test() {
  let saved = save_globals()
  let port = server_start()
  let routes =
    "[[routes]]\n"
    <> "name = \"ok\"\n"
    <> "source = \"bus\"\n"
    <> "event = \"ok\"\n"
    <> "destinations = [\"http-out\"]\n"
  let toml = base_toml(port, "sensors/#", 1, 60, 1024, routes)
  let #(store, fake_pid) =
    start_fake_store(fn(reply, _items) {
      process.send(
        reply,
        Error(sqlight.SqlightError(
          sqlight.BusyTimeout,
          "storage call timeout",
          -1,
        )),
      )
      Nil
    })
  let logs =
    capture_output(fn() {
      let assert Ok(#(_cfg, m, manager)) =
        source_setup_fake_store(port, "sensors/#", toml, store)
      let worker = worker_pid(manager)
      publish_batch_qos(port, worker, 1, [
        #("sensors/ok", "{\"type\":\"ok\",\"n\":1}"),
        #("sensors/ok", "{\"type\":\"ok\",\"n\":2}"),
      ])
      assert wait_until(
        fn() {
          case metrics.snapshot(m) {
            Ok(snap) -> snap.events_received == 0 && snap.events_rejected == 2
            Error(_) -> False
          }
        },
        3000,
      )
      process.sleep(100)
      assert server_pubacks(port) == []
      mqtt_manager.stop(manager)
      let _ = wait_until(fn() { server_active_connections(port) == 0 }, 2000)
      kill_fake_store(fake_pid)
      restore_globals(saved)
      kill_subject(m.subject)
      server_stop(port)
      Nil
    })
  assert string.contains(logs, "persist_failed")
  assert string.contains(logs, "mqtt_message_rejected")
  Nil
}

pub fn batch_rejection_acks_immediately_while_commit_is_pending_test() {
  let saved = save_globals()
  let port = server_start()
  let routes =
    "[[routes]]\n"
    <> "name = \"ok\"\n"
    <> "source = \"bus\"\n"
    <> "event = \"ok\"\n"
    <> "destinations = [\"http-out\"]\n"
  let toml = base_toml(port, "sensors/#", 1, 60, 1024, routes)
  let started_inbox = process.new_subject()
  let #(store, fake_pid) =
    start_fake_store(fn(reply, items) {
      let gate = process.new_subject()
      process.send(started_inbox, #(list.length(items), gate))
      let assert Ok(Nil) = process.receive(gate, 5000)
      process.send(reply, Ok(list.map(items, fn(_) { Ok([]) })))
      Nil
    })
  let logs =
    capture_output(fn() {
      let assert Ok(#(_cfg, m, manager)) =
        source_setup_fake_store(port, "sensors/#", toml, store)
      let worker = worker_pid(manager)
      publish_batch_qos(port, worker, 1, [
        #("sensors/ok", "{\"type\":"),
        #("sensors/ok", "{\"type\":\"ok\"}"),
      ])
      let assert Ok(#(batch_size, gate)) = process.receive(started_inbox, 2000)
      assert batch_size == 1
      assert wait_until(fn() { server_pubacks(port) == [1] }, 2000)
      process.sleep(50)
      assert server_pubacks(port) == [1]
      process.send(gate, Nil)
      assert wait_until(fn() { list.length(server_pubacks(port)) == 2 }, 3000)
      assert list.sort(server_pubacks(port), int.compare) == [1, 2]
      assert wait_until(
        fn() {
          case metrics.snapshot(m) {
            Ok(snap) -> snap.events_received == 1 && snap.events_rejected == 1
            Error(_) -> False
          }
        },
        2000,
      )
      mqtt_manager.stop(manager)
      let _ = wait_until(fn() { server_active_connections(port) == 0 }, 2000)
      kill_fake_store(fake_pid)
      restore_globals(saved)
      kill_subject(m.subject)
      server_stop(port)
      Nil
    })
  assert string.contains(logs, "invalid json")
  assert string.contains(logs, "mqtt_message_rejected")
  assert string.contains(logs, "event_accepted")
  Nil
}

pub fn batch_shutdown_during_commit_commits_without_ack_test() {
  let saved = save_globals()
  let port = server_start()
  let routes =
    "[[routes]]\n"
    <> "name = \"ok\"\n"
    <> "source = \"bus\"\n"
    <> "event = \"ok\"\n"
    <> "destinations = [\"http-out\"]\n"
  let toml = base_toml(port, "sensors/#", 1, 60, 1024, routes)
  let started_inbox = process.new_subject()
  let #(store, fake_pid) =
    start_fake_store(fn(reply, items) {
      let gate = process.new_subject()
      process.send(started_inbox, #(list.length(items), gate))
      let assert Ok(Nil) = process.receive(gate, 5000)
      process.send(reply, Ok(list.map(items, fn(_) { Ok([]) })))
      Nil
    })
  let base_accepts = shutdown.active_accepts()
  let assert Ok(#(_cfg, m, manager)) =
    source_setup_fake_store(port, "sensors/#", toml, store)
  let worker = worker_pid(manager)
  publish_batch_qos(port, worker, 1, [
    #("sensors/ok", "{\"type\":\"ok\",\"n\":1}"),
    #("sensors/ok", "{\"type\":\"ok\",\"n\":2}"),
  ])
  let assert Ok(#(batch_size, gate)) = process.receive(started_inbox, 2000)
  assert batch_size == 2
  assert shutdown.active_accepts() == base_accepts + 1
  shutdown.set_shutting_down(True)
  process.send(gate, Nil)
  assert wait_until(
    fn() {
      case metrics.snapshot(m) {
        Ok(snap) -> snap.events_received == 2
        Error(_) -> False
      }
    },
    3000,
  )
  assert wait_until(fn() { shutdown.active_accepts() == base_accepts }, 2000)
  process.sleep(100)
  assert server_pubacks(port) == []
  mqtt_manager.stop(manager)
  let _ = wait_until(fn() { server_active_connections(port) == 0 }, 2000)
  kill_fake_store(fake_pid)
  restore_globals(saved)
  kill_subject(m.subject)
  server_stop(port)
  Nil
}

pub fn batch_shutdown_before_flush_drops_pending_without_persist_or_ack_test() {
  let saved = save_globals()
  let port = server_start()
  let routes =
    "[[routes]]\n"
    <> "name = \"ok\"\n"
    <> "source = \"bus\"\n"
    <> "event = \"ok\"\n"
    <> "destinations = [\"http-out\"]\n"
  let toml = base_toml(port, "sensors/#", 1, 60, 1024, routes)
  let called = process.new_subject()
  let #(store, fake_pid) =
    start_fake_store(fn(reply, items) {
      process.send(called, list.length(items))
      process.send(reply, Ok(list.map(items, fn(_) { Ok([]) })))
      Nil
    })
  let assert Ok(#(_cfg, m, manager)) =
    source_setup_fake_store(port, "sensors/#", toml, store)
  let worker = worker_pid(manager)
  suspend(worker)
  let base = queue_len(worker)
  shutdown.set_shutting_down(True)
  server_publish_qos(port, "sensors/ok", "{\"type\":\"ok\",\"n\":1}", 1, False)
  server_publish_qos(port, "sensors/ok", "{\"type\":\"ok\",\"n\":2}", 1, False)
  assert wait_until(fn() { queue_len(worker) >= base + 2 }, 3000)
  resume(worker)
  assert wait_until(
    fn() { !process.is_alive(worker) || server_active_connections(port) == 0 },
    3000,
  )
  process.sleep(100)
  assert process.receive(called, 100) == Error(Nil)
  assert server_pubacks(port) == []
  assert wait_until(
    fn() {
      case metrics.snapshot(m) {
        Ok(snap) -> snap.events_received == 0 && snap.events_rejected == 0
        Error(_) -> False
      }
    },
    2000,
  )
  mqtt_manager.stop(manager)
  let _ = wait_until(fn() { server_active_connections(port) == 0 }, 2000)
  kill_fake_store(fake_pid)
  restore_globals(saved)
  kill_subject(m.subject)
  server_stop(port)
  Nil
}

pub fn batch_qos0_success_does_not_puback_test() {
  let saved = save_globals()
  let port = server_start()
  let routes =
    "[[routes]]\n"
    <> "name = \"ok\"\n"
    <> "source = \"bus\"\n"
    <> "event = \"ok\"\n"
    <> "destinations = [\"http-out\"]\n"
  let toml = base_toml(port, "sensors/#", 1, 60, 1024, routes)
  let called = process.new_subject()
  let #(store, fake_pid) =
    start_fake_store(fn(reply, items) {
      process.send(called, list.length(items))
      process.send(reply, Ok(list.map(items, fn(_) { Ok([]) })))
      Nil
    })
  let assert Ok(#(_cfg, m, manager)) =
    source_setup_fake_store(port, "sensors/#", toml, store)
  let worker = worker_pid(manager)
  publish_batch_qos(port, worker, 0, [
    #("sensors/ok", "{\"type\":\"ok\",\"n\":1}"),
  ])
  let assert Ok(1) = process.receive(called, 2000)
  assert wait_until(
    fn() {
      case metrics.snapshot(m) {
        Ok(snap) -> snap.events_received == 1
        Error(_) -> False
      }
    },
    2000,
  )
  process.sleep(50)
  assert server_pubacks(port) == []
  mqtt_manager.stop(manager)
  let _ = wait_until(fn() { server_active_connections(port) == 0 }, 2000)
  kill_fake_store(fake_pid)
  restore_globals(saved)
  kill_subject(m.subject)
  server_stop(port)
  Nil
}

pub fn batch_worker_panic_releases_guard_and_never_acks_test() {
  let saved = save_globals()
  let port = server_start()
  let routes =
    "[[routes]]\n"
    <> "name = \"ok\"\n"
    <> "source = \"bus\"\n"
    <> "event = \"ok\"\n"
    <> "destinations = [\"http-out\"]\n"
  let toml = base_toml(port, "sensors/#", 1, 60, 1024, routes)
  let started_inbox = process.new_subject()
  let #(store, fake_pid) =
    start_fake_store(fn(reply, items) {
      process.send(started_inbox, list.length(items))
      send_invalid_reply(reply)
      Nil
    })
  let base_accepts = shutdown.active_accepts()
  let logs =
    capture_output(fn() {
      let assert Ok(#(_cfg, m, manager)) =
        source_setup_fake_store(port, "sensors/#", toml, store)
      let worker = worker_pid(manager)
      publish_batch_qos(port, worker, 1, [
        #("sensors/ok", "{\"type\":\"ok\",\"n\":1}"),
        #("sensors/ok", "{\"type\":\"ok\",\"n\":2}"),
      ])
      let assert Ok(2) = process.receive(started_inbox, 2000)
      assert await_log("message processing panicked", 2000)
      assert wait_until(
        fn() { shutdown.active_accepts() == base_accepts },
        2000,
      )
      process.sleep(100)
      assert server_pubacks(port) == []
      assert process.is_alive(worker)
      mqtt_manager.stop(manager)
      let _ = wait_until(fn() { server_active_connections(port) == 0 }, 2000)
      kill_fake_store(fake_pid)
      restore_globals(saved)
      kill_subject(m.subject)
      server_stop(port)
      Nil
    })
  assert string.contains(logs, "message processing panicked")
  Nil
}

/// Metrics actor の再起動中でも Store が生存していれば MQTT source は
/// QoS1 メッセージを永続化して PUBACK を返し、拒否もログのみで継続する。
pub fn source_persists_and_pubacks_when_metrics_actor_is_unavailable_test() {
  let saved = save_globals()
  let port = server_start()
  let routes =
    "[[routes]]\n"
    <> "name = \"ok\"\n"
    <> "source = \"bus\"\n"
    <> "event = \"ok\"\n"
    <> "destinations = [\"http-out\"]\n"
  let toml = base_toml(port, "sensors/#", 1, 60, 1024, routes)
  let logs =
    capture_output(fn() {
      let assert Ok(#(_cfg, store, m, manager)) =
        source_setup(port, "sensors/#", toml)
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

      server_publish_qos(
        port,
        "sensors/ok",
        "{\"type\":\"ok\",\"n\":1}",
        1,
        False,
      )
      assert wait_until(
        fn() {
          event_count(store) == 1 && list.length(server_pubacks(port)) == 1
        },
        4000,
      )
      let assert Ok([stored]) = storage.call_list_events(store, None, None, 10)
      assert event.get_path(stored.data, "n") == Ok(event.Int(1))

      // 恒久的な拒否も Metrics 不在で拒否ログを出し PUBACK して継続する。
      server_publish_qos(port, "sensors/bad", "{\"type\":\"other\"}", 1, False)
      assert await_log("mqtt_message_rejected", 3000)
      assert wait_until(fn() { list.length(server_pubacks(port)) == 2 }, 3000)
      assert event_count(store) == 1

      source_teardown(manager, store, m, saved, port)
      Nil
    })
  assert string.contains(logs, "event_accepted")
  assert string.contains(logs, "event_rejected")
  assert string.contains(logs, "mqtt_message_rejected")
  assert !string.contains(logs, "storage unavailable")
  Nil
}
