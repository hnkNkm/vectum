//// Persistent destination manager, hot-reload, shutdown, and production
//// wrapper contract tests.

import gleam/dict
import gleam/erlang/process
import gleam/int
import gleam/list
import gleam/option.{type Option, None, Some}
import gleam/string
import vectum/config
import vectum/config_store
import vectum/delivery
import vectum/destination_connections
import vectum/destination_manager
import vectum/log
import vectum/metrics
import vectum/nats_ffi
import vectum/publish_error
import vectum/registry
import vectum/retry.{Policy}
import vectum/shutdown
import vectum/storage
import vectum/supervisor

@external(erlang, "log_capture_ffi", "capture")
fn capture_output(body: fn() -> Nil) -> String

@external(erlang, "process_ffi", "links")
fn process_links(pid: process.Pid) -> List(process.Pid)

@external(erlang, "vectum_ffi", "monotonic_ms")
fn monotonic_ms() -> Int

@external(erlang, "nats_ffi", "start")
fn nats_start() -> Int

@external(erlang, "nats_ffi", "start_auth_error")
fn nats_start_auth_error() -> Int

@external(erlang, "nats_ffi", "start_no_pong")
fn nats_start_no_pong() -> Int

@external(erlang, "nats_ffi", "stop")
fn nats_stop(port: Int) -> Nil

@external(erlang, "nats_ffi", "published")
fn nats_published(port: Int) -> List(#(String, String))

@external(erlang, "nats_ffi", "connections")
fn nats_connections(port: Int) -> Int

@external(erlang, "nats_ffi", "active_connections")
fn nats_active_connections(port: Int) -> Int

@external(erlang, "nats_ffi", "connects")
fn nats_connects(port: Int) -> List(String)

@external(erlang, "nats_ffi", "set_mode")
fn nats_set_mode(port: Int, mode: String) -> Nil

@external(erlang, "nats_ffi", "send_raw")
fn nats_send_raw(port: Int, bin: String) -> Nil

@external(erlang, "mqtt_ffi", "start")
fn mqtt_start() -> Int

@external(erlang, "mqtt_ffi", "start_auth_error")
fn mqtt_start_auth_error() -> Int

@external(erlang, "mqtt_ffi", "start_no_puback")
fn mqtt_start_no_puback() -> Int

@external(erlang, "mqtt_ffi", "stop")
fn mqtt_stop(port: Int) -> Nil

@external(erlang, "mqtt_ffi", "published")
fn mqtt_published(port: Int) -> List(#(String, String, Int, Bool, Int))

@external(erlang, "mqtt_ffi", "connections")
fn mqtt_connections(port: Int) -> Int

@external(erlang, "mqtt_ffi", "connects")
fn mqtt_connects(port: Int) -> List(#(String, String, String, Int, Bool))

type Saved {
  Saved(
    live: Result(config.Config, Nil),
    store: Result(storage.Store, Nil),
    metrics: Result(metrics.Metrics, Nil),
    shutdown: Bool,
  )
}

fn save_globals() -> Saved {
  Saved(
    live: config_store.current(),
    store: registry.get_store(),
    metrics: registry.get_metrics(),
    shutdown: shutdown.is_shutting_down(),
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

fn nats_broker(port: Int) -> String {
  "nats://127.0.0.1:" <> int.to_string(port)
}

fn mqtt_broker(port: Int) -> String {
  "mqtt://127.0.0.1:" <> int.to_string(port)
}

fn wait_until(cond: fn() -> Bool, timeout_ms: Int) -> Bool {
  case cond() {
    True -> True
    False ->
      case timeout_ms <= 0 {
        True -> False
        False -> {
          process.sleep(20)
          wait_until(cond, timeout_ms - 20)
        }
      }
  }
}

fn nats_dest(
  name: String,
  broker: String,
  subject: String,
  extra: String,
  timeout_ms: Int,
) -> String {
  "[[destinations]]\n"
  <> "name = \""
  <> name
  <> "\"\n"
  <> "type = \"nats\"\n"
  <> "broker = \""
  <> broker
  <> "\"\n"
  <> "subject = \""
  <> subject
  <> "\"\n"
  <> "timeout_ms = "
  <> int.to_string(timeout_ms)
  <> "\n"
  <> extra
  <> "\n"
}

fn mqtt_dest(
  name: String,
  broker: String,
  topic: String,
  extra: String,
  timeout_ms: Int,
) -> String {
  "[[destinations]]\n"
  <> "name = \""
  <> name
  <> "\"\n"
  <> "type = \"mqtt\"\n"
  <> "broker = \""
  <> broker
  <> "\"\n"
  <> "topic = \""
  <> topic
  <> "\"\n"
  <> "timeout_ms = "
  <> int.to_string(timeout_ms)
  <> "\n"
  <> extra
  <> "\n"
}

fn parse_config(dest_toml: String) -> config.Config {
  let toml =
    "[storage]\npath = \":memory:\"\n\n"
    <> dest_toml
    <> "\n[delivery]\n"
    <> "max_attempts = 1\n"
    <> "timeout_ms = 1000\n"
  let assert Ok(parsed) = config.parse_with(toml, fn(_) { Error(Nil) })
  parsed
}

fn start_manager(cfg: config.Config) -> destination_manager.Manager {
  config_store.publish(cfg)
  let assert Ok(started) = destination_manager.start_supervised(cfg)
  started.data
}

fn stop_manager(manager: destination_manager.Manager) -> Nil {
  let pids =
    list.map(destination_manager.session_pids(manager), fn(entry) { entry.1 })
  destination_manager.stop(manager)
  let _ =
    wait_until(
      fn() {
        list.all(pids, fn(pid) { !process.is_alive(pid) })
        && dict.size(destination_connections.current_session_map()) == 0
      },
      3000,
    )
  destination_connections.clear_session_map()
  destination_connections.clear_manager_pid()
  Nil
}

fn map_pid(key: String) -> Result(process.Pid, Nil) {
  case dict.get(destination_connections.current_session_map(), key) {
    Ok(pid) -> Ok(pid)
    Error(_) -> Error(Nil)
  }
}

fn map_has_key_alive(key: String) -> Bool {
  case map_pid(key) {
    Ok(pid) -> process.is_alive(pid)
    Error(_) -> False
  }
}

fn map_size() -> Int {
  dict.size(destination_connections.current_session_map())
}

fn nats_key_for(broker: String, auth: config.NatsAuth) -> String {
  destination_connections.nats_connection_key(broker, auth)
}

fn mqtt_key_for(
  broker: String,
  auth: config.MqttAuth,
  client_id: Option(String),
  keepalive: Int,
) -> String {
  destination_connections.mqtt_connection_key(
    broker,
    auth,
    client_id,
    keepalive,
  )
}

fn nats_outgoing(
  broker: String,
  subject: String,
  body: String,
  auth: config.NatsAuth,
  timeout_ms: Int,
) -> delivery.Outgoing {
  delivery.NatsOutgoing(broker:, subject:, auth:, body:, timeout_ms:)
}

fn mqtt_outgoing(
  broker: String,
  topic: String,
  body: String,
  qos: Int,
  retain: Bool,
  client_id: Option(String),
  keepalive: Int,
  auth: config.MqttAuth,
  timeout_ms: Int,
) -> delivery.Outgoing {
  delivery.MqttOutgoing(
    broker:,
    topic:,
    qos:,
    retain:,
    client_id:,
    keepalive:,
    auth:,
    body:,
    timeout_ms:,
  )
}

fn is_lower_hex(key: String) -> Bool {
  string.length(key) == 64
  && list.all(string.to_graphemes(key), fn(ch) {
    case ch {
      "0"
      | "1"
      | "2"
      | "3"
      | "4"
      | "5"
      | "6"
      | "7"
      | "8"
      | "9"
      | "a"
      | "b"
      | "c"
      | "d"
      | "e"
      | "f" -> True
      _ -> False
    }
  })
}

// ---------------------------------------------------------------------------
// Identity keys
// ---------------------------------------------------------------------------

pub fn connection_keys_are_opaque_and_identity_sensitive_test() {
  let broker = "nats://127.0.0.1:4222"
  let secret_a = "nats-secret-a"
  let secret_b = "nats-secret-b"
  let nats_a = nats_key_for(broker, config.NatsTokenAuth(secret_a))
  let nats_a_again = nats_key_for(broker, config.NatsTokenAuth(secret_a))
  let nats_b = nats_key_for(broker, config.NatsTokenAuth(secret_b))
  let nats_broker2 =
    nats_key_for("nats://127.0.0.1:4223", config.NatsTokenAuth(secret_a))
  assert nats_a == nats_a_again
  assert nats_a != nats_b
  assert nats_a != nats_broker2
  assert is_lower_hex(nats_a)
  assert !string.contains(nats_a, secret_a)
  assert !string.contains(nats_b, secret_b)

  let mqtt_auth_a = config.MqttUserPassAuth("alice", "mqtt-pass-a")
  let mqtt_auth_b = config.MqttUserPassAuth("alice", "mqtt-pass-b")
  let mqtt_none = mqtt_key_for("mqtt://127.0.0.1:1883", mqtt_auth_a, None, 30)
  let mqtt_none_again =
    mqtt_key_for("mqtt://127.0.0.1:1883", mqtt_auth_a, None, 30)
  let mqtt_client =
    mqtt_key_for("mqtt://127.0.0.1:1883", mqtt_auth_a, Some("cid"), 30)
  let mqtt_keepalive =
    mqtt_key_for("mqtt://127.0.0.1:1883", mqtt_auth_a, None, 60)
  let mqtt_password =
    mqtt_key_for("mqtt://127.0.0.1:1883", mqtt_auth_b, None, 30)
  assert mqtt_none == mqtt_none_again
  assert mqtt_none != mqtt_client
  assert mqtt_none != mqtt_keepalive
  assert mqtt_none != mqtt_password
  assert is_lower_hex(mqtt_none)
  assert !string.contains(mqtt_none, "mqtt-pass-a")
}

// ---------------------------------------------------------------------------
// Manager lifecycle and hot reload
// ---------------------------------------------------------------------------

pub fn manager_initializes_sessions_before_returning_and_subject_change_keeps_key_test() {
  let saved = save_globals()
  let port = nats_start()
  let broker = nats_broker(port)
  let cfg = parse_config(nats_dest("out", broker, "out.one", "", 1000))
  let manager = start_manager(cfg)
  let key = nats_key_for(broker, config.NatsNoAuth)
  let pid_before = map_pid(key)
  // Initial reconcile runs in the initialiser before start_supervised returns.
  assert map_has_key_alive(key)
  let outgoing_one =
    nats_outgoing(broker, "out.one", "one", config.NatsNoAuth, 1000)
  let first = destination_connections.send(outgoing_one)
  assert first == delivery.Published

  // Subject-only change: same connection identity key, no reconnect/retire.
  let next_cfg = parse_config(nats_dest("out", broker, "out.two", "", 500))
  config_store.publish(next_cfg)
  process.sleep(350)
  assert map_pid(key) == pid_before
  let outgoing_two =
    nats_outgoing(broker, "out.two", "two", config.NatsNoAuth, 1000)
  let second = destination_connections.send(outgoing_two)
  let conns = nats_connections(port)
  let published = nats_published(port)
  stop_manager(manager)
  nats_stop(port)
  restore_globals(saved)
  assert second == delivery.Published
  assert conns == 1
  assert published == [#("out.one", "one"), #("out.two", "two")]
  Nil
}

pub fn manager_add_and_remove_destinations_test() {
  let saved = save_globals()
  let port = nats_start()
  let broker = nats_broker(port)
  let empty = parse_config("")
  let manager = start_manager(empty)
  assert map_size() == 0
  let outgoing =
    nats_outgoing(broker, "out.events", "body", config.NatsNoAuth, 500)
  let unavailable = destination_connections.send(outgoing)
  assert unavailable
    == delivery.ConnectFailed(
      "nats publish failed: connect: connection unavailable",
    )

  let cfg = parse_config(nats_dest("out", broker, "out.events", "", 500))
  let key = nats_key_for(broker, config.NatsNoAuth)
  config_store.publish(cfg)
  assert wait_until(fn() { map_has_key_alive(key) }, 2000)
  let assert Ok(pid) = map_pid(key)
  assert destination_connections.send(outgoing) == delivery.Published
  assert nats_connections(port) == 1

  config_store.publish(empty)
  assert wait_until(fn() { map_size() == 0 && !process.is_alive(pid) }, 2000)
  let after_remove = destination_connections.send(outgoing)
  let conns = nats_connections(port)
  let published = nats_published(port)
  stop_manager(manager)
  nats_stop(port)
  restore_globals(saved)
  assert after_remove
    == delivery.ConnectFailed(
      "nats publish failed: connect: connection unavailable",
    )
  assert conns == 1
  assert published == [#("out.events", "body")]
}

pub fn manager_retire_allows_inflight_completion_and_rejects_new_test() {
  let saved = save_globals()
  let port = nats_start()
  let broker = nats_broker(port)
  let cfg = parse_config(nats_dest("out", broker, "out.events", "", 1500))
  let manager = start_manager(cfg)
  let key = nats_key_for(broker, config.NatsNoAuth)
  assert wait_until(fn() { map_has_key_alive(key) }, 2000)
  let assert Ok(pid) = map_pid(key)
  let pre = nats_outgoing(broker, "out.pre", "pre", config.NatsNoAuth, 1500)
  assert destination_connections.send(pre) == delivery.Published
  nats_set_mode(port, "no_pong")

  let result_subject = process.new_subject()
  let inflight =
    nats_outgoing(broker, "out.inflight", "x", config.NatsNoAuth, 1500)
  let _ =
    process.spawn_unlinked(fn() {
      process.send(result_subject, destination_connections.send(inflight))
      Nil
    })
  assert wait_until(
    fn() { list.contains(nats_published(port), #("out.inflight", "x")) },
    2000,
  )
  config_store.publish(parse_config(""))
  assert wait_until(fn() { map_size() == 0 }, 2000)
  // Accepted in-flight request stays alive on the retiring session, but new
  // requests on the old session / wrapper are rejected immediately.
  let direct = nats_ffi.session_publish(pid, "out.new", "y", 300)
  assert direct == Error(publish_error.Retryable("connect: connection retired"))
  let after_remove =
    destination_connections.send(nats_outgoing(
      broker,
      "out.new",
      "y",
      config.NatsNoAuth,
      300,
    ))
  assert after_remove
    == delivery.ConnectFailed(
      "nats publish failed: connect: connection unavailable",
    )
  nats_send_raw(port, "PONG\r\n")
  let assert Ok(inflight_result) = process.receive(result_subject, 2000)
  assert inflight_result == delivery.Published
  assert wait_until(fn() { !process.is_alive(pid) }, 2000)
  let published = nats_published(port)
  stop_manager(manager)
  nats_stop(port)
  restore_globals(saved)
  assert list.contains(published, #("out.inflight", "x"))
}

pub fn manager_expired_retire_grace_kills_old_session_test() {
  let saved = save_globals()
  let port = nats_start()
  let broker = nats_broker(port)
  let cfg = parse_config(nats_dest("out", broker, "out.events", "", 250))
  let manager = start_manager(cfg)
  let key = nats_key_for(broker, config.NatsNoAuth)
  assert wait_until(fn() { map_has_key_alive(key) }, 2000)
  let assert Ok(pid) = map_pid(key)
  let pre = nats_outgoing(broker, "out.pre", "pre", config.NatsNoAuth, 1000)
  assert destination_connections.send(pre) == delivery.Published
  nats_set_mode(port, "no_pong")

  let result_subject = process.new_subject()
  let stuck = nats_outgoing(broker, "out.stuck", "x", config.NatsNoAuth, 2000)
  let _ =
    process.spawn_unlinked(fn() {
      process.send(result_subject, destination_connections.send(stuck))
      Nil
    })
  assert wait_until(
    fn() { list.contains(nats_published(port), #("out.stuck", "x")) },
    2000,
  )
  config_store.publish(parse_config(""))
  assert wait_until(fn() { map_size() == 0 }, 2000)
  let assert Ok(result) = process.receive(result_subject, 1500)
  assert wait_until(fn() { !process.is_alive(pid) }, 1500)
  stop_manager(manager)
  nats_stop(port)
  restore_globals(saved)
  assert result
    == delivery.ConnectFailed(
      "nats publish failed: connect: connection unavailable",
    )
}

pub fn manager_shared_identity_keeps_session_until_last_destination_removed_test() {
  let saved = save_globals()
  let port = nats_start()
  let broker = nats_broker(port)
  let both =
    parse_config(
      nats_dest("first", broker, "shared.one", "", 1000)
      <> nats_dest("second", broker, "shared.two", "", 1000),
    )
  let manager = start_manager(both)
  let key = nats_key_for(broker, config.NatsNoAuth)
  assert wait_until(fn() { map_has_key_alive(key) && map_size() == 1 }, 2000)
  let assert Ok(pid) = map_pid(key)
  let one = nats_outgoing(broker, "shared.one", "one", config.NatsNoAuth, 1000)
  let two = nats_outgoing(broker, "shared.two", "two", config.NatsNoAuth, 1000)
  assert destination_connections.send(one) == delivery.Published
  assert destination_connections.send(two) == delivery.Published
  assert nats_connections(port) == 1

  let only_first =
    parse_config(nats_dest("first", broker, "shared.one", "", 1000))
  config_store.publish(only_first)
  process.sleep(350)
  assert map_size() == 1
  assert map_pid(key) == Ok(pid)
  assert process.is_alive(pid)
  assert destination_connections.send(one) == delivery.Published
  assert nats_connections(port) == 1

  config_store.publish(parse_config(""))
  assert wait_until(fn() { map_size() == 0 && !process.is_alive(pid) }, 2000)
  let published = nats_published(port)
  stop_manager(manager)
  nats_stop(port)
  restore_globals(saved)
  assert published
    == [
      #("shared.one", "one"),
      #("shared.two", "two"),
      #("shared.one", "one"),
    ]
}

pub fn manager_mqtt_shared_identity_applies_per_request_qos_and_retain_test() {
  let saved = save_globals()
  let port = mqtt_start()
  let broker = mqtt_broker(port)
  let extra = "qos = 1\nretain = true\nclient_id = \"shared\"\nkeepalive = 30\n"
  let extra0 =
    "qos = 0\nretain = false\nclient_id = \"shared\"\nkeepalive = 30\n"
  let cfg =
    parse_config(
      mqtt_dest("a", broker, "shared/a", extra, 1000)
      <> mqtt_dest("b", broker, "shared/b", extra0, 1000),
    )
  let manager = start_manager(cfg)
  let auth = config.MqttNoAuth
  let key = mqtt_key_for(broker, auth, Some("shared"), 30)
  assert wait_until(fn() { map_has_key_alive(key) && map_size() == 1 }, 2000)
  let out_a =
    mqtt_outgoing(
      broker,
      "shared/a",
      "one",
      1,
      True,
      Some("shared"),
      30,
      auth,
      1000,
    )
  let out_b =
    mqtt_outgoing(
      broker,
      "shared/b",
      "two",
      0,
      False,
      Some("shared"),
      30,
      auth,
      1000,
    )
  assert destination_connections.send(out_a) == delivery.Published
  assert destination_connections.send(out_b) == delivery.Published
  let conns = mqtt_connections(port)
  let connects = mqtt_connects(port)
  let published = mqtt_published(port)
  stop_manager(manager)
  mqtt_stop(port)
  restore_globals(saved)
  assert conns == 1
  assert connects == [#("shared", "", "", 30, True)]
  assert published
    == [
      #("shared/a", "one", 1, True, 1),
      #("shared/b", "two", 0, False, 0),
    ]
}

pub fn manager_distinct_nats_credentials_get_separate_sessions_test() {
  let saved = save_globals()
  let port = nats_start()
  let broker = nats_broker(port)
  let cfg =
    parse_config(
      nats_dest("a", broker, "cred.a", "token = \"token-a\"\n", 1000)
      <> nats_dest("b", broker, "cred.b", "token = \"token-b\"\n", 1000),
    )
  let manager = start_manager(cfg)
  let key_a = nats_key_for(broker, config.NatsTokenAuth("token-a"))
  let key_b = nats_key_for(broker, config.NatsTokenAuth("token-b"))
  assert key_a != key_b
  assert wait_until(
    fn() {
      map_has_key_alive(key_a) && map_has_key_alive(key_b) && map_size() == 2
    },
    2000,
  )
  let out_a =
    nats_outgoing(broker, "cred.a", "a", config.NatsTokenAuth("token-a"), 1000)
  let out_b =
    nats_outgoing(broker, "cred.b", "b", config.NatsTokenAuth("token-b"), 1000)
  assert destination_connections.send(out_a) == delivery.Published
  assert destination_connections.send(out_b) == delivery.Published
  let conns = nats_connections(port)
  let connects = nats_connects(port)
  stop_manager(manager)
  nats_stop(port)
  restore_globals(saved)
  assert conns == 2
  assert list.any(connects, fn(json) { string.contains(json, "token-a") })
  assert list.any(connects, fn(json) { string.contains(json, "token-b") })
}

pub fn manager_nats_credential_and_broker_changes_recreate_session_test() {
  let saved = save_globals()
  let port1 = nats_start()
  let port2 = nats_start()
  let broker1 = nats_broker(port1)
  let broker2 = nats_broker(port2)
  let cfg1 =
    parse_config(nats_dest(
      "out",
      broker1,
      "change.events",
      "token = \"t1\"\n",
      1000,
    ))
  let manager = start_manager(cfg1)
  let key1 = nats_key_for(broker1, config.NatsTokenAuth("t1"))
  assert wait_until(fn() { map_has_key_alive(key1) }, 2000)
  let assert Ok(pid1) = map_pid(key1)
  let out1 =
    nats_outgoing(
      broker1,
      "change.events",
      "one",
      config.NatsTokenAuth("t1"),
      1000,
    )
  assert destination_connections.send(out1) == delivery.Published

  let cfg2 =
    parse_config(nats_dest(
      "out",
      broker1,
      "change.events",
      "token = \"t2\"\n",
      1000,
    ))
  let key2 = nats_key_for(broker1, config.NatsTokenAuth("t2"))
  config_store.publish(cfg2)
  assert wait_until(
    fn() {
      map_has_key_alive(key2) && map_size() == 1 && !process.is_alive(pid1)
    },
    2500,
  )
  let assert Ok(pid2) = map_pid(key2)
  assert pid2 != pid1
  let out2 =
    nats_outgoing(
      broker1,
      "change.events",
      "two",
      config.NatsTokenAuth("t2"),
      1000,
    )
  assert destination_connections.send(out2) == delivery.Published

  let cfg3 =
    parse_config(nats_dest(
      "out",
      broker2,
      "change.events",
      "token = \"t2\"\n",
      1000,
    ))
  let key3 = nats_key_for(broker2, config.NatsTokenAuth("t2"))
  config_store.publish(cfg3)
  assert wait_until(
    fn() {
      map_has_key_alive(key3) && map_size() == 1 && !process.is_alive(pid2)
    },
    2500,
  )
  let out3 =
    nats_outgoing(
      broker2,
      "change.events",
      "three",
      config.NatsTokenAuth("t2"),
      1000,
    )
  assert destination_connections.send(out3) == delivery.Published
  let conns1 = nats_connections(port1)
  let conns2 = nats_connections(port2)
  let connects1 = nats_connects(port1)
  let published2 = nats_published(port2)
  stop_manager(manager)
  nats_stop(port1)
  nats_stop(port2)
  restore_globals(saved)
  assert conns1 == 2
  assert conns2 == 1
  assert list.any(connects1, fn(json) { string.contains(json, "t1") })
  assert list.any(connects1, fn(json) { string.contains(json, "t2") })
  assert published2 == [#("change.events", "three")]
}

pub fn manager_mqtt_client_id_and_keepalive_change_recreates_session_test() {
  let saved = save_globals()
  let port = mqtt_start()
  let broker = mqtt_broker(port)
  let auth = config.MqttNoAuth
  let cfg1 =
    parse_config(mqtt_dest(
      "out",
      broker,
      "change/a",
      "qos = 1\nclient_id = \"cid-a\"\nkeepalive = 30\n",
      1000,
    ))
  let manager = start_manager(cfg1)
  let key1 = mqtt_key_for(broker, auth, Some("cid-a"), 30)
  assert wait_until(fn() { map_has_key_alive(key1) }, 2000)
  let assert Ok(pid1) = map_pid(key1)
  let out1 =
    mqtt_outgoing(
      broker,
      "change/a",
      "one",
      1,
      False,
      Some("cid-a"),
      30,
      auth,
      1000,
    )
  assert destination_connections.send(out1) == delivery.Published

  let cfg2 =
    parse_config(mqtt_dest(
      "out",
      broker,
      "change/a",
      "qos = 1\nclient_id = \"cid-b\"\nkeepalive = 30\n",
      1000,
    ))
  let key2 = mqtt_key_for(broker, auth, Some("cid-b"), 30)
  config_store.publish(cfg2)
  assert wait_until(
    fn() {
      map_has_key_alive(key2) && map_size() == 1 && !process.is_alive(pid1)
    },
    2500,
  )
  let assert Ok(pid2) = map_pid(key2)
  assert pid2 != pid1
  let out2 =
    mqtt_outgoing(
      broker,
      "change/a",
      "two",
      1,
      False,
      Some("cid-b"),
      30,
      auth,
      1000,
    )
  assert destination_connections.send(out2) == delivery.Published

  let cfg3 =
    parse_config(mqtt_dest(
      "out",
      broker,
      "change/a",
      "qos = 1\nclient_id = \"cid-b\"\nkeepalive = 60\n",
      1000,
    ))
  let key3 = mqtt_key_for(broker, auth, Some("cid-b"), 60)
  config_store.publish(cfg3)
  assert wait_until(
    fn() {
      map_has_key_alive(key3) && map_size() == 1 && !process.is_alive(pid2)
    },
    2500,
  )
  let out3 =
    mqtt_outgoing(
      broker,
      "change/a",
      "three",
      1,
      False,
      Some("cid-b"),
      60,
      auth,
      1000,
    )
  assert destination_connections.send(out3) == delivery.Published
  let conns = mqtt_connections(port)
  let connects = mqtt_connects(port)
  stop_manager(manager)
  mqtt_stop(port)
  restore_globals(saved)
  assert conns == 3
  assert list.any(connects, fn(entry) { entry.0 == "cid-a" })
  assert list.any(connects, fn(entry) { entry.0 == "cid-b" && entry.3 == 30 })
  assert list.any(connects, fn(entry) { entry.0 == "cid-b" && entry.3 == 60 })
}

pub fn manager_session_death_restarts_with_capped_backoff_test() {
  let saved = save_globals()
  let port = nats_start()
  let broker = nats_broker(port)
  let cfg = parse_config(nats_dest("out", broker, "out.events", "", 1000))
  let manager = start_manager(cfg)
  let key = nats_key_for(broker, config.NatsNoAuth)
  assert wait_until(fn() { map_has_key_alive(key) }, 2000)
  let assert Ok(old_pid) = map_pid(key)
  let outgoing =
    nats_outgoing(broker, "out.events", "pre", config.NatsNoAuth, 1000)
  assert destination_connections.send(outgoing) == delivery.Published

  process.kill(old_pid)
  assert wait_until(fn() { !process.is_alive(old_pid) }, 1000)
  let gap = destination_connections.send(outgoing)
  assert gap
    == delivery.ConnectFailed(
      "nats publish failed: connect: connection unavailable",
    )
  assert wait_until(
    fn() {
      case map_pid(key) {
        Ok(pid) -> pid != old_pid && process.is_alive(pid)
        Error(_) -> False
      }
    },
    3000,
  )
  let recovered =
    wait_until(
      fn() { destination_connections.send(outgoing) == delivery.Published },
      3000,
    )
  let conns = nats_connections(port)
  let active = nats_active_connections(port)
  stop_manager(manager)
  nats_stop(port)
  restore_globals(saved)
  assert recovered
  assert conns == 2
  assert active == 1
  assert destination_manager.restart_delay_ms(0) == 250
  let delays =
    list.map([1, 2, 3, 4, 5, 6, 20], destination_manager.restart_delay_ms)
  assert delays == [250, 500, 1000, 2000, 4000, 5000, 5000]
}

fn cleanup_root_tree(session_pids: List(process.Pid)) -> Nil {
  case registry.get_store() {
    Ok(store) ->
      case process.subject_owner(store.subject) {
        Ok(store_pid) ->
          case process_links(store_pid) {
            [sup_pid] -> {
              process.unlink(sup_pid)
              process.kill(sup_pid)
              let _ = wait_until(fn() { !process.is_alive(sup_pid) }, 2000)
              let _ =
                wait_until(
                  fn() {
                    list.all(session_pids, fn(pid) { !process.is_alive(pid) })
                  },
                  2000,
                )
              Nil
            }
            _ -> Nil
          }
        Error(_) -> Nil
      }
    Error(_) -> Nil
  }
  destination_connections.clear_session_map()
  destination_connections.clear_manager_pid()
  config_store.clear_reloader()
  log.clear_worker()
  log.configure(config.default_log_config())
  Nil
}

pub fn manager_restart_under_supervisor_recovers_sessions_test() {
  let saved = save_globals()
  let port = nats_start()
  let broker = nats_broker(port)
  let cfg = parse_config(nats_dest("out", broker, "out.events", "", 1000))
  config_store.publish(cfg)
  let key = nats_key_for(broker, config.NatsNoAuth)
  let assert Ok(_) =
    supervisor.start_tree(
      cfg,
      "tmp/vectum-destination-manager-test.toml",
      destination_connections.send,
    )
  assert wait_until(
    fn() {
      case
        registry.get_store_alive(),
        registry.get_metrics_alive(),
        destination_connections.current_manager_pid()
      {
        Ok(_), Ok(_), Ok(pid) -> process.is_alive(pid)
        _, _, _ -> False
      }
    },
    3000,
  )
  assert wait_until(fn() { map_has_key_alive(key) }, 3000)
  let assert Ok(old_manager) = destination_connections.current_manager_pid()
  let assert Ok(old_session) = map_pid(key)
  let outgoing =
    nats_outgoing(broker, "out.events", "before", config.NatsNoAuth, 1000)
  assert destination_connections.send(outgoing) == delivery.Published

  process.kill(old_manager)
  assert wait_until(
    fn() {
      case destination_connections.current_manager_pid() {
        Ok(pid) -> pid != old_manager && process.is_alive(pid)
        Error(_) -> False
      }
    },
    3000,
  )
  assert wait_until(
    fn() {
      case map_pid(key) {
        Ok(pid) ->
          pid != old_session
          && process.is_alive(pid)
          && !process.is_alive(old_session)
        Error(_) -> False
      }
    },
    3000,
  )
  let recovered =
    wait_until(
      fn() { destination_connections.send(outgoing) == delivery.Published },
      3000,
    )
  let conns = nats_connections(port)
  let active = nats_active_connections(port)
  let current_pids =
    list.map(
      dict.to_list(destination_connections.current_session_map()),
      fn(entry) { entry.1 },
    )
  cleanup_root_tree([old_session, ..current_pids])
  nats_stop(port)
  restore_globals(saved)
  assert recovered
  assert conns >= 2
  assert active == 1
}

pub fn manager_shutdown_drain_keeps_sessions_until_post_drain_hook_test() {
  let saved = save_globals()
  let port = nats_start()
  let broker = nats_broker(port)
  let cfg = parse_config(nats_dest("out", broker, "out.events", "", 1000))
  let manager = start_manager(cfg)
  let key = nats_key_for(broker, config.NatsNoAuth)
  assert wait_until(fn() { map_has_key_alive(key) }, 2000)
  let assert Ok(pid) = map_pid(key)
  let outgoing =
    nats_outgoing(broker, "out.events", "during", config.NatsNoAuth, 1000)
  assert destination_connections.send(outgoing) == delivery.Published

  shutdown.set_shutting_down(True)
  // shutdown_started must not close sessions: active workers still need them.
  assert process.is_alive(pid)
  assert destination_connections.send(outgoing) == delivery.Published

  assert wait_until(fn() { shutdown.draining_complete() }, 2000)
  shutdown.worker_started()
  let done = process.new_subject()
  let _ =
    process.spawn_unlinked(fn() {
      process.sleep(120)
      shutdown.worker_finished()
      process.send(done, Nil)
      Nil
    })
  shutdown.wait_for_drain(monotonic_ms() + 2000)
  let assert Ok(Nil) = process.receive(done, 500)
  // Still alive after drain; the post-drain hook closes it within grace.
  assert process.is_alive(pid)
  assert destination_connections.send(outgoing) == delivery.Published
  shutdown.run_post_drain_hook(500)
  assert wait_until(fn() { !process.is_alive(pid) && map_size() == 0 }, 1500)
  let after_hook = destination_connections.send(outgoing)
  stop_manager(manager)
  nats_stop(port)
  restore_globals(saved)
  assert after_hook
    == delivery.ConnectFailed(
      "nats publish failed: connect: connection unavailable",
    )
}

// ---------------------------------------------------------------------------
// Production wrapper contract (exact SendResult / logs / last_error text)
// ---------------------------------------------------------------------------

pub fn production_wrapper_nats_auth_error_logs_exactly_without_secret_test() {
  let saved = save_globals()
  let port = nats_start_auth_error()
  let broker = nats_broker(port)
  let secret = "nats-wrapper-secret-token"
  let cfg =
    parse_config(nats_dest(
      "out",
      broker,
      "out.events",
      "token = \"" <> secret <> "\"\n",
      1000,
    ))
  let result_subject = process.new_subject()
  let manager_subject = process.new_subject()
  let outgoing =
    nats_outgoing(
      broker,
      "out.events",
      "body",
      config.NatsTokenAuth(secret),
      1000,
    )
  let logs =
    capture_output(fn() {
      let manager = start_manager(cfg)
      process.send(manager_subject, manager)
      process.send(result_subject, destination_connections.send(outgoing))
      Nil
    })
  let assert Ok(manager) = process.receive(manager_subject, 1000)
  let assert Ok(result) = process.receive(result_subject, 2000)
  let key = nats_key_for(broker, config.NatsTokenAuth(secret))
  let keys = dict.keys(destination_connections.current_session_map())
  let second = destination_connections.send(outgoing)
  let conns = nats_connections(port)
  stop_manager(manager)
  nats_stop(port)
  restore_globals(saved)

  assert result
    == delivery.PermanentFailure(
      "nats publish failed: permanent: Authorization Violation",
    )
  assert second
    == delivery.PermanentFailure(
      "nats publish failed: permanent: Authorization Violation",
    )
  assert conns == 1
  assert keys == [key]
  assert list.all(keys, is_lower_hex)
  assert list.all(keys, fn(k) { !string.contains(k, secret) })
  assert string.contains(logs, "destination_session_started")
  assert string.contains(logs, "nats_publish_failed")
  assert string.contains(logs, broker)
  assert string.contains(logs, "out.events")
  assert string.contains(logs, "permanent: Authorization Violation")
  assert !string.contains(logs, secret)
}

pub fn production_wrapper_nats_timeout_and_unavailable_contract_test() {
  let saved = save_globals()
  let port = nats_start_no_pong()
  let broker = nats_broker(port)
  let cfg = parse_config(nats_dest("out", broker, "out.events", "", 150))
  let manager = start_manager(cfg)
  let key = nats_key_for(broker, config.NatsNoAuth)
  assert wait_until(fn() { map_has_key_alive(key) }, 2000)
  let outgoing =
    nats_outgoing(broker, "out.events", "body", config.NatsNoAuth, 150)
  let result_subject = process.new_subject()
  let logs =
    capture_output(fn() {
      process.send(result_subject, destination_connections.send(outgoing))
      Nil
    })
  let assert Ok(result) = process.receive(result_subject, 2000)
  let policy = Policy(8, 1000, 60_000, 10_000, False)
  let update = delivery.decide(policy, 0, result, 0, 0.0)
  stop_manager(manager)
  let unavailable_subject = process.new_subject()
  let logs_after =
    capture_output(fn() {
      process.send(unavailable_subject, destination_connections.send(outgoing))
      Nil
    })
  let assert Ok(unavailable) = process.receive(unavailable_subject, 1000)
  nats_stop(port)
  restore_globals(saved)

  assert result == delivery.TimedOut
  let assert delivery.RetryScheduled(1, _, error_text) = update
  assert error_text == "timeout"
  assert string.contains(logs, "nats_publish_failed")
  assert string.contains(logs, "\"error\":\"timeout\"")
  assert string.contains(logs, broker)
  assert string.contains(logs, "out.events")
  assert unavailable
    == delivery.ConnectFailed(
      "nats publish failed: connect: connection unavailable",
    )
  assert string.contains(logs_after, "nats_publish_failed")
  assert string.contains(logs_after, "connect: connection unavailable")
}

pub fn production_wrapper_mqtt_auth_error_logs_exactly_without_secret_test() {
  let saved = save_globals()
  let port = mqtt_start_auth_error()
  let broker = mqtt_broker(port)
  let secret = "mqtt-wrapper-secret-pass"
  let cfg =
    parse_config(mqtt_dest(
      "out",
      broker,
      "out/events",
      "qos = 1\nusername = \"alice\"\npassword = \"" <> secret <> "\"\n",
      1000,
    ))
  let result_subject = process.new_subject()
  let manager_subject = process.new_subject()
  let auth = config.MqttUserPassAuth("alice", secret)
  let outgoing =
    mqtt_outgoing(broker, "out/events", "body", 1, False, None, 60, auth, 1000)
  let logs =
    capture_output(fn() {
      let manager = start_manager(cfg)
      process.send(manager_subject, manager)
      process.send(result_subject, destination_connections.send(outgoing))
      Nil
    })
  let assert Ok(manager) = process.receive(manager_subject, 1000)
  let assert Ok(result) = process.receive(result_subject, 2000)
  let key = mqtt_key_for(broker, auth, None, 60)
  let keys = dict.keys(destination_connections.current_session_map())
  let conns = mqtt_connections(port)
  stop_manager(manager)
  mqtt_stop(port)
  restore_globals(saved)

  assert result
    == delivery.PermanentFailure(
      "mqtt publish failed: permanent: connack: not authorized",
    )
  assert conns == 1
  assert keys == [key]
  assert list.all(keys, is_lower_hex)
  assert list.all(keys, fn(k) { !string.contains(k, secret) })
  assert string.contains(logs, "destination_session_started")
  assert string.contains(logs, "mqtt_publish_failed")
  assert string.contains(logs, broker)
  assert string.contains(logs, "out/events")
  assert string.contains(logs, "permanent: connack: not authorized")
  assert !string.contains(logs, secret)
}

pub fn production_wrapper_mqtt_timeout_contract_test() {
  let saved = save_globals()
  let port = mqtt_start_no_puback()
  let broker = mqtt_broker(port)
  let cfg =
    parse_config(mqtt_dest("out", broker, "out/events", "qos = 1\n", 150))
  let manager = start_manager(cfg)
  let auth = config.MqttNoAuth
  let key = mqtt_key_for(broker, auth, None, 60)
  assert wait_until(fn() { map_has_key_alive(key) }, 2000)
  let outgoing =
    mqtt_outgoing(broker, "out/events", "body", 1, False, None, 60, auth, 150)
  let result_subject = process.new_subject()
  let logs =
    capture_output(fn() {
      process.send(result_subject, destination_connections.send(outgoing))
      Nil
    })
  let assert Ok(result) = process.receive(result_subject, 2000)
  let published = mqtt_published(port)
  stop_manager(manager)
  mqtt_stop(port)
  restore_globals(saved)

  assert result == delivery.TimedOut
  assert list.length(published) == 1
  assert string.contains(logs, "mqtt_publish_failed")
  assert string.contains(logs, "\"error\":\"timeout\"")
  assert string.contains(logs, broker)
  assert string.contains(logs, "out/events")
}

@external(erlang, "source_test_ffi", "suspend")
fn suspend(pid: process.Pid) -> Nil

@external(erlang, "source_test_ffi", "resume")
fn resume(pid: process.Pid) -> Nil

@external(erlang, "process_ffi", "message_queue_len")
fn message_queue_len(pid: process.Pid) -> Int

/// session_pids がタイムアウトしても Error/遅延返信が呼出側メールボックスに
/// 残らず、[] を返すこと。
pub fn session_pids_timeout_discards_late_reply_test() {
  let saved = save_globals()
  let baseline = message_queue_len(process.self())
  let cfg = parse_config("")
  let manager = start_manager(cfg)
  let assert Ok(manager_pid) = destination_connections.current_manager_pid()
  suspend(manager_pid)
  assert destination_manager.session_pids(manager) == []
  resume(manager_pid)
  // 再開後に manager が遅延応答を処理し終えるのを次の RPC で同期する。
  assert destination_manager.session_pids(manager) == []
  process.sleep(30)
  assert message_queue_len(process.self()) == baseline
  stop_manager(manager)
  restore_globals(saved)
}
