import gleam/dict
import gleam/list
import gleam/option.{None, Some}
import gleam/string
import vectum/config

const mqtt_toml = "
[storage]
path = \":memory:\"

[[sources]]
name = \"sensors\"
type = \"mqtt\"
broker = \"mqtt://127.0.0.1:1883\"
topic = \"sensors/+/telemetry\"
qos = 1
client_id = \"vectum-sensors\"
keepalive = 30
username = \"alice\"
password_env = \"MQTT_PASSWORD\"
type_from_json = \"type\"

[[destinations]]
name = \"out\"
type = \"mqtt\"
broker = \"mqtts://broker.internal:8883\"
topic = \"vectum/events\"
qos = 1
retain = true
client_id = \"vectum-out\"
keepalive = 45
timeout_ms = 2500
username = \"bob\"
password = \"direct-pass-secret\"

[[routes]]
name = \"all\"
source = \"sensors\"
event = \"*\"
destinations = [\"out\"]

[delivery]
jitter = false
"

fn getenv(name: String) -> Result(String, Nil) {
  dict.get(
    dict.from_list([
      #("MQTT_PASSWORD", "env-pass-secret"),
      #("NATS_TOKEN", "nats-tok-secret"),
    ]),
    name,
  )
}

fn no_env(_name: String) -> Result(String, Nil) {
  Error(Nil)
}

fn mqtt_source_toml(extra: String) -> String {
  "
[[sources]]
name = \"bus\"
type = \"mqtt\"
broker = \"mqtt://127.0.0.1:1883\"
topic = \"sensors/#\"
type_fixed = \"ping\"
" <> extra
}

fn mqtt_dest_toml(extra: String) -> String {
  "
[[destinations]]
name = \"out\"
type = \"mqtt\"
broker = \"mqtt://127.0.0.1:1883\"
topic = \"vectum/events\"
" <> extra
}

pub fn mqtt_source_and_destination_decode_test() {
  let assert Ok(parsed) = config.parse_with(mqtt_toml, getenv)
  assert parsed.warnings == []

  let assert Ok(source) = config.find_source(parsed, "sensors")
  assert source.adapter
    == config.MqttSource(
      broker: "mqtt://127.0.0.1:1883",
      topic: "sensors/+/telemetry",
      qos: 1,
      client_id: Some("vectum-sensors"),
      keepalive: 30,
      auth: config.MqttUserPassAuth("alice", "env-pass-secret"),
    )
  assert source.path == ""
  assert source.type_from_json == Some("type")
  assert source.type_from_header == None
  assert source.hmac_secret == None
  assert source.bearer_token == None
  assert config.mqtt_sources(parsed) |> list.map(fn(s) { s.name })
    == [
      "sensors",
    ]
  assert config.nats_sources(parsed) == []

  let assert Ok(dest) = config.find_destination(parsed, "out")
  assert dest
    == config.MqttDestination(
      name: "out",
      broker: "mqtts://broker.internal:8883",
      topic: "vectum/events",
      qos: 1,
      retain: True,
      client_id: Some("vectum-out"),
      keepalive: 45,
      timeout_ms: Some(2500),
      auth: config.MqttUserPassAuth("bob", "direct-pass-secret"),
    )
  assert config.destination_name(dest) == "out"
  assert config.destination_timeout_ms(dest, 9999) == 2500

  let all_warnings = string.join(parsed.warnings, "\n")
  assert !string.contains(all_warnings, "env-pass-secret")
  assert !string.contains(all_warnings, "direct-pass-secret")
}

pub fn http_adapter_remains_default_and_adapters_coexist_test() {
  let toml =
    "
[[sources]]
name = \"internal\"
type_fixed = \"ping\"

[[sources]]
name = \"nats-bus\"
type = \"nats\"
broker = \"nats://127.0.0.1:4222\"
subject = \"events.>\"
type_fixed = \"ping\"

[[sources]]
name = \"mqtt-bus\"
type = \"mqtt\"
broker = \"mqtt://127.0.0.1:1883\"
topic = \"sensors/#\"
type_fixed = \"ping\"

[[destinations]]
name = \"http-out\"
url = \"http://127.0.0.1:9/events\"
"
  let assert Ok(parsed) = config.parse_with(toml, no_env)
  let assert Ok(source) = config.find_source(parsed, "internal")
  assert source.adapter == config.HttpSource
  assert source.path == "/events/internal"
  assert config.nats_sources(parsed) |> list.map(fn(s) { s.name })
    == [
      "nats-bus",
    ]
  assert config.mqtt_sources(parsed) |> list.map(fn(s) { s.name })
    == [
      "mqtt-bus",
    ]
  let assert Ok(dest) = config.find_destination(parsed, "http-out")
  assert config.destination_timeout_ms(dest, 1234) == 1234
}

pub fn mqtt_source_requires_type_from_json_or_fixed_test() {
  let toml =
    "
[[sources]]
name = \"bus\"
type = \"mqtt\"
broker = \"mqtt://127.0.0.1:1883\"
topic = \"sensors/#\"
"
  let assert Error(config.ConfigError(messages)) =
    config.parse_with(toml, no_env)
  assert list.any(messages, fn(message) {
    string.contains(message, "type_from_json or type_fixed")
  })
}

pub fn mqtt_source_and_destination_reject_http_only_fields_test() {
  let source_cases = [
    #("path = \"/events/bus\"", "path"),
    #("type_from_header = \"X-Type\"", "type_from_header"),
    #("hmac_secret = \"s\"", "hmac_secret"),
    #("hmac_secret_env = \"SECRET\"", "hmac_secret_env"),
    #("hmac_header = \"X-Sig\"", "hmac_header"),
    #("auth_bearer = \"tok\"", "auth_bearer"),
    #("auth_bearer_env = \"TOKEN\"", "auth_bearer_env"),
  ]
  list.each(source_cases, fn(entry) {
    let toml = mqtt_source_toml(entry.0 <> "\n")
    let assert Error(config.ConfigError(messages)) =
      config.parse_with(toml, no_env)
    assert list.any(messages, fn(message) {
      string.contains(message, entry.1)
      && string.contains(message, "not valid for type = \"mqtt\"")
    })
  })

  let dest_cases = [
    #("url = \"http://127.0.0.1/x\"", "url"),
    #("hmac_secret = \"s\"", "hmac_secret"),
    #("hmac_secret_env = \"SECRET\"", "hmac_secret_env"),
    #("hmac_header = \"X-Sig\"", "hmac_header"),
    #("auth_bearer = \"tok\"", "auth_bearer"),
    #("auth_bearer_env = \"TOKEN\"", "auth_bearer_env"),
  ]
  list.each(dest_cases, fn(entry) {
    let toml = mqtt_dest_toml(entry.0 <> "\n")
    let assert Error(config.ConfigError(messages)) =
      config.parse_with(toml, no_env)
    assert list.any(messages, fn(message) {
      string.contains(message, entry.1)
      && string.contains(message, "not valid for type = \"mqtt\"")
    })
  })
}

pub fn mqtt_rejects_nats_specific_fields_test() {
  let source_fields = ["subject", "queue_group", "token", "token_env"]
  list.each(source_fields, fn(field) {
    let value = case field {
      "subject" -> "\"events.>\""
      "queue_group" -> "\"workers\""
      "token" -> "\"tok\""
      _ -> "\"NATS_TOKEN\""
    }
    let toml = mqtt_source_toml(field <> " = " <> value <> "\n")
    let assert Error(config.ConfigError(messages)) =
      config.parse_with(toml, no_env)
    assert list.any(messages, fn(message) {
      string.contains(message, field)
      && string.contains(message, "not valid for type = \"mqtt\"")
    })
  })

  let dest_fields = ["subject", "token", "token_env"]
  list.each(dest_fields, fn(field) {
    let value = case field {
      "subject" -> "\"out.events\""
      "token" -> "\"tok\""
      _ -> "\"NATS_TOKEN\""
    }
    let toml = mqtt_dest_toml(field <> " = " <> value <> "\n")
    let assert Error(config.ConfigError(messages)) =
      config.parse_with(toml, no_env)
    assert list.any(messages, fn(message) {
      string.contains(message, field)
      && string.contains(message, "not valid for type = \"mqtt\"")
    })
  })
}

pub fn mqtt_keys_rejected_on_http_and_nats_adapters_test() {
  let http_source =
    "
[[sources]]
name = \"internal\"
type_fixed = \"ping\"
topic = \"sensors/#\"
"
  let assert Error(config.ConfigError(messages)) =
    config.parse_with(http_source, no_env)
  assert list.any(messages, fn(message) {
    string.contains(message, "topic")
    && string.contains(message, "only valid for type = \"mqtt\"")
  })

  let nats_source =
    "
[[sources]]
name = \"bus\"
type = \"nats\"
broker = \"nats://127.0.0.1:4222\"
subject = \"events\"
type_fixed = \"ping\"
topic = \"sensors/#\"
"
  let assert Error(config.ConfigError(messages)) =
    config.parse_with(nats_source, no_env)
  assert list.any(messages, fn(message) {
    string.contains(message, "topic")
    && string.contains(message, "not valid for type = \"nats\"")
  })

  let http_dest =
    "
[[destinations]]
name = \"out\"
url = \"http://127.0.0.1/events\"
qos = 1
"
  let assert Error(config.ConfigError(messages)) =
    config.parse_with(http_dest, no_env)
  assert list.any(messages, fn(message) {
    string.contains(message, "qos")
    && string.contains(message, "only valid for type = \"mqtt\"")
  })

  let nats_dest =
    "
[[destinations]]
name = \"out\"
type = \"nats\"
broker = \"nats://127.0.0.1:4222\"
subject = \"out.events\"
retain = true
"
  let assert Error(config.ConfigError(messages)) =
    config.parse_with(nats_dest, no_env)
  assert list.any(messages, fn(message) {
    string.contains(message, "retain")
    && string.contains(message, "not valid for type = \"nats\"")
  })
}

pub fn unsupported_adapter_type_still_rejected_test() {
  let source_toml =
    "
[[sources]]
name = \"bus\"
type = \"amqp\"
broker = \"amqp://127.0.0.1:5672\"
"
  let assert Error(config.ConfigError(source_messages)) =
    config.parse_with(source_toml, no_env)
  assert list.any(source_messages, fn(message) {
    string.contains(message, "unsupported adapter type: amqp")
  })
}

pub fn invalid_mqtt_broker_urls_are_rejected_test() {
  let bad = [
    "http://127.0.0.1:1883",
    "nats://127.0.0.1:4222",
    "mqtt://",
    "mqtt://127.0.0.1:0",
    "mqtt://127.0.0.1:70000",
    "mqtt://127.0.0.1:1883/path",
    "mqtt://127.0.0.1:1883?x=1",
    "mqtt://127.0.0.1:1883#frag",
    "ftp://host:1883",
  ]
  list.each(bad, fn(broker) {
    let toml =
      mqtt_dest_toml("")
      |> string.replace("mqtt://127.0.0.1:1883", broker)
    let assert Error(config.ConfigError(messages)) =
      config.parse_with(toml, no_env)
    assert list.any(messages, fn(message) {
      string.contains(message, "broker URL")
    })
  })

  let with_creds =
    "
[[sources]]
name = \"bus\"
type = \"mqtt\"
broker = \"mqtt://secret-user:secret-pass@127.0.0.1:1883\"
topic = \"sensors/#\"
type_fixed = \"ping\"
"
  let assert Error(config.ConfigError(messages)) =
    config.parse_with(with_creds, no_env)
  let joined = string.join(messages, "; ")
  assert string.contains(joined, "must not embed credentials")
  assert !string.contains(joined, "secret-user")
  assert !string.contains(joined, "secret-pass")

  let valid_defaults =
    mqtt_dest_toml("")
    |> string.replace("mqtt://127.0.0.1:1883", "mqtts://broker.internal")
  let assert Ok(_) = config.parse_with(valid_defaults, no_env)
}

pub fn mqtt_topic_filter_and_destination_topic_rules_test() {
  let valid_filters = [
    "sensors",
    "sensors/#",
    "sensors/+/temp",
    "#",
    "+",
    "a/+/b/#",
    "a//b",
  ]
  list.each(valid_filters, fn(topic) {
    let toml = mqtt_source_toml("") |> string.replace("sensors/#", topic)
    let assert Ok(_) = config.parse_with(toml, no_env)
  })

  let invalid_filters = [
    "sensors/#/x",
    "sensors/foo#",
    "sensors/foo+",
    "sensors/#x",
    "sensors/+x",
    "sensors has space",
    "sensors/tab\there",
  ]
  list.each(invalid_filters, fn(topic) {
    let toml = mqtt_source_toml("") |> string.replace("sensors/#", topic)
    let assert Error(config.ConfigError(messages)) =
      config.parse_with(toml, no_env)
    assert list.any(messages, fn(message) { string.contains(message, "topic") })
  })

  let valid_dest = mqtt_dest_toml("")
  let assert Ok(_) = config.parse_with(valid_dest, no_env)
  let valid_leading =
    mqtt_dest_toml("")
    |> string.replace("vectum/events", "/leading/slash")
  let assert Ok(_) = config.parse_with(valid_leading, no_env)

  let invalid_dest = ["vectum/+/events", "vectum/#", "vectum/foo+", "has space"]
  list.each(invalid_dest, fn(topic) {
    let toml = mqtt_dest_toml("") |> string.replace("vectum/events", topic)
    let assert Error(config.ConfigError(messages)) =
      config.parse_with(toml, no_env)
    assert list.any(messages, fn(message) { string.contains(message, "topic") })
  })
}

pub fn mqtt_qos_validation_test() {
  list.each([0, 1], fn(qos) {
    let source =
      mqtt_source_toml("")
      |> string.replace("sensors/#", "sensors/#")
      |> string.replace(
        "type_fixed = \"ping\"",
        "qos = " <> string.inspect(qos) <> "\ntype_fixed = \"ping\"",
      )
    let assert Ok(_) = config.parse_with(source, no_env)
    let dest = mqtt_dest_toml("qos = " <> string.inspect(qos) <> "\n")
    let assert Ok(_) = config.parse_with(dest, no_env)
  })

  let qos2 = mqtt_source_toml("qos = 2\n")
  let assert Error(config.ConfigError(messages)) =
    config.parse_with(qos2, no_env)
  assert list.any(messages, fn(message) {
    string.contains(message, "qos 2 is not supported")
  })

  let invalid = [mqtt_dest_toml("qos = 3\n"), mqtt_dest_toml("qos = -1\n")]
  list.each(invalid, fn(toml) {
    let assert Error(config.ConfigError(messages)) =
      config.parse_with(toml, no_env)
    assert list.any(messages, fn(message) {
      string.contains(message, "qos must be 0 or 1")
    })
  })
}

pub fn mqtt_credentials_resolution_and_errors_test() {
  let inline =
    mqtt_source_toml("username = \"alice\"\npassword = \"inline-pass\"\n")
  let assert Ok(parsed) = config.parse_with(inline, no_env)
  let assert Ok(source) = config.find_source(parsed, "bus")
  assert source.adapter
    == config.MqttSource(
      broker: "mqtt://127.0.0.1:1883",
      topic: "sensors/#",
      qos: 0,
      client_id: None,
      keepalive: 60,
      auth: config.MqttUserPassAuth("alice", "inline-pass"),
    )

  let env =
    mqtt_source_toml("username = \"alice\"\npassword_env = \"MQTT_PASSWORD\"\n")
  let assert Ok(parsed) = config.parse_with(env, getenv)
  let assert Ok(source) = config.find_source(parsed, "bus")
  assert source.adapter
    == config.MqttSource(
      broker: "mqtt://127.0.0.1:1883",
      topic: "sensors/#",
      qos: 0,
      client_id: None,
      keepalive: 60,
      auth: config.MqttUserPassAuth("alice", "env-pass-secret"),
    )

  let no_auth = mqtt_source_toml("")
  let assert Ok(parsed) = config.parse_with(no_auth, no_env)
  let assert Ok(source) = config.find_source(parsed, "bus")
  assert source.adapter
    == config.MqttSource(
      broker: "mqtt://127.0.0.1:1883",
      topic: "sensors/#",
      qos: 0,
      client_id: None,
      keepalive: 60,
      auth: config.MqttNoAuth,
    )

  let missing_env =
    mqtt_source_toml(
      "username = \"alice\"\npassword_env = \"MISSING_MQTT_PASSWORD\"\n",
    )
  let assert Error(config.ConfigError(messages)) =
    config.parse_with(missing_env, no_env)
  let joined = string.join(messages, "; ")
  assert string.contains(joined, "MISSING_MQTT_PASSWORD")
  assert string.contains(joined, "missing environment variable")

  let empty_env =
    mqtt_source_toml(
      "username = \"alice\"\npassword_env = \"EMPTY_MQTT_PASSWORD\"\n",
    )
  let assert Error(config.ConfigError(messages)) =
    config.parse_with(empty_env, fn(_) { Ok("   ") })
  assert list.any(messages, fn(message) {
    string.contains(message, "EMPTY_MQTT_PASSWORD")
  })

  let both =
    mqtt_source_toml(
      "username = \"alice\"\npassword = \"inline-secret\"\npassword_env = \"MQTT_PASSWORD\"\n",
    )
  let assert Error(config.ConfigError(messages)) =
    config.parse_with(both, getenv)
  let joined = string.join(messages, "; ")
  assert string.contains(joined, "sets both password and password_env")
  assert !string.contains(joined, "inline-secret")
  assert !string.contains(joined, "env-pass-secret")

  let invalid = [
    #("username = \"bob\"\n", "without password"),
    #("password = \"pass\"\n", "without username"),
    #("username = \"  \"\npassword = \"pass\"\n", "empty username"),
    #("username = \"bob\"\npassword = \"  \"\n", "empty password"),
  ]
  list.each(invalid, fn(entry) {
    let toml = mqtt_source_toml(entry.0)
    let assert Error(config.ConfigError(messages)) =
      config.parse_with(toml, no_env)
    assert list.any(messages, fn(message) { string.contains(message, entry.1) })
  })
}

pub fn mqtt_keepalive_client_id_and_timeout_validation_test() {
  let valid =
    mqtt_source_toml("keepalive = 65535\nclient_id = \"edge-sensor-01\"\n")
  let assert Ok(_) = config.parse_with(valid, no_env)
  let valid_min = mqtt_source_toml("keepalive = 1\n")
  let assert Ok(_) = config.parse_with(valid_min, no_env)

  list.each(["keepalive = 0\n", "keepalive = 65536\n"], fn(extra) {
    let toml = mqtt_source_toml(extra)
    let assert Error(config.ConfigError(messages)) =
      config.parse_with(toml, no_env)
    assert list.any(messages, fn(message) {
      string.contains(message, "keepalive")
    })
  })

  list.each(["client_id = \"\"\n", "client_id = \"  \"\n"], fn(extra) {
    let toml = mqtt_source_toml(extra)
    let assert Error(config.ConfigError(messages)) =
      config.parse_with(toml, no_env)
    assert list.any(messages, fn(message) {
      string.contains(message, "client_id")
    })
  })

  let too_long =
    mqtt_source_toml(
      "client_id = \"" <> string.join(list.repeat("a", 65_536), "") <> "\"\n",
    )
  let assert Error(config.ConfigError(messages)) =
    config.parse_with(too_long, no_env)
  assert list.any(messages, fn(message) {
    string.contains(message, "at most 65535 bytes")
  })

  let timeout_zero = mqtt_dest_toml("timeout_ms = 0\n")
  let assert Error(config.ConfigError(messages)) =
    config.parse_with(timeout_zero, no_env)
  assert list.any(messages, fn(message) {
    string.contains(message, "timeout_ms must be >= 1")
  })

  let timeout_max = mqtt_dest_toml("timeout_ms = 4294967295\n")
  let assert Ok(_) = config.parse_with(timeout_max, no_env)
  let timeout_over = mqtt_dest_toml("timeout_ms = 4294967296\n")
  let assert Error(config.ConfigError(over_messages)) =
    config.parse_with(timeout_over, no_env)
  assert list.any(over_messages, fn(message) {
    string.contains(message, "timeout_ms must be <= 4294967295")
  })
}

pub fn mqtt_unknown_keys_are_warned_test() {
  let toml =
    mqtt_source_toml("mystery = 1\n") <> mqtt_dest_toml("mystery_dest = 2\n")
  let assert Ok(parsed) = config.parse_with(toml, no_env)
  assert list.any(parsed.warnings, fn(warning) {
    string.contains(warning, "mystery")
  })
  assert list.any(parsed.warnings, fn(warning) {
    string.contains(warning, "mystery_dest")
  })
}

pub fn replay_and_storage_loaders_accept_mqtt_config_test() {
  let with_missing_env =
    "
[storage]
path = \"/tmp/vectum-mqtt-load.db\"

[[sources]]
name = \"bus\"
type = \"mqtt\"
broker = \"mqtt://127.0.0.1:1883\"
topic = \"sensors/#\"
type_from_json = \"type\"
username = \"alice\"
password_env = \"MISSING_MQTT_SRC_PASSWORD\"

[[destinations]]
name = \"out\"
type = \"mqtt\"
broker = \"mqtt://127.0.0.1:1883\"
topic = \"vectum/events\"
password_env = \"MISSING_MQTT_DST_PASSWORD\"

[[routes]]
name = \"all\"
source = \"bus\"
event = \"*\"
destinations = [\"out\"]

[routes.transform]
set.\"channel\" = \"mqtt\"
"
  assert config.parse_storage_path(with_missing_env)
    == Ok("/tmp/vectum-mqtt-load.db")
  let assert Ok(replay) = config.parse_replay(with_missing_env)
  assert replay.sources == ["bus"]
  assert replay.destinations == ["out"]
  let assert [route] = replay.routes
  assert route.transform != None
}

pub fn duplicate_names_and_mqtt_source_paths_test() {
  let duplicate = mqtt_source_toml("") <> "
[[sources]]
name = \"bus\"
type = \"mqtt\"
broker = \"mqtt://127.0.0.1:1883\"
topic = \"other/#\"
type_fixed = \"ping\"
"
  let assert Error(config.ConfigError(messages)) =
    config.parse_with(duplicate, no_env)
  assert list.any(messages, fn(message) {
    string.contains(message, "duplicate source name: bus")
  })

  // MQTT source は HTTP パスを持たないため、複数 source の path 衝突検証の対象外。
  let two_sources = mqtt_source_toml("") <> "
[[sources]]
name = \"bus2\"
type = \"mqtt\"
broker = \"mqtt://127.0.0.1:1883\"
topic = \"other/#\"
type_fixed = \"ping\"
"
  let assert Ok(_) = config.parse_with(two_sources, no_env)
}

pub fn mqtt_source_blank_type_selectors_are_rejected_test() {
  let base =
    "
[[sources]]
name = \"bus\"
type = \"mqtt\"
broker = \"mqtt://127.0.0.1:1883\"
topic = \"sensors/#\"
"
  let cases = [
    #(base <> "type_from_json = \"\"\n", "type_from_json"),
    #(base <> "type_from_json = \"   \"\n", "type_from_json"),
    #(base <> "type_fixed = \"\"\n", "type_fixed"),
    #(base <> "type_fixed = \"   \"\n", "type_fixed"),
    #(
      base <> "type_fixed = \"ping\"\ntype_from_json = \"   \"\n",
      "type_from_json",
    ),
  ]
  list.each(cases, fn(entry) {
    let assert Error(config.ConfigError(messages)) =
      config.parse_with(entry.0, no_env)
    assert list.any(messages, fn(message) {
      string.contains(message, entry.1)
      && string.contains(message, "must not be blank")
    })
  })
}

pub fn mqtt_source_type_from_json_rejects_invalid_dotted_path_test() {
  let toml =
    mqtt_source_toml("")
    |> string.replace(
      "type_fixed = \"ping\"",
      "type_fixed = \"ping\"\ntype_from_json = \"a..b\"",
    )
  let assert Error(config.ConfigError(messages)) =
    config.parse_with(toml, no_env)
  assert list.any(messages, fn(message) {
    string.contains(message, "type_from_json")
    && string.contains(message, "is not a valid dotted path")
  })
}

pub fn mqtt_source_rejects_retain_test() {
  list.each(["true", "false"], fn(value) {
    let toml = mqtt_source_toml("retain = " <> value <> "\n")
    let assert Error(config.ConfigError(messages)) =
      config.parse_with(toml, no_env)
    assert list.any(messages, fn(message) {
      string.contains(message, "retain")
      && string.contains(message, "destination")
    })
  })
}

pub fn mqtt_explicit_client_id_must_be_unique_per_broker_test() {
  let source = fn(
    name: String,
    broker: String,
    client_id_line: String,
    extra: String,
  ) {
    "[[sources]]\nname = \""
    <> name
    <> "\"\ntype = \"mqtt\"\nbroker = \""
    <> broker
    <> "\"\ntopic = \"a/#\"\ntype_fixed = \"ping\"\n"
    <> client_id_line
    <> extra
  }
  let destination = fn(name: String, broker: String, client_id_line: String) {
    "[[destinations]]\nname = \""
    <> name
    <> "\"\ntype = \"mqtt\"\nbroker = \""
    <> broker
    <> "\"\ntopic = \"out/events\"\n"
    <> client_id_line
  }
  let broker_a = "mqtt://127.0.0.1:1883"
  let broker_b = "mqtt://127.0.0.1:1884"
  let shared = "client_id = \"shared-client\"\n"

  let assert_conflict = fn(toml: String, first: String, second: String) {
    let assert Error(config.ConfigError(messages)) =
      config.parse_with(toml, no_env)
    assert list.any(messages, fn(message) {
      string.contains(message, first)
      && string.contains(message, second)
      && string.contains(message, "client_id")
    })
    assert list.all(messages, fn(message) {
      !string.contains(message, "src-secret")
    })
  }

  // source-source(keepalive / credentials が違っても同じ broker + client_id は衝突)
  let duplicate_sources =
    source(
      "s1",
      broker_a,
      shared,
      "keepalive = 30\nusername = \"alice\"\npassword = \"src-secret\"\n",
    )
    <> source("s2", broker_a, shared, "keepalive = 60\n")
  assert_conflict(duplicate_sources, "source s1", "source s2")

  // source-destination
  let duplicate_source_destination =
    source("s1", broker_a, shared, "") <> destination("d1", broker_a, shared)
  assert_conflict(duplicate_source_destination, "source s1", "destination d1")

  // destination-destination
  let duplicate_destinations =
    destination("d1", broker_a, shared) <> destination("d2", broker_a, shared)
  assert_conflict(duplicate_destinations, "destination d1", "destination d2")

  // 実行時 parse_broker が同じ接続先に解決する表記違いも衝突する:
  // 既定ポート省略/明示、host の大小文字、許容される trailing `/`。
  let duplicate_alias_default_port =
    source("s1", "mqtt://127.0.0.1", shared, "")
    <> destination("d1", "mqtt://127.0.0.1:1883", shared)
  assert_conflict(duplicate_alias_default_port, "source s1", "destination d1")

  let duplicate_alias_mqtts_default_port =
    destination("d1", "mqtts://broker.example", shared)
    <> destination("d2", "mqtts://broker.example:8883", shared)
  assert_conflict(
    duplicate_alias_mqtts_default_port,
    "destination d1",
    "destination d2",
  )

  let duplicate_alias_host_case =
    source("s1", "mqtt://BROKER.Example:1883", shared, "")
    <> source("s2", "mqtt://broker.example:1883", shared, "")
  assert_conflict(duplicate_alias_host_case, "source s1", "source s2")

  let duplicate_alias_trailing_slash =
    source("s1", "mqtt://127.0.0.1:1883/", shared, "")
    <> destination("d1", "mqtt://127.0.0.1:1883", shared)
  assert_conflict(duplicate_alias_trailing_slash, "source s1", "destination d1")

  // 衝突しないケース: 別 broker、別 client_id、明示 vs 未指定、
  // 未指定同士の複数接続、client_id の大文字小文字違い、
  // mqtt と mqtts の別トランスポート、別 host。
  let allowed = [
    source("s1", broker_a, shared, "") <> destination("d1", broker_b, shared),
    source("s1", broker_a, "client_id = \"a-node\"\n", "")
      <> destination("d1", broker_a, "client_id = \"b-node\"\n"),
    source("s1", broker_a, shared, "") <> destination("d1", broker_a, ""),
    source("s1", broker_a, "", "")
      <> source("s2", broker_a, "", "")
      <> destination("d1", broker_a, ""),
    source("s1", broker_a, "client_id = \"Node\"\n", "")
      <> destination("d1", broker_a, "client_id = \"node\"\n"),
    source("s1", "mqtt://127.0.0.1:1883", shared, "")
      <> destination("d1", "mqtts://127.0.0.1:1883", shared),
    source("s1", "mqtt://127.0.0.1:1883", shared, "")
      <> destination("d1", "mqtt://127.0.0.2:1883", shared),
  ]
  list.each(allowed, fn(toml) {
    let assert Ok(_) = config.parse_with(toml, no_env)
  })
}

pub fn mqtt_empty_port_and_whitespace_validation_test() {
  let dest_with_broker = fn(broker: String) {
    mqtt_dest_toml("") |> string.replace("mqtt://127.0.0.1:1883", broker)
  }
  let invalid_ports = [
    "mqtt://127.0.0.1:",
    "mqtt://127.0.0.1:/",
    "mqtt://127.0.0.1:?x=1",
    "mqtt://127.0.0.1:#frag",
    "mqtts://broker.internal:",
    "mqtts://[::1]:",
    "mqtt://[::1]:/x",
  ]
  list.each(invalid_ports, fn(broker) {
    let assert Error(config.ConfigError(messages)) =
      config.parse_with(dest_with_broker(broker), no_env)
    assert list.any(messages, fn(message) {
      string.contains(message, "broker URL") && string.contains(message, "port")
    })
  })
  let valid_ports = [
    "mqtt://127.0.0.1",
    "mqtts://broker.internal",
    "mqtt://127.0.0.1:1883",
    "mqtts://broker.internal:8883",
    "mqtt://[::1]",
    "mqtt://[::1]:1883",
    "mqtt://127.0.0.1:1883/",
  ]
  list.each(valid_ports, fn(broker) {
    let assert Ok(_) = config.parse_with(dest_with_broker(broker), no_env)
  })

  let bad_chars = [
    "\u{0001}",
    "\u{000B}",
    "\u{000C}",
    "\u{0085}",
    "\u{00A0}",
    "\u{2003}",
  ]
  list.each(bad_chars, fn(bad) {
    let broker_toml = dest_with_broker("mqtt://127.0.0.1:1883" <> bad)
    let assert Error(config.ConfigError(broker_messages)) =
      config.parse_with(broker_toml, no_env)
    assert list.any(broker_messages, fn(message) {
      string.contains(message, "broker URL")
      && string.contains(message, "whitespace or control")
    })

    let topic_toml =
      mqtt_source_toml("client_id = \"client" <> bad <> "\"\n")
      |> string.replace("sensors/#", "sensors" <> bad <> "/x")
    let assert Error(config.ConfigError(source_messages)) =
      config.parse_with(topic_toml, no_env)
    assert list.any(source_messages, fn(message) {
      string.contains(message, "topic")
      && string.contains(message, "whitespace or control")
    })
    assert list.any(source_messages, fn(message) {
      string.contains(message, "client_id")
      && string.contains(message, "whitespace or control")
    })
  })

  // 通常の Unicode 名は保持される。
  let unicode_toml =
    mqtt_source_toml("client_id = \"クライアント\"\n")
    |> string.replace("sensors/#", "センサー/値")
  let assert Ok(parsed) = config.parse_with(unicode_toml, no_env)
  let assert Ok(source) = config.find_source(parsed, "bus")
  let assert config.MqttSource(topic:, client_id:, ..) = source.adapter
  assert topic == "センサー/値"
  assert client_id == Some("クライアント")
}

pub fn mqtt_credentials_utf8_length_bounds_test() {
  let max_user = string.join(list.repeat("u", 65_535), "")
  let max_pass = string.join(list.repeat("p", 65_535), "")
  let ok =
    mqtt_source_toml(
      "username = \"" <> max_user <> "\"\npassword = \"" <> max_pass <> "\"\n",
    )
  let assert Ok(parsed) = config.parse_with(ok, no_env)
  let assert Ok(source) = config.find_source(parsed, "bus")
  let assert config.MqttSource(auth:, ..) = source.adapter
  assert auth == config.MqttUserPassAuth(max_user, max_pass)

  let long_user = "LEAKUSER" <> string.join(list.repeat("x", 65_528), "")
  let long_user_toml =
    mqtt_source_toml("username = \"" <> long_user <> "\"\npassword = \"ok\"\n")
  let assert Error(config.ConfigError(user_messages)) =
    config.parse_with(long_user_toml, no_env)
  assert list.any(user_messages, fn(message) {
    string.contains(message, "username must be at most 65535 bytes")
  })
  assert list.all(user_messages, fn(message) {
    !string.contains(message, "LEAKUSER")
  })

  let long_pass = "LEAKPASS" <> string.join(list.repeat("x", 65_528), "")
  let env_toml =
    mqtt_source_toml("username = \"alice\"\npassword_env = \"BIG_PASSWORD\"\n")
  let assert Error(config.ConfigError(env_messages)) =
    config.parse_with(env_toml, fn(_) { Ok(long_pass) })
  assert list.any(env_messages, fn(message) {
    string.contains(message, "password must be at most 65535 bytes")
  })
  assert list.all(env_messages, fn(message) {
    !string.contains(message, "LEAKPASS")
  })

  let dest_toml =
    mqtt_dest_toml("username = \"bob\"\npassword = \"" <> long_pass <> "\"\n")
  let assert Error(config.ConfigError(dest_messages)) =
    config.parse_with(dest_toml, no_env)
  assert list.any(dest_messages, fn(message) {
    string.contains(
      message,
      "destination out password must be at most 65535 bytes",
    )
  })
  assert list.all(dest_messages, fn(message) {
    !string.contains(message, "LEAKPASS")
  })
}
