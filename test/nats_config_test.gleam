import gleam/dict
import gleam/list
import gleam/option.{None, Some}
import gleam/string
import vectum/config

const nats_toml = "
[storage]
path = \":memory:\"

[[sources]]
name = \"bus\"
type = \"nats\"
broker = \"nats://127.0.0.1:4222\"
subject = \"events.>\"
queue_group = \"workers\"
token_env = \"NATS_TOKEN\"
type_from_json = \"type\"

[[destinations]]
name = \"out\"
type = \"nats\"
broker = \"tls://broker.internal:4222\"
subject = \"out.events\"
timeout_ms = 2500
username = \"alice\"
password_env = \"NATS_PASSWORD\"

[[routes]]
name = \"all\"
source = \"bus\"
event = \"*\"
destinations = [\"out\"]

[delivery]
jitter = false
"

fn getenv(name: String) -> Result(String, Nil) {
  dict.get(
    dict.from_list([
      #("NATS_TOKEN", "tok-config-secret"),
      #("NATS_PASSWORD", "pass-config-secret"),
    ]),
    name,
  )
}

fn no_env(_name: String) -> Result(String, Nil) {
  Error(Nil)
}

pub fn nats_source_and_destination_decode_test() {
  let assert Ok(parsed) = config.parse_with(nats_toml, getenv)
  assert parsed.warnings == []

  let assert Ok(source) = config.find_source(parsed, "bus")
  assert source.adapter
    == config.NatsSource(
      broker: "nats://127.0.0.1:4222",
      subject: "events.>",
      queue_group: Some("workers"),
      auth: config.NatsTokenAuth("tok-config-secret"),
    )
  assert source.path == ""
  assert source.type_from_json == Some("type")
  assert source.type_from_header == None
  assert source.hmac_secret == None
  assert source.bearer_token == None

  let assert Ok(dest) = config.find_destination(parsed, "out")
  let assert config.NatsDestination(
    name: "out",
    broker: "tls://broker.internal:4222",
    subject: "out.events",
    timeout_ms: Some(2500),
    auth: config.NatsUserPassAuth("alice", "pass-config-secret"),
  ) = dest
  assert config.destination_name(dest) == "out"
  assert config.destination_timeout_ms(dest, 9999) == 2500
  assert config.nats_sources(parsed) |> list.map(fn(s) { s.name }) == ["bus"]

  // 秘密値は warnings に出ない。
  let all_warnings = string.join(parsed.warnings, "\n")
  assert !string.contains(all_warnings, "tok-config-secret")
  assert !string.contains(all_warnings, "pass-config-secret")
}

pub fn http_adapter_remains_default_test() {
  let toml =
    "
[[sources]]
name = \"internal\"
type_fixed = \"ping\"

[[destinations]]
name = \"out\"
url = \"http://127.0.0.1:9/events\"
"
  let assert Ok(parsed) = config.parse_with(toml, no_env)
  let assert Ok(source) = config.find_source(parsed, "internal")
  assert source.adapter == config.HttpSource
  assert source.path == "/events/internal"
  assert config.nats_sources(parsed) == []
  let assert Ok(dest) = config.find_destination(parsed, "out")
  let assert config.HttpDestination(name: "out", ..) = dest
  assert config.destination_timeout_ms(dest, 1234) == 1234
  assert config.destination_name(dest) == "out"
}

pub fn nats_source_requires_type_from_json_or_fixed_test() {
  let toml =
    "
[[sources]]
name = \"bus\"
type = \"nats\"
broker = \"nats://127.0.0.1:4222\"
subject = \"events\"
"
  let assert Error(config.ConfigError(messages)) =
    config.parse_with(toml, no_env)
  assert list.any(messages, fn(message) {
    string.contains(message, "type_from_json or type_fixed")
  })
}

pub fn nats_source_rejects_http_only_fields_test() {
  let cases = [
    #("path = \"/events/bus\"", "path"),
    #("type_from_header = \"X-Type\"", "type_from_header"),
    #("hmac_secret = \"s\"", "hmac_secret"),
    #("hmac_secret_env = \"SECRET\"", "hmac_secret_env"),
    #("hmac_header = \"X-Sig\"", "hmac_header"),
    #("auth_bearer = \"tok\"", "auth_bearer"),
    #("auth_bearer_env = \"TOKEN\"", "auth_bearer_env"),
  ]
  list.each(cases, fn(entry) {
    let toml = "
[[sources]]
name = \"bus\"
type = \"nats\"
broker = \"nats://127.0.0.1:4222\"
subject = \"events\"
type_fixed = \"ping\"
" <> entry.0 <> "\n"
    let assert Error(config.ConfigError(messages)) =
      config.parse_with(toml, no_env)
    assert list.any(messages, fn(message) {
      string.contains(message, entry.1)
      && string.contains(message, "not valid for type = \"nats\"")
    })
  })
}

pub fn nats_destination_rejects_http_only_fields_test() {
  let cases = [
    #("url = \"http://127.0.0.1/x\"", "url"),
    #("hmac_secret = \"s\"", "hmac_secret"),
    #("hmac_secret_env = \"SECRET\"", "hmac_secret_env"),
    #("hmac_header = \"X-Sig\"", "hmac_header"),
    #("auth_bearer = \"tok\"", "auth_bearer"),
    #("auth_bearer_env = \"TOKEN\"", "auth_bearer_env"),
  ]
  list.each(cases, fn(entry) {
    let toml = "
[[destinations]]
name = \"out\"
type = \"nats\"
broker = \"nats://127.0.0.1:4222\"
subject = \"out.events\"
" <> entry.0 <> "\n"
    let assert Error(config.ConfigError(messages)) =
      config.parse_with(toml, no_env)
    assert list.any(messages, fn(message) {
      string.contains(message, entry.1)
      && string.contains(message, "not valid for type = \"nats\"")
    })
  })
}

pub fn http_adapters_reject_nats_only_fields_test() {
  let source_toml =
    "
[[sources]]
name = \"internal\"
type_fixed = \"ping\"
broker = \"nats://127.0.0.1:4222\"
"
  let assert Error(config.ConfigError(source_messages)) =
    config.parse_with(source_toml, no_env)
  assert list.any(source_messages, fn(message) {
    string.contains(message, "broker")
    && string.contains(message, "only valid for type = \"nats\"")
  })

  let dest_toml =
    "
[[destinations]]
name = \"out\"
url = \"http://127.0.0.1/events\"
subject = \"out.events\"
"
  let assert Error(config.ConfigError(dest_messages)) =
    config.parse_with(dest_toml, no_env)
  assert list.any(dest_messages, fn(message) {
    string.contains(message, "subject")
    && string.contains(message, "only valid for type = \"nats\"")
  })
}

pub fn unsupported_adapter_types_are_rejected_test() {
  let source_toml =
    "
[[sources]]
name = \"bus\"
type = \"kafka\"
broker = \"kafka://127.0.0.1:9092\"
"
  let assert Error(config.ConfigError(source_messages)) =
    config.parse_with(source_toml, no_env)
  assert list.any(source_messages, fn(message) {
    string.contains(message, "unsupported adapter type: kafka")
  })

  let dest_toml =
    "
[[destinations]]
name = \"out\"
type = \"kafka\"
url = \"http://127.0.0.1/x\"
"
  let assert Error(config.ConfigError(dest_messages)) =
    config.parse_with(dest_toml, no_env)
  assert list.any(dest_messages, fn(message) {
    string.contains(message, "unsupported adapter type: kafka")
  })
}

pub fn invalid_nats_broker_urls_are_rejected_test() {
  let bad = [
    "http://127.0.0.1:4222",
    "nats://",
    "nats://127.0.0.1:0",
    "nats://127.0.0.1:70000",
    "nats://127.0.0.1:4222/path",
    "nats://127.0.0.1:4222?x=1",
    "ftp://host:4222",
  ]
  list.each(bad, fn(broker) {
    let toml = "
[[destinations]]
name = \"out\"
type = \"nats\"
broker = \"" <> broker <> "\"
subject = \"out.events\"
"
    let assert Error(config.ConfigError(messages)) =
      config.parse_with(toml, no_env)
    assert list.any(messages, fn(message) {
      string.contains(message, "broker URL")
    })
  })

  // URL に埋め込まれた credentials は拒否し、値をエラーに含めない。
  let with_creds =
    "
[[sources]]
name = \"bus\"
type = \"nats\"
broker = \"nats://secret-user:secret-pass@127.0.0.1:4222\"
subject = \"events\"
type_fixed = \"ping\"
"
  let assert Error(config.ConfigError(messages)) =
    config.parse_with(with_creds, no_env)
  let joined = string.join(messages, "; ")
  assert string.contains(joined, "must not embed credentials")
  assert !string.contains(joined, "secret-user")
  assert !string.contains(joined, "secret-pass")
}

pub fn nats_subject_and_wildcard_rules_test() {
  // 購読 subject は * / 末尾 > を許可する (* と最終 > の併用も可)。
  let valid_sources = [
    "events",
    "events.*",
    "events.>",
    "events.*.>",
    ">",
    "a.*.b",
  ]
  list.each(valid_sources, fn(subject) {
    let toml = "
[[sources]]
name = \"bus\"
type = \"nats\"
broker = \"nats://127.0.0.1:4222\"
subject = \"" <> subject <> "\"
type_fixed = \"ping\"
"
    let assert Ok(_) = config.parse_with(toml, no_env)
  })

  let invalid_sources = [
    "",
    "events..a",
    ".events",
    "events.",
    "events.>.x",
    "events.foo*",
    "events.foo>",
    "events has space",
  ]
  list.each(invalid_sources, fn(subject) {
    let toml = "
[[sources]]
name = \"bus\"
type = \"nats\"
broker = \"nats://127.0.0.1:4222\"
subject = \"" <> subject <> "\"
type_fixed = \"ping\"
"
    let assert Error(_) = config.parse_with(toml, no_env)
  })

  // publish destination は concrete subject のみ。
  let invalid_dest = ["", "out.*", "out.>", "out.foo*", "out..x"]
  list.each(invalid_dest, fn(subject) {
    let toml = "
[[destinations]]
name = \"out\"
type = \"nats\"
broker = \"nats://127.0.0.1:4222\"
subject = \"" <> subject <> "\"
"
    let assert Error(config.ConfigError(messages)) =
      config.parse_with(toml, no_env)
    assert list.any(messages, fn(message) {
      string.contains(message, "subject")
    })
  })

  let valid_dest =
    "
[[destinations]]
name = \"out\"
type = \"nats\"
broker = \"nats://127.0.0.1:4222\"
subject = \"out.events.created\"
"
  let assert Ok(_) = config.parse_with(valid_dest, no_env)
}

pub fn nats_queue_group_validation_test() {
  let invalid = ["", "has space", "wild*", "all>"]
  list.each(invalid, fn(group) {
    let toml = "
[[sources]]
name = \"bus\"
type = \"nats\"
broker = \"nats://127.0.0.1:4222\"
subject = \"events.>\"
queue_group = \"" <> group <> "\"
type_fixed = \"ping\"
"
    let assert Error(config.ConfigError(messages)) =
      config.parse_with(toml, no_env)
    assert list.any(messages, fn(message) {
      string.contains(message, "queue_group")
    })
  })
}

pub fn nats_empty_port_and_whitespace_validation_test() {
  let dest_with_broker = fn(broker: String) { "
[[destinations]]
name = \"out\"
type = \"nats\"
broker = \"" <> broker <> "\"
subject = \"out.events\"
" }
  let invalid_ports = [
    "nats://127.0.0.1:",
    "nats://127.0.0.1:/",
    "nats://127.0.0.1:?x=1",
    "tls://broker.internal:",
    "tls://[::1]:",
    "tls://[::1]:/path",
  ]
  list.each(invalid_ports, fn(broker) {
    let assert Error(config.ConfigError(messages)) =
      config.parse_with(dest_with_broker(broker), no_env)
    assert list.any(messages, fn(message) {
      string.contains(message, "broker URL") && string.contains(message, "port")
    })
  })
  let valid_ports = [
    "nats://127.0.0.1",
    "tls://broker.internal",
    "nats://127.0.0.1:4222",
    "tls://[::1]",
    "nats://[::1]:4222",
    "nats://[::1]:4222/",
  ]
  list.each(valid_ports, fn(broker) {
    let assert Ok(_) = config.parse_with(dest_with_broker(broker), no_env)
  })

  // broker / subject / queue_group は C0・C1・Unicode whitespace を拒否する。
  let bad_chars = [
    "\u{0001}",
    "\u{000B}",
    "\u{000C}",
    "\u{0085}",
    "\u{00A0}",
    "\u{2003}",
  ]
  list.each(bad_chars, fn(bad) {
    let broker_toml = dest_with_broker("nats://127.0.0.1:4222" <> bad)
    let assert Error(config.ConfigError(broker_messages)) =
      config.parse_with(broker_toml, no_env)
    assert list.any(broker_messages, fn(message) {
      string.contains(message, "broker URL")
      && string.contains(message, "whitespace or control")
    })

    let subject_toml = "
[[sources]]
name = \"bus\"
type = \"nats\"
broker = \"nats://127.0.0.1:4222\"
subject = \"events" <> bad <> ".a\"
queue_group = \"workers" <> bad <> "\"
type_fixed = \"ping\"
"
    let assert Error(config.ConfigError(source_messages)) =
      config.parse_with(subject_toml, no_env)
    assert list.any(source_messages, fn(message) {
      string.contains(message, "subject")
      && string.contains(message, "whitespace or control")
    })
    assert list.any(source_messages, fn(message) {
      string.contains(message, "queue_group")
      && string.contains(message, "whitespace or control")
    })
  })

  // 通常の Unicode 名は保持される。
  let unicode_toml =
    "
[[sources]]
name = \"bus\"
type = \"nats\"
broker = \"nats://127.0.0.1:4222\"
subject = \"イベント.通知\"
queue_group = \"ワーカー\"
type_fixed = \"ping\"
"
  let assert Ok(parsed) = config.parse_with(unicode_toml, no_env)
  let assert Ok(source) = config.find_source(parsed, "bus")
  assert source.adapter
    == config.NatsSource(
      broker: "nats://127.0.0.1:4222",
      subject: "イベント.通知",
      queue_group: Some("ワーカー"),
      auth: config.NatsNoAuth,
    )
}

pub fn nats_credentials_resolution_and_errors_test() {
  let base =
    "
[[sources]]
name = \"bus\"
type = \"nats\"
broker = \"nats://127.0.0.1:4222\"
subject = \"events\"
type_fixed = \"ping\"
"

  // token inline
  let assert Ok(parsed) =
    config.parse_with(base <> "token = \"inline-token\"\n", no_env)
  let assert Ok(source) = config.find_source(parsed, "bus")
  assert source.adapter
    == config.NatsSource(
      broker: "nats://127.0.0.1:4222",
      subject: "events",
      queue_group: None,
      auth: config.NatsTokenAuth("inline-token"),
    )

  // username + password inline
  let assert Ok(parsed) =
    config.parse_with(
      base <> "username = \"bob\"\npassword = \"inline-pass\"\n",
      no_env,
    )
  let assert Ok(source) = config.find_source(parsed, "bus")
  assert source.adapter
    == config.NatsSource(
      broker: "nats://127.0.0.1:4222",
      subject: "events",
      queue_group: None,
      auth: config.NatsUserPassAuth("bob", "inline-pass"),
    )

  // missing env: env 名は出すが値は出さない
  let assert Error(config.ConfigError(messages)) =
    config.parse_with(base <> "token_env = \"MISSING_TOKEN\"\n", no_env)
  let joined = string.join(messages, "; ")
  assert string.contains(joined, "MISSING_TOKEN")
  assert string.contains(joined, "missing environment variable")

  let assert Error(config.ConfigError(messages)) =
    config.parse_with(
      base <> "username = \"bob\"\npassword_env = \"MISSING_PASSWORD\"\n",
      no_env,
    )
  assert list.any(messages, fn(message) {
    string.contains(message, "MISSING_PASSWORD")
  })

  // 空 env
  let assert Error(config.ConfigError(messages)) =
    config.parse_with(base <> "token_env = \"EMPTY_TOKEN\"\n", fn(_) {
      Ok("   ")
    })
  assert list.any(messages, fn(message) {
    string.contains(message, "EMPTY_TOKEN")
  })

  // inline + env 併設
  let assert Error(config.ConfigError(messages)) =
    config.parse_with(
      base <> "token = \"inline-secret\"\ntoken_env = \"NATS_TOKEN\"\n",
      getenv,
    )
  let joined = string.join(messages, "; ")
  assert string.contains(joined, "sets both token and token_env")
  assert !string.contains(joined, "inline-secret")
  assert !string.contains(joined, "tok-config-secret")

  // token と username/password の併設
  let assert Error(config.ConfigError(messages)) =
    config.parse_with(
      base <> "token = \"tok\"\nusername = \"bob\"\npassword = \"pass\"\n",
      no_env,
    )
  assert list.any(messages, fn(message) {
    string.contains(message, "must not combine token")
  })

  // username のみ / password のみ / 空 username / 空 inline secret
  let invalid = [
    #("username = \"bob\"\n", "without password"),
    #("password = \"pass\"\n", "without username"),
    #("username = \"  \"\npassword = \"pass\"\n", "empty username"),
    #("token = \"  \"\n", "empty token"),
    #("username = \"bob\"\npassword = \"  \"\n", "empty password"),
  ]
  list.each(invalid, fn(entry) {
    let assert Error(config.ConfigError(messages)) =
      config.parse_with(base <> entry.0, no_env)
    assert list.any(messages, fn(message) { string.contains(message, entry.1) })
  })
}

pub fn nats_unknown_keys_are_warned_test() {
  let toml =
    "
[[sources]]
name = \"bus\"
type = \"nats\"
broker = \"nats://127.0.0.1:4222\"
subject = \"events\"
type_fixed = \"ping\"
mystery = 1

[[destinations]]
name = \"out\"
type = \"nats\"
broker = \"nats://127.0.0.1:4222\"
subject = \"out.events\"
mystery_dest = 2
"
  let assert Ok(parsed) = config.parse_with(toml, no_env)
  assert list.any(parsed.warnings, fn(warning) {
    string.contains(warning, "mystery")
  })
  assert list.any(parsed.warnings, fn(warning) {
    string.contains(warning, "mystery_dest")
  })
}

pub fn nats_timeout_validation_test() {
  let toml =
    "
[[destinations]]
name = \"out\"
type = \"nats\"
broker = \"nats://127.0.0.1:4222\"
subject = \"out.events\"
timeout_ms = 0
"
  let assert Error(config.ConfigError(messages)) =
    config.parse_with(toml, no_env)
  assert list.any(messages, fn(message) {
    string.contains(message, "timeout_ms must be >= 1")
  })
}

pub fn replay_and_storage_loaders_accept_nats_config_test() {
  let with_missing_env =
    "
[storage]
path = \"/tmp/vectum-nats-load.db\"

[[sources]]
name = \"bus\"
type = \"nats\"
broker = \"nats://127.0.0.1:4222\"
subject = \"events.>\"
token_env = \"MISSING_NATS_TOKEN\"
type_from_json = \"type\"

[[destinations]]
name = \"out\"
type = \"nats\"
broker = \"nats://127.0.0.1:4222\"
subject = \"out.events\"
password_env = \"MISSING_NATS_PASSWORD\"

[[routes]]
name = \"all\"
source = \"bus\"
event = \"*\"
destinations = [\"out\"]

[routes.transform]
set.\"channel\" = \"nats\"
"
  // special loaders は secret を解決しない。
  assert config.parse_storage_path(with_missing_env)
    == Ok("/tmp/vectum-nats-load.db")
  let assert Ok(replay) = config.parse_replay(with_missing_env)
  assert replay.sources == ["bus"]
  assert replay.destinations == ["out"]
  let assert [route] = replay.routes
  assert route.transform != None
}

pub fn duplicate_names_still_rejected_with_nats_test() {
  let toml =
    "
[[sources]]
name = \"bus\"
type = \"nats\"
broker = \"nats://127.0.0.1:4222\"
subject = \"events.a\"
type_fixed = \"ping\"

[[sources]]
name = \"bus\"
type = \"nats\"
broker = \"nats://127.0.0.1:4222\"
subject = \"events.b\"
type_fixed = \"ping\"
"
  let assert Error(config.ConfigError(messages)) =
    config.parse_with(toml, no_env)
  assert list.any(messages, fn(message) {
    string.contains(message, "duplicate source name: bus")
  })
}

fn nats_source_toml(extra: String) -> String {
  "
[[sources]]
name = \"bus\"
type = \"nats\"
broker = \"nats://127.0.0.1:4222\"
subject = \"events\"
" <> extra
}

pub fn nats_source_blank_type_selectors_are_rejected_test() {
  let cases = [
    #("type_from_json = \"\"\n", "type_from_json"),
    #("type_from_json = \"   \"\n", "type_from_json"),
    #("type_fixed = \"\"\n", "type_fixed"),
    #("type_fixed = \"   \"\n", "type_fixed"),
    #("type_fixed = \"ping\"\ntype_from_json = \"   \"\n", "type_from_json"),
  ]
  list.each(cases, fn(entry) {
    let assert Error(config.ConfigError(messages)) =
      config.parse_with(nats_source_toml(entry.0), no_env)
    assert list.any(messages, fn(message) {
      string.contains(message, entry.1)
      && string.contains(message, "must not be blank")
    })
  })
}

pub fn nats_source_type_from_json_rejects_invalid_dotted_path_test() {
  let toml = nats_source_toml("type_from_json = \"a..b\"\n")
  let assert Error(config.ConfigError(messages)) =
    config.parse_with(toml, no_env)
  assert list.any(messages, fn(message) {
    string.contains(message, "type_from_json")
    && string.contains(message, "is not a valid dotted path")
  })
}
