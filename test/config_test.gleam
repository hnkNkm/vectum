import gleam/dict
import gleam/int
import gleam/list
import gleam/option.{None, Some}
import gleam/string
import vectum/config
import vectum/event
import vectum/filter
import vectum/storage
import vectum/transform

const valid = "
[server]
host = \"127.0.0.1\"
port = 8080

[storage]
path = \":memory:\"

[[sources]]
name = \"github\"
path = \"/events/github\"
type_from_header = \"X-GitHub-Event\"
hmac_secret = \"whsec\"

[[sources]]
name = \"internal\"
type_from_json = \"type\"

[[destinations]]
name = \"ci\"
type = \"http\"
url = \"http://127.0.0.1:9091/events\"
timeout_ms = 5000

[[destinations]]
name = \"audit\"
url = \"https://audit.internal/events\"
hmac_secret_env = \"AUDIT_SECRET\"

[[routes]]
name = \"github-push\"
source = \"github\"
event = \"push\"
destinations = [\"ci\", \"audit\"]

[[routes]]
name = \"backend-pr\"
source = \"github\"
event = \"pull_request\"
destinations = [\"audit\"]

[[routes.filters]]
path = \"repository.name\"
op = \"eq\"
value = \"backend\"

[delivery]
max_attempts = 4
jitter = false
"

fn getenv(name: String) -> Result(String, Nil) {
  dict.get(
    dict.from_list([
      #("AUDIT_SECRET", "dest-secret"),
      #("SOURCE_BEARER_TOKEN", "src-token"),
      #("DEST_BEARER_TOKEN", "dst-token"),
    ]),
    name,
  )
}

pub fn parse_valid_config_test() {
  let assert Ok(parsed) = config.parse_with(valid, getenv)
  assert parsed.server.host == "127.0.0.1"
  assert parsed.server.port == 8080
  assert parsed.storage.path == ":memory:"
  assert parsed.delivery.max_attempts == 4
  assert parsed.delivery.jitter == False
  assert parsed.concurrency == 8

  let assert Ok(github) = config.find_source(parsed, "github")
  assert github.path == "/events/github"
  assert github.hmac_secret == Some("whsec")
  assert github.hmac_header == "X-Hub-Signature-256"

  let assert Ok(internal) = config.find_source(parsed, "internal")
  assert internal.path == "/events/internal"
  assert internal.type_from_json == Some("type")

  let assert Ok(config.HttpDestination(
    name: "audit",
    hmac_secret: Some("dest-secret"),
    ..,
  )) = config.find_destination(parsed, "audit")

  // 既知キーのみの構成では警告が出ないこと (Task B)
  assert parsed.warnings == []

  let assert Ok(pr) =
    list.find(parsed.routes, fn(route) { route.name == "backend-pr" })
  assert pr.filters
    == [
      filter.Filter(
        path: "repository.name",
        op: filter.Eq,
        value: event.String("backend"),
      ),
    ]
  assert pr.condition == None
}

pub fn unknown_destination_is_rejected_test() {
  let toml =
    "
[[sources]]
name = \"s\"
type_fixed = \"ping\"
[[destinations]]
name = \"ok\"
url = \"http://127.0.0.1/x\"
[[routes]]
name = \"r\"
source = \"s\"
event = \"ping\"
destinations = [\"missing\"]
"
  let assert Error(config.ConfigError(messages)) =
    config.parse_with(toml, getenv)
  assert list.any(messages, fn(m) { string.contains(m, "unknown destination") })
}

pub fn unknown_source_is_rejected_test() {
  let toml =
    "
[[sources]]
name = \"s\"
type_fixed = \"ping\"
[[destinations]]
name = \"ok\"
url = \"http://127.0.0.1/x\"
[[routes]]
name = \"r\"
source = \"nope\"
event = \"ping\"
destinations = [\"ok\"]
"
  let assert Error(config.ConfigError(messages)) =
    config.parse_with(toml, getenv)
  assert list.any(messages, fn(m) { string.contains(m, "unknown source") })
}

pub fn duplicate_names_are_rejected_test() {
  let toml =
    "
[[sources]]
name = \"s\"
type_fixed = \"ping\"
[[sources]]
name = \"s\"
type_fixed = \"pong\"
[[destinations]]
name = \"ok\"
url = \"http://127.0.0.1/x\"
"
  let assert Error(config.ConfigError(messages)) =
    config.parse_with(toml, getenv)
  assert list.any(messages, fn(m) { string.contains(m, "duplicate source") })
}

pub fn invalid_filter_operator_is_rejected_test() {
  let toml =
    "
[[sources]]
name = \"s\"
type_fixed = \"ping\"
[[destinations]]
name = \"ok\"
url = \"http://127.0.0.1/x\"
[[routes]]
name = \"r\"
source = \"s\"
event = \"ping\"
destinations = [\"ok\"]
[[routes.filters]]
path = \"a\"
op = \"regex\"
value = \"x\"
"
  let assert Error(config.ConfigError(messages)) =
    config.parse_with(toml, getenv)
  assert list.any(messages, fn(m) { string.contains(m, "invalid filter") })
}

pub fn invalid_url_and_adapter_are_rejected_test() {
  let bad_url =
    "
[[sources]]
name = \"s\"
type_fixed = \"ping\"
[[destinations]]
name = \"ok\"
url = \"not-a-url\"
"
  let assert Error(config.ConfigError(messages)) =
    config.parse_with(bad_url, getenv)
  assert list.any(messages, fn(m) { string.contains(m, "invalid URL") })

  let unsupported =
    "
[[sources]]
name = \"s\"
type_fixed = \"ping\"
[[destinations]]
name = \"ok\"
type = \"kafka\"
url = \"http://127.0.0.1/x\"
"
  let assert Error(config.ConfigError(mqtt_messages)) =
    config.parse_with(unsupported, getenv)
  assert list.any(mqtt_messages, fn(m) {
    string.contains(m, "unsupported adapter")
  })
}

pub fn missing_env_var_is_rejected_test() {
  let toml =
    "
[[sources]]
name = \"s\"
type_fixed = \"ping\"
hmac_secret_env = \"MISSING_SECRET\"
[[destinations]]
name = \"ok\"
url = \"http://127.0.0.1/x\"
"
  let assert Error(config.ConfigError(messages)) =
    config.parse_with(toml, getenv)
  assert list.any(messages, fn(m) { string.contains(m, "MISSING_SECRET") })
}

pub fn invalid_retry_values_are_rejected_test() {
  let toml =
    "
[delivery]
max_attempts = 0
timeout_ms = -1
[[sources]]
name = \"s\"
type_fixed = \"ping\"
[[destinations]]
name = \"ok\"
url = \"http://127.0.0.1/x\"
"
  let assert Error(config.ConfigError(messages)) =
    config.parse_with(toml, getenv)
  assert list.any(messages, fn(m) { string.contains(m, "max_attempts") })
}

pub fn example_config_requires_env_test() {
  let assert Error(config.ConfigError(messages)) =
    config.load_with("examples/router.toml", fn(_) { Error(Nil) })
  assert list.any(messages, fn(m) { string.contains(m, "environment variable") })
}

pub fn empty_destinations_are_rejected_test() {
  let toml =
    "
[[sources]]
name = \"s\"
type_fixed = \"ping\"
[[destinations]]
name = \"ok\"
url = \"http://127.0.0.1/x\"
[[routes]]
name = \"r\"
source = \"s\"
event = \"ping\"
destinations = []
"
  let assert Error(config.ConfigError(messages)) =
    config.parse_with(toml, getenv)
  assert list.any(messages, fn(m) {
    string.contains(m, "at least one destination")
  })
}

pub fn empty_inline_secret_is_rejected_test() {
  let toml =
    "
[[sources]]
name = \"s\"
type_fixed = \"ping\"
hmac_secret = \"\"
[[destinations]]
name = \"ok\"
url = \"http://127.0.0.1/x\"
[[routes]]
name = \"r\"
source = \"s\"
event = \"ping\"
destinations = [\"ok\"]
"
  let assert Error(config.ConfigError(messages)) =
    config.parse_with(toml, getenv)
  assert list.any(messages, fn(m) { string.contains(m, "empty hmac_secret") })
}

pub fn both_secrets_are_rejected_test() {
  let toml =
    "
[[sources]]
name = \"s\"
type_fixed = \"ping\"
hmac_secret = \"inline\"
hmac_secret_env = \"AUDIT_SECRET\"
[[destinations]]
name = \"ok\"
url = \"http://127.0.0.1/x\"
[[routes]]
name = \"r\"
source = \"s\"
event = \"ping\"
destinations = [\"ok\"]
"
  let assert Error(config.ConfigError(messages)) =
    config.parse_with(toml, getenv)
  assert list.any(messages, fn(m) { string.contains(m, "both hmac_secret") })
}

pub fn empty_env_secret_is_rejected_test() {
  let toml =
    "
[[sources]]
name = \"s\"
type_fixed = \"ping\"
hmac_secret_env = \"EMPTY_SECRET\"
[[destinations]]
name = \"ok\"
url = \"http://127.0.0.1/x\"
[[routes]]
name = \"r\"
source = \"s\"
event = \"ping\"
destinations = [\"ok\"]
"
  let assert Error(config.ConfigError(messages)) =
    config.parse_with(toml, fn(_) { Ok("") })
  assert list.any(messages, fn(m) {
    string.contains(m, "empty environment variable")
  })
}

pub fn slash_source_name_is_rejected_test() {
  let toml =
    "
[[sources]]
name = \"a/b\"
type_fixed = \"ping\"
[[destinations]]
name = \"ok\"
url = \"http://127.0.0.1/x\"
[[routes]]
name = \"r\"
source = \"a/b\"
event = \"ping\"
destinations = [\"ok\"]
"
  let assert Error(config.ConfigError(messages)) =
    config.parse_with(toml, getenv)
  assert list.any(messages, fn(m) { string.contains(m, "must not contain") })
}

pub fn storage_path_loads_without_full_validation_test() {
  // secret 欠落で full load は失敗するが、storage path だけは読める。
  let toml =
    "
[storage]
path = \"/data/router.db\"
[[sources]]
name = \"s\"
type_fixed = \"ping\"
hmac_secret_env = \"MISSING_SECRET\"
"
  let assert Error(_) = config.parse_with(toml, getenv)
  let assert Ok(path) = config.parse_storage_path(toml)
  assert path == "/data/router.db"
}

pub fn empty_route_name_is_rejected_test() {
  let toml =
    "
[[sources]]
name = \"s\"
type_fixed = \"ping\"
[[destinations]]
name = \"ok\"
url = \"http://127.0.0.1/x\"
[[routes]]
name = \"\"
source = \"s\"
event = \"ping\"
destinations = [\"ok\"]
"
  let assert Error(config.ConfigError(messages)) =
    config.parse_with(toml, getenv)
  assert list.any(messages, fn(m) {
    string.contains(m, "route name must not be empty")
  })
}

// --- Task A: hmac_header の空・空白 reject ---

pub fn empty_source_hmac_header_is_rejected_test() {
  let toml =
    "
[[sources]]
name = \"s\"
type_fixed = \"ping\"
hmac_header = \"\"
[[destinations]]
name = \"ok\"
url = \"http://127.0.0.1/x\"
"
  let assert Error(config.ConfigError(messages)) =
    config.parse_with(toml, getenv)
  assert list.any(messages, fn(m) { string.contains(m, "hmac_header") })
}

pub fn blank_source_hmac_header_is_rejected_test() {
  let toml =
    "
[[sources]]
name = \"s\"
type_fixed = \"ping\"
hmac_header = \"   \"
[[destinations]]
name = \"ok\"
url = \"http://127.0.0.1/x\"
"
  let assert Error(config.ConfigError(messages)) =
    config.parse_with(toml, getenv)
  assert list.any(messages, fn(m) { string.contains(m, "hmac_header") })
}

pub fn empty_destination_hmac_header_is_rejected_test() {
  let toml =
    "
[[sources]]
name = \"s\"
type_fixed = \"ping\"
[[destinations]]
name = \"ok\"
url = \"http://127.0.0.1/x\"
hmac_header = \"\"
"
  let assert Error(config.ConfigError(messages)) =
    config.parse_with(toml, getenv)
  assert list.any(messages, fn(m) { string.contains(m, "hmac_header") })
}

pub fn blank_destination_hmac_header_is_rejected_test() {
  let toml =
    "
[[sources]]
name = \"s\"
type_fixed = \"ping\"
[[destinations]]
name = \"ok\"
url = \"http://127.0.0.1/x\"
hmac_header = \"  \"
"
  let assert Error(config.ConfigError(messages)) =
    config.parse_with(toml, getenv)
  assert list.any(messages, fn(m) { string.contains(m, "hmac_header") })
}

// --- Task B: 未知キーは warn のみで失敗しない ---

pub fn unknown_server_key_is_warned_not_rejected_test() {
  let toml =
    "
[server]
host = \"127.0.0.1\"
bogus_server_key = true
[[sources]]
name = \"s\"
type_fixed = \"ping\"
[[destinations]]
name = \"ok\"
url = \"http://127.0.0.1/x\"
"
  let assert Ok(parsed) = config.parse_with(toml, getenv)
  assert list.any(parsed.warnings, fn(w) {
    string.contains(w, "unknown config key in [server]")
    && string.contains(w, "bogus_server_key")
  })
}

pub fn unknown_source_key_is_warned_not_rejected_test() {
  let toml =
    "
[[sources]]
name = \"s\"
type_fixed = \"ping\"
bogus_source_key = 1
[[destinations]]
name = \"ok\"
url = \"http://127.0.0.1/x\"
"
  let assert Ok(parsed) = config.parse_with(toml, getenv)
  assert list.any(parsed.warnings, fn(w) {
    string.contains(w, "unknown config key in source s")
    && string.contains(w, "bogus_source_key")
  })
}

pub fn unknown_destination_key_is_warned_not_rejected_test() {
  let toml =
    "
[[sources]]
name = \"s\"
type_fixed = \"ping\"
[[destinations]]
name = \"ok\"
url = \"http://127.0.0.1/x\"
bogus_dest_key = \"x\"
"
  let assert Ok(parsed) = config.parse_with(toml, getenv)
  assert list.any(parsed.warnings, fn(w) {
    string.contains(w, "unknown config key in destination ok")
    && string.contains(w, "bogus_dest_key")
  })
}

pub fn unknown_filter_key_is_warned_not_rejected_test() {
  let toml =
    "
[[sources]]
name = \"s\"
type_fixed = \"ping\"
[[destinations]]
name = \"ok\"
url = \"http://127.0.0.1/x\"
[[routes]]
name = \"r\"
source = \"s\"
event = \"ping\"
destinations = [\"ok\"]
[[routes.filters]]
path = \"a\"
op = \"eq\"
value = \"x\"
bogus_filter_key = true
"
  let assert Ok(parsed) = config.parse_with(toml, getenv)
  assert list.any(parsed.warnings, fn(w) {
    string.contains(w, "unknown config key in route r filters")
    && string.contains(w, "bogus_filter_key")
  })
}

pub fn unknown_top_level_sections_and_keys_are_warned_test() {
  let toml =
    "
bogus_top = true

[log]
level = \"debug\"

[servr]
port = 8080

[[sources]]
name = \"s\"
type_fixed = \"ping\"
[[destinations]]
name = \"ok\"
url = \"http://127.0.0.1/x\"
"
  let assert Ok(parsed) = config.parse_with(toml, getenv)
  // `[log]` は既知セクションなので未知キー警告を出さない。
  assert !list.any(parsed.warnings, fn(w) {
    string.contains(w, "unknown config key") && string.contains(w, "log")
  })
  assert list.any(parsed.warnings, fn(w) {
    string.contains(w, "unknown config key at top level")
    && string.contains(w, "servr")
  })
  assert list.any(parsed.warnings, fn(w) {
    string.contains(w, "unknown config key at top level")
    && string.contains(w, "bogus_top")
  })
}

// --- [log] 設定 ---

fn minimal_log_toml(log_section: String) -> String {
  "[log]\n" <> log_section <> "\n[storage]\npath = \":memory:\"\n"
}

pub fn log_config_defaults_test() {
  let assert Ok(parsed) =
    config.parse_with("[storage]\npath = \":memory:\"\n", getenv)
  assert parsed.log == config.LogConfig(config.Info, False, 1024)
  assert parsed.log == config.default_log_config()
  assert parsed.warnings == []
}

pub fn log_level_and_async_parse_test() {
  list.each(
    [
      #("debug", config.Debug),
      #("info", config.Info),
      #("warn", config.Warn),
      #("error", config.Error),
    ],
    fn(entry) {
      let toml =
        minimal_log_toml(
          "level = \"" <> entry.0 <> "\"\nasync = true\nqueue_limit = 32",
        )
      let assert Ok(parsed) = config.parse_with(toml, getenv)
      assert parsed.log == config.LogConfig(entry.1, True, 32)
      assert parsed.warnings == []
    },
  )
}

pub fn log_queue_limit_bounds_test() {
  let assert Ok(lower) =
    config.parse_with(minimal_log_toml("queue_limit = 1"), getenv)
  assert lower.log.queue_limit == 1
  let assert Ok(upper) =
    config.parse_with(minimal_log_toml("queue_limit = 65536"), getenv)
  assert upper.log.queue_limit == 65_536
  list.each([0, -1, 65_537], fn(value) {
    let toml = minimal_log_toml("queue_limit = " <> int.to_string(value))
    let assert Error(config.ConfigError(messages)) =
      config.parse_with(toml, getenv)
    assert list.any(messages, fn(message) {
      string.contains(message, "log.queue_limit must be between 1 and 65536")
    })
  })
}

pub fn log_invalid_values_and_types_are_rejected_test() {
  let bad_level = minimal_log_toml("level = \"INFO\"")
  let assert Error(config.ConfigError(level_messages)) =
    config.parse_with(bad_level, getenv)
  assert list.any(level_messages, fn(message) {
    string.contains(message, "log.level must be one of")
    && string.contains(message, "INFO")
  })
  let bad_level_type = minimal_log_toml("level = 1")
  let assert Error(config.ConfigError(type_messages)) =
    config.parse_with(bad_level_type, getenv)
  assert list.any(type_messages, fn(message) {
    string.contains(message, "log.level must be")
  })
  let bad_async = minimal_log_toml("async = \"yes\"")
  let assert Error(config.ConfigError(async_messages)) =
    config.parse_with(bad_async, getenv)
  assert list.any(async_messages, fn(message) {
    string.contains(message, "log.async must be")
  })
  let bad_queue_type = minimal_log_toml("queue_limit = \"16\"")
  let assert Error(config.ConfigError(queue_messages)) =
    config.parse_with(bad_queue_type, getenv)
  assert list.any(queue_messages, fn(message) {
    string.contains(message, "log.queue_limit must be")
  })
  let unknown_key = minimal_log_toml("level = \"debug\"\nbogus = 1")
  let assert Ok(parsed) = config.parse_with(unknown_key, getenv)
  assert list.any(parsed.warnings, fn(warning) {
    string.contains(warning, "unknown config key in [log]: bogus")
  })
}

pub fn partial_loaders_ignore_log_section_test() {
  let bad_log =
    "\n[log]\nlevel = \"verbose\"\nasync = \"yes\"\nqueue_limit = 0\n"
  let text = valid <> bad_log
  // replay / retention / storage path の部分ローダーは [log] を解釈しない。
  let assert Ok(replay) = config.parse_replay(text)
  assert list.length(replay.routes) == 2
  let assert Ok(#(storage_path, retention)) = config.parse_retention(text)
  assert storage_path == ":memory:"
  assert retention == storage.Retention(0, 0, 0)
  let assert Ok(path) = config.parse_storage_path(text)
  assert path == ":memory:"
  // 完全な config としては [log] の不正値をまとめて拒否する。
  let assert Error(config.ConfigError(messages)) =
    config.parse_with(text, getenv)
  assert list.any(messages, fn(message) {
    string.contains(message, "log.level must be one of")
  })
  assert list.any(messages, fn(message) {
    string.contains(message, "log.async must be")
  })
  assert list.any(messages, fn(message) {
    string.contains(message, "log.queue_limit must be between 1 and 65536")
  })
}

// --- Task C: sources.path の検証 ---

pub fn source_path_default_is_events_name_test() {
  let toml =
    "
[[sources]]
name = \"no-path\"
type_fixed = \"ping\"
[[destinations]]
name = \"ok\"
url = \"http://127.0.0.1/x\"
"
  let assert Ok(parsed) = config.parse_with(toml, getenv)
  let assert Ok(src) = config.find_source(parsed, "no-path")
  assert src.path == "/events/no-path"
}

pub fn source_path_must_start_with_slash_test() {
  let toml =
    "
[[sources]]
name = \"s\"
type_fixed = \"ping\"
path = \"hooks/gh\"
[[destinations]]
name = \"ok\"
url = \"http://127.0.0.1/x\"
"
  let assert Error(config.ConfigError(messages)) =
    config.parse_with(toml, getenv)
  assert list.any(messages, fn(m) { string.contains(m, "must start with '/'") })
}

pub fn source_path_must_not_be_root_test() {
  let toml =
    "
[[sources]]
name = \"s\"
type_fixed = \"ping\"
path = \"/\"
[[destinations]]
name = \"ok\"
url = \"http://127.0.0.1/x\"
"
  let assert Error(config.ConfigError(messages)) =
    config.parse_with(toml, getenv)
  assert list.any(messages, fn(m) { string.contains(m, "must not be '/'") })
}

pub fn source_path_forbids_query_fragment_whitespace_test() {
  let bad = fn(path: String) -> Bool {
    let toml = "
[[sources]]
name = \"s\"
type_fixed = \"ping\"
path = \"" <> path <> "\"
[[destinations]]
name = \"ok\"
url = \"http://127.0.0.1/x\"
"
    let assert Error(config.ConfigError(messages)) =
      config.parse_with(toml, getenv)
    list.any(messages, fn(m) {
      string.contains(m, "must not contain '?', '#' or whitespace")
    })
  }
  assert bad("/hooks?x=1")
  assert bad("/hooks#frag")
  assert bad("/hooks with space")
}

pub fn duplicate_source_path_is_rejected_test() {
  let toml =
    "
[[sources]]
name = \"a\"
type_fixed = \"ping\"
path = \"/same\"
[[sources]]
name = \"b\"
type_fixed = \"pong\"
path = \"/same\"
[[destinations]]
name = \"ok\"
url = \"http://127.0.0.1/x\"
"
  let assert Error(config.ConfigError(messages)) =
    config.parse_with(toml, getenv)
  assert list.any(messages, fn(m) {
    string.contains(m, "duplicate source path")
  })
}

pub fn default_path_colliding_with_custom_path_is_rejected_test() {
  // b の既定パス /events/b と、a の明示 /events/b が衝突する
  let toml =
    "
[[sources]]
name = \"b\"
type_fixed = \"ping\"
[[sources]]
name = \"a\"
type_fixed = \"pong\"
path = \"/events/b\"
[[destinations]]
name = \"ok\"
url = \"http://127.0.0.1/x\"
"
  let assert Error(config.ConfigError(messages)) =
    config.parse_with(toml, getenv)
  assert list.any(messages, fn(m) {
    string.contains(m, "duplicate source path")
  })
}

pub fn source_path_must_not_collide_with_reserved_test() {
  let paths = ["/health", "/ready", "/metrics"]
  assert list.all(paths, fn(path) {
    let toml = "
[[sources]]
name = \"s\"
type_fixed = \"ping\"
path = \"" <> path <> "\"
[[destinations]]
name = \"ok\"
url = \"http://127.0.0.1/x\"
"
    let assert Error(config.ConfigError(messages)) =
      config.parse_with(toml, getenv)
    list.any(messages, fn(m) { string.contains(m, "reserved ingress endpoint") })
  })
}

// --- Task #36: grouped condition(routes.condition) ---

/// ルートの参照元が揃った最小 TOML の雛形。body に route 本体以降を足す。
fn condition_toml(body: String) -> String {
  "
[[sources]]
name = \"github\"
type_fixed = \"ping\"
[[destinations]]
name = \"out\"
url = \"http://127.0.0.1/x\"
" <> body
}

pub fn grouped_condition_decodes_test() {
  let toml =
    condition_toml(
      "
[[routes]]
name = \"critical\"
source = \"github\"
event = \"*\"
destinations = [\"out\"]

[routes.condition]
op = \"any\"
filters = [
  { op = \"all\", filters = [
    { path = \"severity\", op = \"eq\", value = \"critical\" },
    { path = \"retries\", op = \"gte\", value = 3 },
    { path = \"metadata.x-region\", op = \"eq\", value = \"jp\" },
  ] },
  { path = \"source\", op = \"exists\" },
  { path = \"nope\", op = \"not_exists\" },
]
",
    )
  let assert Ok(parsed) = config.parse_with(toml, getenv)
  // 既知キーのみの構成では警告が出ないこと(condition / 各ノードのキー)
  assert parsed.warnings == []
  let assert Ok(route) =
    list.find(parsed.routes, fn(route) { route.name == "critical" })
  assert route.filters == []
  let expected =
    filter.Condition(op: filter.Any, children: [
      filter.Group(
        filter.Condition(op: filter.All, children: [
          filter.Leaf(filter.Filter(
            path: "severity",
            op: filter.Eq,
            value: event.String("critical"),
          )),
          filter.Leaf(filter.Filter(
            path: "retries",
            op: filter.Gte,
            value: event.Int(3),
          )),
          filter.Leaf(filter.Filter(
            path: "metadata.x-region",
            op: filter.Eq,
            value: event.String("jp"),
          )),
        ]),
      ),
      // exists / not_exists は value 省略可(従来の filter と同じ規則)
      filter.Leaf(filter.Filter(
        path: "source",
        op: filter.Exists,
        value: event.Null,
      )),
      filter.Leaf(filter.Filter(
        path: "nope",
        op: filter.NotExists,
        value: event.Null,
      )),
    ])
  assert route.condition == Some(expected)
}

pub fn filters_and_condition_are_mutually_exclusive_test() {
  let toml =
    condition_toml(
      "
[[routes]]
name = \"r\"
source = \"github\"
event = \"*\"
destinations = [\"out\"]

[[routes.filters]]
path = \"a\"
op = \"eq\"
value = \"x\"

[routes.condition]
op = \"all\"
filters = [
  { path = \"b\", op = \"eq\", value = \"y\" },
]
",
    )
  let assert Error(config.ConfigError(messages)) =
    config.parse_with(toml, getenv)
  assert list.any(messages, fn(m) {
    string.contains(m, "sets both filters and condition")
  })
}

pub fn condition_group_depth_limit_is_enforced_test() {
  // root(1 段)+ 4 段まで OK。5 段目でエラー。
  let valid =
    condition_toml(
      "
[[routes]]
name = \"deep-ok\"
source = \"github\"
event = \"*\"
destinations = [\"out\"]

[routes.condition]
op = \"all\"
filters = [
  { op = \"all\", filters = [
    { op = \"all\", filters = [
      { op = \"all\", filters = [
        { path = \"a\", op = \"eq\", value = \"x\" },
      ] },
    ] },
  ] },
]
",
    )
  let assert Ok(_) = config.parse_with(valid, getenv)

  let too_deep =
    condition_toml(
      "
[[routes]]
name = \"too-deep\"
source = \"github\"
event = \"*\"
destinations = [\"out\"]

[routes.condition]
op = \"all\"
filters = [
  { op = \"all\", filters = [
    { op = \"all\", filters = [
      { op = \"all\", filters = [
        { op = \"all\", filters = [
          { path = \"a\", op = \"eq\", value = \"x\" },
        ] },
      ] },
    ] },
  ] },
]
",
    )
  let assert Error(config.ConfigError(messages)) =
    config.parse_with(too_deep, getenv)
  assert list.any(messages, fn(m) {
    string.contains(m, "maximum condition nesting depth")
  })
}

pub fn empty_condition_group_is_rejected_test() {
  let toml =
    condition_toml(
      "
[[routes]]
name = \"r\"
source = \"github\"
event = \"*\"
destinations = [\"out\"]

[routes.condition]
op = \"any\"
filters = []
",
    )
  let assert Error(config.ConfigError(messages)) =
    config.parse_with(toml, getenv)
  assert list.any(messages, fn(m) { string.contains(m, "must not be empty") })
}

pub fn unknown_condition_group_op_is_rejected_test() {
  let toml =
    condition_toml(
      "
[[routes]]
name = \"r\"
source = \"github\"
event = \"*\"
destinations = [\"out\"]

[routes.condition]
op = \"xor\"
filters = [
  { path = \"a\", op = \"eq\", value = \"x\" },
]
",
    )
  let assert Error(config.ConfigError(messages)) =
    config.parse_with(toml, getenv)
  assert list.any(messages, fn(m) {
    string.contains(m, "invalid condition operator")
  })
}

pub fn condition_leaf_requires_value_unless_exists_test() {
  let missing =
    condition_toml(
      "
[[routes]]
name = \"r\"
source = \"github\"
event = \"*\"
destinations = [\"out\"]

[routes.condition]
op = \"all\"
filters = [
  { path = \"a\", op = \"eq\" },
]
",
    )
  let assert Error(config.ConfigError(messages)) =
    config.parse_with(missing, getenv)
  assert list.any(messages, fn(m) { string.contains(m, "requires value") })
}

pub fn unknown_condition_key_is_warned_not_rejected_test() {
  let toml =
    condition_toml(
      "
[[routes]]
name = \"r\"
source = \"github\"
event = \"*\"
destinations = [\"out\"]

[routes.condition]
op = \"any\"
bogus_group_key = true
filters = [
  { path = \"a\", op = \"eq\", value = \"x\", bogus_leaf_key = 1 },
]
",
    )
  let assert Ok(parsed) = config.parse_with(toml, getenv)
  assert list.any(parsed.warnings, fn(w) {
    string.contains(w, "unknown config key in route r condition")
    && string.contains(w, "bogus_group_key")
  })
  assert list.any(parsed.warnings, fn(w) {
    string.contains(w, "unknown config key in route r condition filters[1]")
    && string.contains(w, "bogus_leaf_key")
  })
}

// --- Bearer Token 認証 (#38): auth_bearer / auth_bearer_env ---

/// source / destination どちらかに `body` の行を足した最小 TOML を作る。
/// `body` は行末改行を含む既知キー行の塊。destination の場合は url の後に足す。
fn bearer_toml(kind: String, body: String) -> String {
  case kind {
    "source" -> "
[[sources]]
name = \"s\"
type_fixed = \"ping\"
" <> body <> "
[[destinations]]
name = \"ok\"
url = \"http://127.0.0.1/x\"
"
    _ -> "
[[sources]]
name = \"s\"
type_fixed = \"ping\"
[[destinations]]
name = \"ok\"
url = \"http://127.0.0.1/x\"
" <> body <> "
"
  }
}

pub fn source_bearer_inline_decodes_test() {
  let toml = bearer_toml("source", "auth_bearer = \"tok-123\"\n")
  let assert Ok(parsed) = config.parse_with(toml, getenv)
  let assert Ok(src) = config.find_source(parsed, "s")
  assert src.bearer_token == Some("tok-123")
  assert src.hmac_secret == None
}

pub fn source_bearer_env_decodes_test() {
  let toml =
    bearer_toml("source", "auth_bearer_env = \"SOURCE_BEARER_TOKEN\"\n")
  let assert Ok(parsed) = config.parse_with(toml, getenv)
  let assert Ok(src) = config.find_source(parsed, "s")
  assert src.bearer_token == Some("src-token")
}

pub fn source_bearer_and_hmac_coexist_test() {
  // HMAC と Bearer は同じ Source に併設でき、両方保持される (#38 AND 前提)。
  let toml =
    bearer_toml(
      "source",
      "hmac_secret = \"hmac-1\"\nauth_bearer_env = \"SOURCE_BEARER_TOKEN\"\n",
    )
  let assert Ok(parsed) = config.parse_with(toml, getenv)
  let assert Ok(src) = config.find_source(parsed, "s")
  assert src.hmac_secret == Some("hmac-1")
  assert src.bearer_token == Some("src-token")
}

pub fn destination_bearer_decodes_test() {
  let inline = bearer_toml("destination", "auth_bearer = \"tok-inline\"\n")
  let assert Ok(parsed) = config.parse_with(inline, getenv)
  let assert Ok(config.HttpDestination(bearer_token: Some("tok-inline"), ..)) =
    config.find_destination(parsed, "ok")

  let envd =
    bearer_toml("destination", "auth_bearer_env = \"DEST_BEARER_TOKEN\"\n")
  let assert Ok(parsed) = config.parse_with(envd, getenv)
  let assert Ok(config.HttpDestination(bearer_token: Some("dst-token"), ..)) =
    config.find_destination(parsed, "ok")
}

pub fn both_bearer_forms_are_rejected_test() {
  // source / destination とも inline と env 参照の併設を拒否する。
  assert list.all(["source", "destination"], fn(kind) {
    let toml =
      bearer_toml(
        kind,
        "auth_bearer = \"inline\"\nauth_bearer_env = \"DEST_BEARER_TOKEN\"\n",
      )
    let assert Error(config.ConfigError(messages)) =
      config.parse_with(toml, getenv)
    list.any(messages, fn(m) {
      string.contains(m, "both auth_bearer")
      && string.contains(m, "auth_bearer_env")
    })
  })
}

pub fn empty_inline_bearer_is_rejected_test() {
  assert list.all(["source", "destination"], fn(kind) {
    let toml = bearer_toml(kind, "auth_bearer = \"\"\n")
    let assert Error(config.ConfigError(messages)) =
      config.parse_with(toml, getenv)
    list.any(messages, fn(m) { string.contains(m, "empty auth_bearer") })
  })
}

pub fn blank_inline_bearer_is_rejected_test() {
  assert list.all(["source", "destination"], fn(kind) {
    let toml = bearer_toml(kind, "auth_bearer = \"   \"\n")
    let assert Error(config.ConfigError(messages)) =
      config.parse_with(toml, getenv)
    list.any(messages, fn(m) { string.contains(m, "empty auth_bearer") })
  })
}

pub fn empty_bearer_env_value_is_rejected_test() {
  assert list.all(["source", "destination"], fn(kind) {
    let toml = bearer_toml(kind, "auth_bearer_env = \"EMPTY_BEARER\"\n")
    let assert Error(config.ConfigError(messages)) =
      config.parse_with(toml, fn(_) { Ok("  ") })
    list.any(messages, fn(m) {
      string.contains(m, "empty environment variable")
    })
  })
}

pub fn missing_bearer_env_is_rejected_test() {
  assert list.all(["source", "destination"], fn(kind) {
    let toml = bearer_toml(kind, "auth_bearer_env = \"NO_SUCH_BEARER_TOKEN\"\n")
    let assert Error(config.ConfigError(messages)) =
      config.parse_with(toml, getenv)
    // エラーは変数名を出すが、値は一切出さない。
    list.any(messages, fn(m) {
      string.contains(m, "NO_SUCH_BEARER_TOKEN")
      && string.contains(m, "references missing environment variable")
    })
  })
}

pub fn bearer_keys_are_known_and_do_not_warn_test() {
  // auth_bearer / auth_bearer_env は既知キー: 警告も出さず、値も保持する。
  let toml =
    "
[[sources]]
name = \"tok\"
type_fixed = \"ping\"
auth_bearer_env = \"SOURCE_BEARER_TOKEN\"

[[destinations]]
name = \"out\"
url = \"http://127.0.0.1/x\"
auth_bearer = \"dst-inline\"
"
  let assert Ok(parsed) = config.parse_with(toml, getenv)
  assert parsed.warnings == []
  let assert Ok(src) = config.find_source(parsed, "tok")
  assert src.bearer_token == Some("src-token")
}

// --- #79: Bearer Token の値検証・Authorization 重複拒否 ---

const leak_marker = "LEAKMARK"

/// Source / Destination × inline で、前後空白・内部空白・タブ・CRLF・
/// 制御文字を含む auth_bearer が拒否されること。
pub fn invalid_inline_bearer_values_are_rejected_test() {
  // TOML basic string としての literal と、検証対象の値。
  let cases = [
    #("\"  LEAKMARK\"", "  LEAKMARK"),
    // 先頭空白
    #("\"LEAKMARK  \"", "LEAKMARK  "),
    // 末尾空白
    #("\"LEAK MARK\"", "LEAK MARK"),
    // 内部空白
    #("\"LEAK\\tMARK\"", "LEAK\tMARK"),
    // タブ
    #("\"LEAK\\r\\nMARK\"", "LEAK\r\nMARK"),
    // CRLF
    #("\"LEAK\\u0001MARK\"", "LEAK\u{0001}MARK"),
    // 制御文字
  ]
  list.each(["source", "destination"], fn(kind) {
    list.each(cases, fn(pair) {
      let #(toml_value, raw) = pair
      let toml = bearer_toml(kind, "auth_bearer = " <> toml_value <> "\n")
      let assert Error(config.ConfigError(messages)) =
        config.parse_with(toml, getenv)
      assert list.any(messages, fn(m) {
        string.contains(m, "auth_bearer") && string.contains(m, "invalid")
      })
      assert list.all(messages, fn(m) { !string.contains(m, raw) })
      assert list.all(messages, fn(m) { !string.contains(m, leak_marker) })
    })
  })
}

/// Source / Destination × env で、同じ不正値が拒否され、エラーに値も
/// 環境変数名以外の秘密も出ないこと。
pub fn invalid_env_bearer_values_are_rejected_test() {
  let cases = [
    "  LEAKMARK",
    "LEAKMARK  ",
    "LEAK MARK",
    "LEAK\tMARK",
    "LEAK\r\nMARK",
    "LEAK\u{0001}MARK",
  ]
  list.each(["source", "destination"], fn(kind) {
    list.each(cases, fn(value) {
      let toml = bearer_toml(kind, "auth_bearer_env = \"LEAK_TOKEN\"\n")
      let assert Error(config.ConfigError(messages)) =
        config.parse_with(toml, fn(_) { Ok(value) })
      assert list.any(messages, fn(m) {
        string.contains(m, "auth_bearer")
        && string.contains(m, "invalid")
        && string.contains(m, "LEAK_TOKEN")
      })
      assert list.all(messages, fn(m) { !string.contains(m, value) })
      assert list.all(messages, fn(m) { !string.contains(m, leak_marker) })
    })
  })
}

/// RFC 6750 b64token の形態 (`=` padding は末尾のみ) を検証する。
pub fn invalid_b64token_shapes_are_rejected_test() {
  let invalid = ["=", "==", "=abc", "abc=d"]
  list.each(["source", "destination"], fn(kind) {
    list.each(invalid, fn(token) {
      let toml = bearer_toml(kind, "auth_bearer = \"" <> token <> "\"\n")
      let assert Error(config.ConfigError(messages)) =
        config.parse_with(toml, getenv)
      assert list.any(messages, fn(m) {
        string.contains(m, "invalid auth_bearer")
      })
    })
  })
}

/// b64token で許される全文字種と `=` padding は受理される。
pub fn valid_b64token_values_are_accepted_test() {
  let valid_tokens = [
    "tok-123",
    "abc.DEF_123~+/",
    "dG9rZW4=",
    "a===",
  ]
  list.each(["source", "destination"], fn(kind) {
    list.each(valid_tokens, fn(token) {
      let toml = bearer_toml(kind, "auth_bearer = \"" <> token <> "\"\n")
      let assert Ok(parsed) = config.parse_with(toml, getenv)
      case kind {
        "source" -> {
          let assert Ok(src) = config.find_source(parsed, "s")
          assert src.bearer_token == Some(token)
        }
        _ -> {
          let assert Ok(config.HttpDestination(bearer_token:, ..)) =
            config.find_destination(parsed, "ok")
          assert bearer_token == Some(token)
        }
      }
    })
  })
}

/// Destination で hmac_header = Authorization と Bearer を併用すると
/// Authorization が重複するため設定エラー。Bearer が無ければ許可。
pub fn destination_authorization_hmac_header_with_bearer_is_rejected_test() {
  let toml =
    "
[[sources]]
name = \"s\"
type_fixed = \"ping\"
[[destinations]]
name = \"out\"
url = \"http://127.0.0.1/x\"
hmac_secret = \"hmac-secret\"
hmac_header = \"Authorization\"
auth_bearer = \"tok-secret\"
"
  let assert Error(config.ConfigError(messages)) =
    config.parse_with(toml, getenv)
  assert list.any(messages, fn(m) {
    string.contains(m, "destination out")
    && string.contains(m, "hmac_header")
    && string.contains(m, "Authorization")
  })
  assert list.all(messages, fn(m) {
    !string.contains(m, "tok-secret") && !string.contains(m, "hmac-secret")
  })

  // ヘッダ名の大小文字を無視して検出する。
  let lower =
    string.replace(
      toml,
      "hmac_header = \"Authorization\"",
      "hmac_header = \"authorization\"",
    )
  let assert Error(config.ConfigError(_)) = config.parse_with(lower, getenv)

  // env 形式の Bearer でも同様に拒否する。
  let env_bearer =
    string.replace(
      toml,
      "auth_bearer = \"tok-secret\"",
      "auth_bearer_env = \"DEST_BEARER_TOKEN\"",
    )
  let assert Error(config.ConfigError(_)) =
    config.parse_with(env_bearer, getenv)

  // Bearer を併用しなければ Authorization を HMAC ヘッダに使える。
  let no_bearer = string.replace(toml, "auth_bearer = \"tok-secret\"\n", "")
  let assert Ok(_) = config.parse_with(no_bearer, getenv)
}

// --- #30: [retention] ---

/// source / destination が揃った最小 TOML の雛形。body に設定を足す。
fn retention_toml(body: String) -> String {
  "
[[sources]]
name = \"s\"
type_fixed = \"ping\"
[[destinations]]
name = \"ok\"
url = \"http://127.0.0.1/x\"
" <> body
}

pub fn retention_parses_and_defaults_to_keep_forever_test() {
  // セクション未設定なら全 0(無期限保持)
  let assert Ok(parsed) = config.parse_with(valid, getenv)
  assert parsed.retention
    == storage.Retention(succeeded_days: 0, dead_letter_days: 0, events_days: 0)

  // 明示設定はそのまま読まれる
  let toml =
    retention_toml(
      "
[retention]
succeeded_days = 7
dead_letter_days = 90
events_days = 30
",
    )
  let assert Ok(parsed2) = config.parse_with(toml, getenv)
  assert parsed2.retention
    == storage.Retention(
      succeeded_days: 7,
      dead_letter_days: 90,
      events_days: 30,
    )
  // 既知キーのみなので警告なし
  assert parsed2.warnings == []
}

pub fn retention_zero_is_keep_forever_test() {
  let toml =
    retention_toml(
      "
[retention]
succeeded_days = 0
dead_letter_days = 0
events_days = 0
",
    )
  let assert Ok(parsed) = config.parse_with(toml, getenv)
  assert parsed.retention
    == storage.Retention(succeeded_days: 0, dead_letter_days: 0, events_days: 0)
}

pub fn negative_retention_days_are_rejected_test() {
  let keys = ["succeeded_days", "dead_letter_days", "events_days"]
  assert list.all(keys, fn(key) {
    let toml = retention_toml("
[retention]
" <> key <> " = -1
")
    let assert Error(config.ConfigError(messages)) =
      config.parse_with(toml, getenv)
    list.any(messages, fn(m) {
      string.contains(m, "retention." <> key) && string.contains(m, ">= 0")
    })
  })
}

pub fn non_integer_retention_days_are_rejected_test() {
  let toml =
    retention_toml(
      "
[retention]
succeeded_days = \"seven\"
",
    )
  let assert Error(config.ConfigError(messages)) =
    config.parse_with(toml, getenv)
  assert list.any(messages, fn(m) {
    string.contains(m, "retention.succeeded_days")
  })
}

pub fn unknown_retention_key_is_warned_not_rejected_test() {
  let toml =
    retention_toml(
      "
[retention]
succeeded_days = 7
bogus_retention_key = true
",
    )
  let assert Ok(parsed) = config.parse_with(toml, getenv)
  assert parsed.retention.succeeded_days == 7
  assert list.any(parsed.warnings, fn(w) {
    string.contains(w, "unknown config key in [retention]")
    && string.contains(w, "bogus_retention_key")
  })
}

/// `load_retention` は secret 検証エラーの設定でも `[storage] path` と
/// `[retention]` を読める(prune 用)。
pub fn load_retention_reads_storage_and_retention_without_secrets_test() {
  let toml =
    "
[storage]
path = \"/data/router.db\"
[retention]
succeeded_days = 3
dead_letter_days = 5
events_days = 7
[[sources]]
name = \"s\"
type_fixed = \"ping\"
hmac_secret_env = \"MISSING_SECRET\"
"
  // full load は secret 欠落で失敗する
  let assert Error(_) = config.parse_with(toml, getenv)
  let assert Ok(#(path, retention)) = config.parse_retention(toml)
  assert path == "/data/router.db"
  assert retention
    == storage.Retention(succeeded_days: 3, dead_letter_days: 5, events_days: 7)
}

pub fn load_retention_defaults_when_section_absent_test() {
  let toml =
    "
[storage]
path = \"/data/router.db\"
"
  let assert Ok(#(path, retention)) = config.parse_retention(toml)
  assert path == "/data/router.db"
  assert retention
    == storage.Retention(succeeded_days: 0, dead_letter_days: 0, events_days: 0)
}

pub fn load_retention_rejects_negative_and_invalid_toml_test() {
  let negative =
    "
[retention]
events_days = -3
"
  let assert Error(config.ConfigError(messages)) =
    config.parse_retention(negative)
  assert list.any(messages, fn(m) {
    string.contains(m, "retention.events_days")
  })

  let assert Error(_) = config.parse_retention("not toml [")
}

pub fn load_retention_ignores_unknown_retention_keys_test() {
  let toml =
    "
[retention]
succeeded_days = 1
future_option = true
"
  let assert Ok(#(_path, retention)) = config.parse_retention(toml)
  assert retention.succeeded_days == 1
}

// --- #35: [routes.transform] ---

fn transform_toml(body: String) -> String {
  "
[[sources]]
name = \"shop\"
type_fixed = \"order.created\"

[[destinations]]
name = \"erp\"
url = \"http://127.0.0.1:9000/events\"

[[routes]]
name = \"order\"
source = \"shop\"
event = \"order.created\"
destinations = [\"erp\"]

" <> body
}

pub fn transform_decodes_all_operations_without_warnings_test() {
  let toml =
    transform_toml(
      "
[routes.transform]
rename.\"orderNo\" = \"order_id\"
map.\"customer.email\" = \"contact.email\"
select = [\"orderNo\", \"customer\"]
drop = [\"internal.debug\"]
set.\"channel\" = \"erp\"
set.\"priority\" = 1
set.\"ratio\" = 1.5
set.\"enabled\" = true
set.\"tags\" = [\"a\", \"b\"]
set.\"extra\" = { flag = true, nested = { n = 2 } }
type = \"order.synced\"
",
    )
  let assert Ok(parsed) = config.parse_with(toml, getenv)
  let assert [route] = parsed.routes
  let assert Some(rule) = route.transform
  assert rule.rename == [#("orderNo", "order_id")]
  assert rule.map == [#("customer.email", "contact.email")]
  assert rule.select == Some(["orderNo", "customer"])
  assert rule.drop == ["internal.debug"]
  assert rule.event_type == Some("order.synced")
  let assert Ok(#("channel", channel)) =
    list.find(rule.set, fn(entry) { entry.0 == "channel" })
  assert channel == event.String("erp")
  let assert Ok(#("priority", priority)) =
    list.find(rule.set, fn(entry) { entry.0 == "priority" })
  assert priority == event.Int(1)
  let assert Ok(#("ratio", ratio)) =
    list.find(rule.set, fn(entry) { entry.0 == "ratio" })
  assert ratio == event.Float(1.5)
  let assert Ok(#("enabled", enabled)) =
    list.find(rule.set, fn(entry) { entry.0 == "enabled" })
  assert enabled == event.Bool(True)
  let assert Ok(#("tags", tags)) =
    list.find(rule.set, fn(entry) { entry.0 == "tags" })
  assert tags == event.Array([event.String("a"), event.String("b")])
  let assert Ok(#("extra", extra)) =
    list.find(rule.set, fn(entry) { entry.0 == "extra" })
  assert event.equal(
    extra,
    event.Object(
      dict.from_list([
        #("flag", event.Bool(True)),
        #("nested", event.Object(dict.from_list([#("n", event.Int(2))]))),
      ]),
    ),
  )
  assert parsed.warnings == []
}

pub fn transform_unknown_key_is_error_test() {
  let toml =
    transform_toml(
      "
[routes.transform]
bogus = 1
",
    )
  let assert Error(config.ConfigError(messages)) =
    config.parse_with(toml, getenv)
  assert list.any(messages, fn(message) {
    string.contains(message, "route order transform: unknown key bogus")
  })
}

pub fn transform_bad_types_are_rejected_test() {
  let cases = [
    #("map = \"x\"\n", "route order transform: map must be a table"),
    #("map.\"a\" = 1\n", "route order transform: map.\"a\" must be a string"),
    #(
      "rename.\"a\" = true\n",
      "route order transform: rename.\"a\" must be a string",
    ),
    #(
      "drop = \"a\"\n",
      "route order transform: drop must be an array of strings",
    ),
    #(
      "select = 1\n",
      "route order transform: select must be an array of strings",
    ),
    #("set = \"x\"\n", "route order transform: set must be a table"),
    #(
      "set.\"when\" = 2026-01-01\n",
      "route order transform: set.when has an unsupported value type",
    ),
    #("type = 1\n", "route order transform: type must be a string"),
  ]
  list.each(cases, fn(entry) {
    let toml = transform_toml("[routes.transform]\n" <> entry.0)
    let assert Error(config.ConfigError(messages)) =
      config.parse_with(toml, getenv)
    assert list.any(messages, fn(message) { string.contains(message, entry.1) })
  })

  let not_table = transform_toml("transform = \"x\"\n")
  let assert Error(config.ConfigError(messages)) =
    config.parse_with(not_table, getenv)
  assert list.any(messages, fn(message) {
    string.contains(message, "route order transform must be a table")
  })
}

pub fn transform_invalid_paths_and_conflicts_are_rejected_test() {
  let invalid_path =
    transform_toml(
      "
[routes.transform]
rename.\"a..b\" = \"c\"
",
    )
  let assert Error(config.ConfigError(messages)) =
    config.parse_with(invalid_path, getenv)
  assert list.any(messages, fn(message) {
    string.contains(message, "is not a valid dotted path")
  })

  let conflict =
    transform_toml(
      "
[routes.transform]
rename.\"orderNo\" = \"x\"
map.\"customer.id\" = \"x\"
",
    )
  let assert Error(config.ConfigError(messages)) =
    config.parse_with(conflict, getenv)
  assert list.any(messages, fn(message) {
    string.contains(message, "conflicting write targets \"x\"")
  })

  let source_conflict =
    transform_toml(
      "
[routes.transform]
rename.\"a\" = \"a.b\"
",
    )
  let assert Error(config.ConfigError(messages)) =
    config.parse_with(source_conflict, getenv)
  assert list.any(messages, fn(message) {
    string.contains(message, "conflicts with source \"a\"")
  })

  let bad_type =
    transform_toml(
      "
[routes.transform]
type = \"*\"
",
    )
  let assert Error(config.ConfigError(messages)) =
    config.parse_with(bad_type, getenv)
  assert list.any(messages, fn(message) {
    string.contains(message, "type must not be \"*\"")
  })
}

pub fn replay_config_decodes_and_validates_transform_test() {
  let toml =
    transform_toml(
      "
[routes.transform]
rename.\"orderNo\" = \"order_id\"
",
    )
  let assert Ok(replay_cfg) = config.parse_replay(toml)
  let assert [route] = replay_cfg.routes
  assert route.transform
    == Some(transform.Transform(
      rename: [#("orderNo", "order_id")],
      map: [],
      select: None,
      drop: [],
      set: [],
      event_type: None,
    ))

  let invalid =
    transform_toml(
      "
[routes.transform]
drop = [\"a..b\"]
",
    )
  let assert Error(config.ConfigError(messages)) = config.parse_replay(invalid)
  assert list.any(messages, fn(message) {
    string.contains(message, "is not a valid dotted path")
  })
}

pub fn immutable_changes_allows_reloadable_fields_test() {
  let assert Ok(base) = config.parse_with(valid, getenv)
  assert config.immutable_changes(base, base) == []

  let reloadable =
    valid
    |> string.replace("port = 8080", "port = 8080\nmax_body_bytes = 2048")
    |> string.replace(
      "url = \"http://127.0.0.1:9091/events\"",
      "url = \"http://127.0.0.1:9092/events\"",
    )
    |> string.replace("max_attempts = 4", "max_attempts = 6")
  let assert Ok(next) = config.parse_with(reloadable, getenv)
  assert config.immutable_changes(base, next) == []
  assert next.server.max_body_bytes == 2048
  assert next.delivery.max_attempts == 6
}

pub fn immutable_changes_rejects_server_and_storage_test() {
  let assert Ok(base) = config.parse_with(valid, getenv)

  let host_toml =
    string.replace(valid, "host = \"127.0.0.1\"", "host = \"0.0.0.0\"")
  let assert Ok(host_changed) = config.parse_with(host_toml, getenv)
  let host_messages = config.immutable_changes(base, host_changed)
  assert list.any(host_messages, fn(message) {
    string.contains(message, "server.host")
  })

  let port_toml = string.replace(valid, "port = 8080", "port = 8081")
  let assert Ok(port_changed) = config.parse_with(port_toml, getenv)
  let port_messages = config.immutable_changes(base, port_changed)
  assert list.any(port_messages, fn(message) {
    string.contains(message, "server.port")
  })

  let storage_toml =
    string.replace(valid, "path = \":memory:\"", "path = \"./other.db\"")
  let assert Ok(storage_changed) = config.parse_with(storage_toml, getenv)
  let storage_messages = config.immutable_changes(base, storage_changed)
  assert list.any(storage_messages, fn(message) {
    string.contains(message, "storage.path")
  })
}

pub fn source_blank_type_selectors_are_rejected_test() {
  let cases = [
    #("type_from_header = \"\"", "type_from_header"),
    #("type_from_header = \"   \"", "type_from_header"),
    #("type_from_json = \"\"", "type_from_json"),
    #("type_from_json = \"   \"", "type_from_json"),
    #("type_fixed = \"\"", "type_fixed"),
    #("type_fixed = \"   \"", "type_fixed"),
  ]
  list.each(cases, fn(entry) {
    let toml = "
[[sources]]
name = \"s\"
" <> entry.0 <> "
[[destinations]]
name = \"ok\"
url = \"http://127.0.0.1/x\"
[[routes]]
name = \"r\"
source = \"s\"
event = \"ping\"
destinations = [\"ok\"]
"
    let assert Error(config.ConfigError(messages)) =
      config.parse_with(toml, getenv)
    assert list.any(messages, fn(message) {
      string.contains(message, entry.1)
      && string.contains(message, "must not be blank")
    })
  })
}

pub fn source_type_from_json_rejects_invalid_dotted_path_test() {
  let toml =
    "
[[sources]]
name = \"s\"
type_from_json = \"a..b\"
[[destinations]]
name = \"ok\"
url = \"http://127.0.0.1/x\"
[[routes]]
name = \"r\"
source = \"s\"
event = \"ping\"
destinations = [\"ok\"]
"
  let assert Error(config.ConfigError(messages)) =
    config.parse_with(toml, getenv)
  assert list.any(messages, fn(message) {
    string.contains(message, "type_from_json")
    && string.contains(message, "is not a valid dotted path")
  })
}

pub fn empty_or_blank_route_event_is_rejected_test() {
  list.each(["", "   "], fn(event_value) {
    let toml = "
[[sources]]
name = \"s\"
type_fixed = \"ping\"
[[destinations]]
name = \"ok\"
url = \"http://127.0.0.1/x\"
[[routes]]
name = \"r\"
source = \"s\"
event = \"" <> event_value <> "\"
destinations = [\"ok\"]
"
    let assert Error(config.ConfigError(messages)) =
      config.parse_with(toml, getenv)
    assert list.any(messages, fn(message) {
      string.contains(message, "route r event must not be empty")
    })
  })

  let wildcard =
    "
[[sources]]
name = \"s\"
type_fixed = \"ping\"
[[destinations]]
name = \"ok\"
url = \"http://127.0.0.1/x\"
[[routes]]
name = \"r\"
source = \"s\"
event = \"*\"
destinations = [\"ok\"]
"
  let assert Ok(_) = config.parse_with(wildcard, getenv)
}

pub fn retain_is_destination_only_and_rejected_for_all_sources_test() {
  let http_source =
    "
[[sources]]
name = \"s\"
type_fixed = \"ping\"
retain = true
"
  let assert Error(config.ConfigError(http_messages)) =
    config.parse_with(http_source, getenv)
  assert list.any(http_messages, fn(message) {
    string.contains(message, "retain")
  })
  assert !list.any(http_messages, fn(message) {
    string.contains(message, "unknown config key")
  })

  let nats_source =
    "
[[sources]]
name = \"nats-bus\"
type = \"nats\"
broker = \"nats://127.0.0.1:4222\"
subject = \"events\"
type_fixed = \"ping\"
retain = true
"
  let assert Error(config.ConfigError(nats_messages)) =
    config.parse_with(nats_source, getenv)
  assert list.any(nats_messages, fn(message) {
    string.contains(message, "retain")
  })
  assert !list.any(nats_messages, fn(message) {
    string.contains(message, "unknown config key")
  })

  let mqtt_source =
    "
[[sources]]
name = \"mqtt-bus\"
type = \"mqtt\"
broker = \"mqtt://127.0.0.1:1883\"
topic = \"sensors/#\"
type_fixed = \"ping\"
retain = false
"
  let assert Error(config.ConfigError(mqtt_messages)) =
    config.parse_with(mqtt_source, getenv)
  assert list.any(mqtt_messages, fn(message) {
    string.contains(message, "retain")
    && string.contains(message, "destination")
  })
  assert !list.any(mqtt_messages, fn(message) {
    string.contains(message, "unknown config key")
  })

  // Destination retain remains accepted and known (no warning).
  let mqtt_destination =
    "
[[destinations]]
name = \"out\"
type = \"mqtt\"
broker = \"mqtt://127.0.0.1:1883\"
topic = \"out/events\"
retain = true
"
  let assert Ok(parsed) = config.parse_with(mqtt_destination, getenv)
  assert parsed.warnings == []
}

// --- Audit fixes: HTTP header token validation / auth conflict / URL / retention bounds ---

pub fn hmac_header_must_be_http_token_test() {
  let source_toml = fn(extra: String) { "
[[sources]]
name = \"s\"
type_fixed = \"ping\"
" <> extra <> "
[[destinations]]
name = \"ok\"
url = \"http://127.0.0.1/x\"
" }
  let dest_toml = fn(extra: String) { "
[[sources]]
name = \"s\"
type_fixed = \"ping\"
[[destinations]]
name = \"ok\"
url = \"http://127.0.0.1/x\"
" <> extra }
  let invalid = [
    #("hmac_header = \"X Bad\"\n", "space"),
    #("hmac_header = \"X\\tBad\"\n", "tab"),
    #("hmac_header = \"X\\r\\nInjected: 1\"\n", "crlf"),
    #("hmac_header = \"X:Bad\"\n", "colon"),
    #("hmac_header = \"X\\u001b[31m\"\n", "esc"),
    #("hmac_header = \"X\\u0001Bad\"\n", "control"),
    #("hmac_header = \"Xé\"\n", "non-ascii"),
    #("hmac_header = \" X-Token\"\n", "leading-space"),
  ]
  list.each(["source", "destination"], fn(kind) {
    list.each(invalid, fn(entry) {
      let toml = case kind {
        "source" -> source_toml(entry.0)
        _ -> dest_toml(entry.0)
      }
      let assert Error(config.ConfigError(messages)) =
        config.parse_with(toml, getenv)
      assert list.any(messages, fn(message) {
        string.contains(message, "hmac_header")
        && string.contains(message, "valid HTTP header field name")
      })
      assert !list.any(messages, fn(message) {
        string.contains(message, "Injected")
      })
    })
  })

  // RFC 7230 tchar で構成された既存の既定値とカスタム名は受理される。
  let valid_tokens = [
    "Authorization",
    "X-Custom_Header.1~",
    "x!#$%&'*+-.^_`|~",
  ]
  list.each(valid_tokens, fn(token) {
    let extra = "hmac_header = \"" <> token <> "\"\n"
    let assert Ok(parsed_source) = config.parse_with(source_toml(extra), getenv)
    let assert Ok(source) = config.find_source(parsed_source, "s")
    assert source.hmac_header == token
    let assert Ok(parsed_dest) = config.parse_with(dest_toml(extra), getenv)
    let assert Ok(config.HttpDestination(hmac_header:, ..)) =
      config.find_destination(parsed_dest, "ok")
    assert hmac_header == token
  })
}

pub fn type_from_header_must_be_http_token_test() {
  let invalid = [
    "\"X Bad\"",
    "\"X:Bad\"",
    "\"X\\r\\nBad\"",
    "\"X\\u001bBad\"",
    "\"Xé\"",
    "\" X-Ok\"",
  ]
  list.each(invalid, fn(value) {
    let toml = "
[[sources]]
name = \"s\"
type_from_header = " <> value <> "
[[destinations]]
name = \"ok\"
url = \"http://127.0.0.1/x\"
"
    let assert Error(config.ConfigError(messages)) =
      config.parse_with(toml, getenv)
    assert list.any(messages, fn(message) {
      string.contains(message, "type_from_header")
      && string.contains(message, "valid HTTP header field name")
    })
  })

  let toml =
    "
[[sources]]
name = \"s\"
type_from_header = \"X-Custom_Header.1~\"
[[destinations]]
name = \"ok\"
url = \"http://127.0.0.1/x\"
"
  let assert Ok(parsed) = config.parse_with(toml, getenv)
  let assert Ok(source) = config.find_source(parsed, "s")
  assert source.type_from_header == Some("X-Custom_Header.1~")
}

pub fn source_authorization_hmac_header_with_bearer_is_rejected_test() {
  let toml =
    "
[[sources]]
name = \"s\"
type_fixed = \"ping\"
hmac_secret = \"src-hmac-secret\"
hmac_header = \"Authorization\"
auth_bearer = \"src-bearer-secret\"
[[destinations]]
name = \"ok\"
url = \"http://127.0.0.1/x\"
"
  let assert Error(config.ConfigError(messages)) =
    config.parse_with(toml, getenv)
  assert list.any(messages, fn(message) {
    string.contains(message, "source s")
    && string.contains(message, "hmac_header")
    && string.contains(message, "Authorization")
  })
  assert list.all(messages, fn(message) {
    !string.contains(message, "src-hmac-secret")
    && !string.contains(message, "src-bearer-secret")
  })

  // ヘッダ名の大小文字を無視して検出する。
  let lower =
    string.replace(
      toml,
      "hmac_header = \"Authorization\"",
      "hmac_header = \"authorization\"",
    )
  let assert Error(config.ConfigError(_)) = config.parse_with(lower, getenv)

  // env 形式の Bearer でも同様に拒否する。
  let env_bearer =
    string.replace(
      toml,
      "auth_bearer = \"src-bearer-secret\"",
      "auth_bearer_env = \"SOURCE_BEARER_TOKEN\"",
    )
  let assert Error(config.ConfigError(_)) =
    config.parse_with(env_bearer, getenv)
}

pub fn authorization_hmac_header_allowed_when_single_auth_active_test() {
  // HMAC が無効なら Bearer のみで hmac_header = Authorization を許可する。
  let only_bearer =
    "
[[sources]]
name = \"s\"
type_fixed = \"ping\"
hmac_header = \"Authorization\"
auth_bearer = \"tok\"
[[destinations]]
name = \"ok\"
url = \"http://127.0.0.1/x\"
hmac_header = \"Authorization\"
auth_bearer = \"tok\"
"
  let assert Ok(parsed) = config.parse_with(only_bearer, getenv)
  let assert Ok(source) = config.find_source(parsed, "s")
  assert source.hmac_header == "Authorization"
  assert source.hmac_secret == None
  assert source.bearer_token == Some("tok")
  let assert Ok(config.HttpDestination(
    hmac_header: "Authorization",
    hmac_secret: None,
    bearer_token: Some("tok"),
    ..,
  )) = config.find_destination(parsed, "ok")

  // Bearer が無効なら HMAC のみで hmac_header = Authorization を許可する。
  let only_hmac =
    "
[[sources]]
name = \"s\"
type_fixed = \"ping\"
hmac_secret = \"secret\"
hmac_header = \"Authorization\"
[[destinations]]
name = \"ok\"
url = \"http://127.0.0.1/x\"
hmac_secret = \"secret\"
hmac_header = \"Authorization\"
"
  let assert Ok(_) = config.parse_with(only_hmac, getenv)

  // 両方有効でも Authorization 以外のヘッダなら許可する。
  let both_other =
    "
[[sources]]
name = \"s\"
type_fixed = \"ping\"
hmac_secret = \"secret\"
hmac_header = \"X-Signature\"
auth_bearer = \"tok\"
[[destinations]]
name = \"ok\"
url = \"http://127.0.0.1/x\"
hmac_secret = \"secret\"
hmac_header = \"X-Signature\"
auth_bearer = \"tok\"
"
  let assert Ok(_) = config.parse_with(both_other, getenv)
}

pub fn http_destination_url_validation_test() {
  let toml_with_url = fn(url: String) { "
[[sources]]
name = \"s\"
type_fixed = \"ping\"
[[destinations]]
name = \"ok\"
url = \"" <> url <> "\"
" }
  let invalid = [
    #("http:///x", "host"),
    #("http://:80/x", "host"),
    #("http://?x", "host"),
    #("http://127.0.0.1:0/x", "port"),
    #("http://127.0.0.1:99999/x", "port"),
    #("http://127.0.0.1:", "port"),
    #("https://example.com:", "port"),
    #("http://127.0.0.1:/x", "port"),
    #("http://127.0.0.1:?x=1", "port"),
    #("http://127.0.0.1:#frag", "port"),
    #("http://[::1]:", "port"),
    #("http://[::1]:/x", "port"),
    #(":99999", "invalid URL"),
    #("ftp://127.0.0.1/x", "scheme must be http or https, got ftp"),
  ]
  list.each(invalid, fn(entry) {
    let assert Error(config.ConfigError(messages)) =
      config.parse_with(toml_with_url(entry.0), getenv)
    assert list.any(messages, fn(message) {
      string.contains(message, "destination ok has invalid URL")
      && string.contains(message, entry.1)
    })
  })

  let valid = [
    "http://127.0.0.1/x",
    "https://example.com/events",
    "http://127.0.0.1:1/x",
    "https://example.com:65535/events",
    "http://[::1]:8080/events",
    "http://[::1]/events",
    "http://[2001:db8::1]/events",
  ]
  list.each(valid, fn(url) {
    let assert Ok(_) = config.parse_with(toml_with_url(url), getenv)
  })
}

pub fn retention_days_upper_bound_test() {
  let max = 100_000_000
  let accepted =
    retention_toml(
      "
[retention]
succeeded_days = 100000000
dead_letter_days = 0
events_days = 100000000
",
    )
  let assert Ok(parsed) = config.parse_with(accepted, getenv)
  assert parsed.retention.succeeded_days == max
  assert parsed.retention.dead_letter_days == 0
  assert parsed.retention.events_days == max

  let parse_ok = "\n[retention]\nsucceeded_days = 100000000\n"
  let assert Ok(#(_, retention)) = config.parse_retention(parse_ok)
  assert retention.succeeded_days == max

  list.each(["succeeded_days", "dead_letter_days", "events_days"], fn(key) {
    let over = "\n[retention]\n" <> key <> " = 100000001\n"
    let assert Error(config.ConfigError(messages)) =
      config.parse_with(retention_toml(over), getenv)
    assert list.any(messages, fn(message) {
      string.contains(message, "retention." <> key)
      && string.contains(message, "<= 100000000")
    })
    let assert Error(config.ConfigError(messages2)) =
      config.parse_retention(over)
    assert list.any(messages2, fn(message) {
      string.contains(message, "retention." <> key)
      && string.contains(message, "<= 100000000")
    })
  })
}

pub fn filter_path_validation_test() {
  let filter_toml = fn(path_toml: String) { "
[[sources]]
name = \"s\"
type_fixed = \"ping\"
[[destinations]]
name = \"ok\"
url = \"http://127.0.0.1/x\"
[[routes]]
name = \"r\"
source = \"s\"
event = \"ping\"
destinations = [\"ok\"]

[[routes.filters]]
path = " <> path_toml <> "
op = \"eq\"
value = \"x\"
" }
  let invalid = [
    "\"\"",
    "\".a\"",
    "\"a.\"",
    "\"a..b\"",
    "\"metadata.\"",
    "\"metadata..x\"",
    "\"metadata.x.\"",
  ]
  list.each(invalid, fn(path_toml) {
    let assert Error(config.ConfigError(messages)) =
      config.parse_with(filter_toml(path_toml), getenv)
    assert list.any(messages, fn(message) {
      string.contains(message, "filter path")
      && string.contains(message, "not a valid dotted path")
    })
  })

  let valid = [
    "a",
    "repository.name",
    "metadata.x-github-event",
    "metadata.x-region",
  ]
  list.each(valid, fn(path) {
    let assert Ok(_) =
      config.parse_with(filter_toml("\"" <> path <> "\""), getenv)
  })

  // condition leaf も同じ dotted path 規則で検証する。
  let invalid_condition =
    condition_toml(
      "
[[routes]]
name = \"r\"
source = \"github\"
event = \"*\"
destinations = [\"out\"]

[routes.condition]
op = \"all\"
filters = [
  { path = \"metadata..x\", op = \"eq\", value = \"x\" },
]
",
    )
  let assert Error(config.ConfigError(condition_messages)) =
    config.parse_with(invalid_condition, getenv)
  assert list.any(condition_messages, fn(message) {
    string.contains(message, "filter path")
    && string.contains(message, "not a valid dotted path")
  })

  let valid_condition =
    condition_toml(
      "
[[routes]]
name = \"r\"
source = \"github\"
event = \"*\"
destinations = [\"out\"]

[routes.condition]
op = \"all\"
filters = [
  { path = \"metadata.x-github-event\", op = \"eq\", value = \"push\" },
]
",
    )
  let assert Ok(_) = config.parse_with(valid_condition, getenv)
}

pub fn timeout_ms_upper_bound_test() {
  let max = 4_294_967_295
  let config_with = fn(delivery_timeout: String, dest_timeout: String) { "
[delivery]
timeout_ms = " <> delivery_timeout <> "

[[sources]]
name = \"s\"
type_fixed = \"ping\"
[[destinations]]
name = \"ok\"
url = \"http://127.0.0.1/x\"
" <> dest_timeout }

  let accepted = config_with("4294967295", "timeout_ms = 4294967295\n")
  let assert Ok(parsed) = config.parse_with(accepted, getenv)
  assert parsed.delivery.timeout_ms == max
  let assert Ok(config.HttpDestination(timeout_ms: Some(ms), ..)) =
    config.find_destination(parsed, "ok")
  assert ms == max
  let default_timeout = config_with("4294967295", "")
  let assert Ok(_) = config.parse_with(default_timeout, getenv)

  let delivery_over = config_with("4294967296", "")
  let assert Error(config.ConfigError(delivery_messages)) =
    config.parse_with(delivery_over, getenv)
  assert list.any(delivery_messages, fn(message) {
    string.contains(message, "delivery.timeout_ms")
    && string.contains(message, "4294967295")
  })

  let destination_over = config_with("10000", "timeout_ms = 4294967296\n")
  let assert Error(config.ConfigError(dest_messages)) =
    config.parse_with(destination_over, getenv)
  assert list.any(dest_messages, fn(message) {
    string.contains(message, "destination ok timeout_ms")
    && string.contains(message, "4294967295")
  })
}

pub fn unicode_whitespace_and_control_rejected_in_source_path_test() {
  let bad_chars = [
    "\u{0001}",
    "\u{000B}",
    "\u{000C}",
    "\u{0085}",
    "\u{00A0}",
    "\u{2003}",
    "\u{3000}",
  ]
  list.each(bad_chars, fn(bad) {
    let toml = "
[[sources]]
name = \"s\"
type_fixed = \"ping\"
path = \"/hooks" <> bad <> "\"
[[destinations]]
name = \"ok\"
url = \"http://127.0.0.1/x\"
"
    let assert Error(config.ConfigError(messages)) =
      config.parse_with(toml, getenv)
    assert list.any(messages, fn(message) {
      string.contains(message, "must not contain")
      && string.contains(message, "path")
    })
  })

  // 通常の ASCII / Unicode 名は受理される。
  let valid =
    "
[[sources]]
name = \"s\"
type_fixed = \"ping\"
path = \"/フック/通知\"
[[destinations]]
name = \"ok\"
url = \"http://127.0.0.1/x\"
"
  let assert Ok(_) = config.parse_with(valid, getenv)
}
