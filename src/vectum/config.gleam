import gleam.{Error as ResultError}
import gleam/dict.{type Dict}
import gleam/int
import gleam/list
import gleam/option.{type Option, None, Some}
import gleam/result
import gleam/string
import gleam/uri
import simplifile
import tom.{type Toml}
import vectum/env
import vectum/event.{type EventValue}
import vectum/filter.{type Condition, type ConditionNode, type Filter, Filter}
import vectum/retry.{type Policy, Policy}
import vectum/route.{type Route, Route}
import vectum/storage.{type Retention, Retention}
import vectum/transform

pub type Config {
  Config(
    server: ServerConfig,
    storage: StorageConfig,
    sources: List(Source),
    destinations: List(Destination),
    routes: List(Route),
    delivery: Policy,
    concurrency: Int,
    /// `[retention]` 設定。日数 0 は無期限保持(既定)。
    retention: Retention,
    /// `[log]` 設定。レベル・同期/非同期・キュー上限。
    log: LogConfig,
    /// 未知キーなど失敗させない非致命的な検出内容。validate / run 時に stderr へ出す。
    warnings: List(String),
  )
}

/// ログレベル。rank は debug(0) < info(1) < warn(2) < error(3)。
pub type LogLevel {
  Debug
  Info
  Warn
  Error
}

/// `[log]` 設定。既存の同期出力が既定 (Info / async=False / 1024)。
pub type LogConfig {
  LogConfig(level: LogLevel, async: Bool, queue_limit: Int)
}

pub fn default_log_config() -> LogConfig {
  LogConfig(level: Info, async: False, queue_limit: 1024)
}

pub type ServerConfig {
  ServerConfig(host: String, port: Int, max_body_bytes: Int)
}

pub type StorageConfig {
  StorageConfig(path: String)
}

pub type Source {
  Source(
    name: String,
    adapter: SourceAdapter,
    path: String,
    type_from_header: Option(String),
    type_from_json: Option(String),
    type_fixed: Option(String),
    hmac_secret: Option(String),
    hmac_header: String,
    bearer_token: Option(String),
  )
}

/// Source の Transport Adapter。`type` 未指定の既存設定は HttpSource。
pub type SourceAdapter {
  HttpSource
  NatsSource(
    broker: String,
    subject: String,
    queue_group: Option(String),
    auth: NatsAuth,
  )
  MqttSource(
    broker: String,
    topic: String,
    qos: Int,
    client_id: Option(String),
    keepalive: Int,
    auth: MqttAuth,
  )
}

/// NATS の認証方式。秘密値はログ・エラーメッセージへ出さない。
pub type NatsAuth {
  NatsNoAuth
  NatsTokenAuth(token: String)
  NatsUserPassAuth(username: String, password: String)
}

/// MQTT の認証方式。user/password のみ(秘密値はログ・エラーへ出さない)。
pub type MqttAuth {
  MqttNoAuth
  MqttUserPassAuth(username: String, password: String)
}

pub type Destination {
  HttpDestination(
    name: String,
    url: String,
    timeout_ms: Option(Int),
    hmac_secret: Option(String),
    hmac_header: String,
    bearer_token: Option(String),
  )
  NatsDestination(
    name: String,
    broker: String,
    subject: String,
    timeout_ms: Option(Int),
    auth: NatsAuth,
  )
  MqttDestination(
    name: String,
    broker: String,
    topic: String,
    qos: Int,
    retain: Bool,
    client_id: Option(String),
    keepalive: Int,
    timeout_ms: Option(Int),
    auth: MqttAuth,
  )
}

pub type ConfigError {
  ConfigError(messages: List(String))
}

/// `vectum events replay` 用の部分設定。現行ルーティングの評価に必要な
/// storage path・source 名・destination 名・route だけを持ち、HMAC / Bearer の
/// 秘密情報は解決しない(運用 CLI が secret なしで動けるようにする)。
pub type ReplayConfig {
  ReplayConfig(
    storage: StorageConfig,
    sources: List(String),
    destinations: List(String),
    routes: List(Route),
  )
}

const default_hmac_source_header = "X-Hub-Signature-256"

const default_hmac_dest_header = "X-Vectum-Signature"

pub fn default_getenv(name: String) -> Result(String, Nil) {
  env.get(name)
}

fn read_config_text(path: String) -> Result(String, ConfigError) {
  case simplifile.read(path) {
    Ok(text) -> Ok(text)
    ResultError(error) ->
      ResultError(
        ConfigError([
          "failed to read config " <> path <> ": " <> string.inspect(error),
        ]),
      )
  }
}

fn parse_toml_doc(text: String) -> Result(Dict(String, Toml), ConfigError) {
  case tom.parse(text) {
    ResultError(error) ->
      ResultError(ConfigError(["invalid TOML: " <> string.inspect(error)]))
    Ok(doc) -> Ok(doc)
  }
}

pub fn load(path: String) -> Result(Config, ConfigError) {
  load_with(path, default_getenv)
}

pub fn load_with(
  path: String,
  getenv: fn(String) -> Result(String, Nil),
) -> Result(Config, ConfigError) {
  use text <- result.try(read_config_text(path))
  parse_with(text, getenv)
}

/// dead-letter 系コマンド用に `[storage] path` だけ読む。
/// webhook secret などの無関係な検証エラーで操作不能にならないようにする。
pub fn load_storage_path(path: String) -> Result(String, ConfigError) {
  use text <- result.try(read_config_text(path))
  parse_storage_path(text)
}

pub fn parse_storage_path(text: String) -> Result(String, ConfigError) {
  use doc <- result.try(parse_toml_doc(text))
  case decode_storage(doc) {
    Ok(storage) -> Ok(storage.path)
    ResultError(messages) -> ResultError(ConfigError(messages))
  }
}

pub fn parse(text: String) -> Result(Config, ConfigError) {
  parse_with(text, default_getenv)
}

pub fn parse_with(
  text: String,
  getenv: fn(String) -> Result(String, Nil),
) -> Result(Config, ConfigError) {
  use doc <- result.try(parse_toml_doc(text))
  decode_config(doc, getenv)
}

pub fn find_source(config: Config, name: String) -> Result(Source, Nil) {
  list.find(config.sources, fn(source) { source.name == name })
}

pub fn find_destination(
  config: Config,
  name: String,
) -> Result(Destination, Nil) {
  list.find(config.destinations, fn(dest) { dest.name == name })
}

pub fn destination_name(destination: Destination) -> String {
  case destination {
    HttpDestination(name:, ..) -> name
    NatsDestination(name:, ..) -> name
    MqttDestination(name:, ..) -> name
  }
}

/// Destination の実効タイムアウト(個別指定が無ければ既定値)。
pub fn destination_timeout_ms(destination: Destination, default: Int) -> Int {
  case destination {
    HttpDestination(timeout_ms:, ..) -> option.unwrap(timeout_ms, default)
    NatsDestination(timeout_ms:, ..) -> option.unwrap(timeout_ms, default)
    MqttDestination(timeout_ms:, ..) -> option.unwrap(timeout_ms, default)
  }
}

pub fn source_is_http(source: Source) -> Bool {
  case source.adapter {
    HttpSource -> True
    NatsSource(..) | MqttSource(..) -> False
  }
}

/// 設定済みの NATS Source 一覧。NatsManager が利用する。
pub fn nats_sources(config: Config) -> List(Source) {
  list.filter(config.sources, fn(source) {
    case source.adapter {
      NatsSource(..) -> True
      _ -> False
    }
  })
}

/// 設定済みの MQTT Source 一覧。MqttManager が利用する。
pub fn mqtt_sources(config: Config) -> List(Source) {
  list.filter(config.sources, fn(source) {
    case source.adapter {
      MqttSource(..) -> True
      _ -> False
    }
  })
}

/// Hot reload で変更できない設定の差分を返す。空なら reload 可能。
/// listener を張り直す必要がある `server.host` / `server.port` と、
/// DB を開き直す必要がある `storage.path` は immutable。
/// `server.max_body_bytes` はリクエスト単位で読むため reload 可能。
pub fn immutable_changes(previous: Config, next: Config) -> List(String) {
  let host_changes = case previous.server.host == next.server.host {
    True -> []
    False -> [
      "server.host cannot be changed by hot reload (current: "
      <> previous.server.host
      <> ", new: "
      <> next.server.host
      <> ")",
    ]
  }
  let port_changes = case previous.server.port == next.server.port {
    True -> []
    False -> [
      "server.port cannot be changed by hot reload (current: "
      <> int.to_string(previous.server.port)
      <> ", new: "
      <> int.to_string(next.server.port)
      <> ")",
    ]
  }
  let storage_changes = case previous.storage.path == next.storage.path {
    True -> []
    False -> [
      "storage.path cannot be changed by hot reload (current: "
      <> previous.storage.path
      <> ", new: "
      <> next.storage.path
      <> ")",
    ]
  }
  list.flatten([host_changes, port_changes, storage_changes])
}

fn decode_config(
  doc: Dict(String, Toml),
  getenv: fn(String) -> Result(String, Nil),
) -> Result(Config, ConfigError) {
  let server = decode_server(doc)
  let storage = decode_storage(doc)
  let delivery = decode_delivery(doc)
  let retention = decode_retention(doc)
  let log_config = decode_log(doc)
  let sources = decode_sources(doc, getenv)
  let destinations = decode_destinations(doc, getenv)
  let routes = decode_routes(doc)

  let errors =
    list.flatten([
      result_errors(server),
      result_errors(storage),
      result_errors(delivery),
      result_errors(retention),
      result_errors(log_config),
      result_errors(sources),
      result_errors(destinations),
      result_errors(routes),
    ])

  case
    errors,
    server,
    storage,
    delivery,
    retention,
    log_config,
    sources,
    destinations,
    routes
  {
    [],
      Ok(server),
      Ok(storage),
      Ok(#(policy, concurrency)),
      Ok(retention),
      Ok(log_config),
      Ok(sources),
      Ok(destinations),
      Ok(routes)
    -> {
      let config =
        Config(
          server:,
          storage:,
          sources:,
          destinations:,
          routes:,
          delivery: policy,
          concurrency:,
          retention:,
          log: log_config,
          warnings: [],
        )
      case validate(config) {
        [] -> Ok(Config(..config, warnings: collect_warnings(doc)))
        messages -> ResultError(ConfigError(messages))
      }
    }
    _, _, _, _, _, _, _, _, _ -> ResultError(ConfigError(errors))
  }
}

fn decode_server(
  doc: Dict(String, Toml),
) -> Result(ServerConfig, List(String)) {
  use host <- result.try(opt_string(doc, ["server", "host"], "0.0.0.0"))
  use port <- result.try(opt_int(doc, ["server", "port"], 8080))
  use max_body_bytes <- result.try(opt_int(
    doc,
    ["server", "max_body_bytes"],
    1_048_576,
  ))
  Ok(ServerConfig(host:, port:, max_body_bytes:))
}

fn decode_storage(
  doc: Dict(String, Toml),
) -> Result(StorageConfig, List(String)) {
  use path <- result.try(opt_string(doc, ["storage", "path"], "./router.db"))
  Ok(StorageConfig(path:))
}

fn decode_delivery(
  doc: Dict(String, Toml),
) -> Result(#(Policy, Int), List(String)) {
  use max_attempts <- result.try(opt_int(doc, ["delivery", "max_attempts"], 8))
  use initial_backoff_ms <- result.try(opt_int(
    doc,
    ["delivery", "initial_backoff_ms"],
    1000,
  ))
  use max_backoff_ms <- result.try(opt_int(
    doc,
    ["delivery", "max_backoff_ms"],
    60_000,
  ))
  use timeout_ms <- result.try(opt_int(doc, ["delivery", "timeout_ms"], 10_000))
  use jitter <- result.try(opt_bool(doc, ["delivery", "jitter"], True))
  use concurrency <- result.try(opt_int(doc, ["delivery", "concurrency"], 8))
  Ok(#(
    Policy(
      max_attempts:,
      initial_backoff_ms:,
      max_backoff_ms:,
      timeout_ms:,
      jitter:,
    ),
    concurrency,
  ))
}

/// `[retention]` セクション。各キーは日数で、未設定 / 0 は無期限保持。
/// 負数は誤設定のため拒否する(自動 prune の cutoff 計算を壊すため)。
fn decode_retention(
  doc: Dict(String, Toml),
) -> Result(Retention, List(String)) {
  use succeeded_days <- result.try(
    retention_days(doc, ["retention", "succeeded_days"]),
  )
  use dead_letter_days <- result.try(
    retention_days(doc, ["retention", "dead_letter_days"]),
  )
  use events_days <- result.try(
    retention_days(doc, ["retention", "events_days"]),
  )
  Ok(Retention(succeeded_days:, dead_letter_days:, events_days:))
}

/// retention 日数の上限。`days * 86_400_000` と `now_ms - ...` が
/// signed 64-bit に収まるよう十分な余裕を持つ値(約 27 万年)。
const max_retention_days = 100_000_000

fn retention_days(
  doc: Dict(String, Toml),
  key: List(String),
) -> Result(Int, List(String)) {
  let label = key_label(key)
  case tom.get_int(doc, key) {
    Ok(value) if value >= 0 && value <= max_retention_days -> Ok(value)
    Ok(_) ->
      ResultError([
        label <> " must be >= 0 and <= " <> int.to_string(max_retention_days),
      ])
    ResultError(tom.NotFound(_)) -> Ok(0)
    ResultError(tom.WrongType(_, expected, got)) ->
      ResultError([label <> " must be " <> expected <> ", got " <> got])
  }
}

/// `[log]` セクション。level は正確に debug/info/warn/error の小文字のみ、
/// async は bool、queue_limit は 1..65536 の整数。既定は Info / 同期 / 1024。
fn decode_log(doc: Dict(String, Toml)) -> Result(LogConfig, List(String)) {
  let level_result = case tom.get_string(doc, ["log", "level"]) {
    Ok(value) -> parse_log_level(value)
    ResultError(tom.NotFound(_)) -> Ok(Info)
    ResultError(tom.WrongType(_, expected, got)) ->
      ResultError(["log.level must be " <> expected <> ", got " <> got])
  }
  let async_result = case tom.get_bool(doc, ["log", "async"]) {
    Ok(value) -> Ok(value)
    ResultError(tom.NotFound(_)) -> Ok(False)
    ResultError(tom.WrongType(_, expected, got)) ->
      ResultError(["log.async must be " <> expected <> ", got " <> got])
  }
  let queue_limit_result = case tom.get_int(doc, ["log", "queue_limit"]) {
    Ok(value) if value >= 1 && value <= 65_536 -> Ok(value)
    Ok(_) -> ResultError(["log.queue_limit must be between 1 and 65536"])
    ResultError(tom.NotFound(_)) -> Ok(1024)
    ResultError(tom.WrongType(_, expected, got)) ->
      ResultError([
        "log.queue_limit must be " <> expected <> ", got " <> got,
      ])
  }
  let errors =
    list.flatten([
      result_errors(level_result),
      result_errors(async_result),
      result_errors(queue_limit_result),
    ])
  case level_result, async_result, queue_limit_result, errors {
    Ok(level), Ok(async), Ok(queue_limit), [] ->
      Ok(LogConfig(level:, async:, queue_limit:))
    _, _, _, _ -> ResultError(errors)
  }
}

fn parse_log_level(value: String) -> Result(LogLevel, List(String)) {
  case value {
    "debug" -> Ok(Debug)
    "info" -> Ok(Info)
    "warn" -> Ok(Warn)
    "error" -> Ok(Error)
    _ ->
      ResultError([
        "log.level must be one of debug, info, warn, error (got \""
        <> value
        <> "\")",
      ])
  }
}

/// `vectum events replay` 用に `[storage] path`、source / destination の名前、
/// `[[routes]]` だけ読む。replay はルーティング評価のみで受信・配送を行わないため、
/// `hmac_secret_env` / `auth_bearer_env` が参照する環境変数は解決しない
/// (`prune` / dead 系と同じく secret 不要)。
pub fn load_replay(path: String) -> Result(ReplayConfig, ConfigError) {
  use text <- result.try(read_config_text(path))
  parse_replay(text)
}

pub fn parse_replay(text: String) -> Result(ReplayConfig, ConfigError) {
  use doc <- result.try(parse_toml_doc(text))
  decode_replay(doc)
}

fn decode_replay(doc: Dict(String, Toml)) -> Result(ReplayConfig, ConfigError) {
  let storage = decode_storage(doc)
  let sources = decode_source_names(doc)
  let destinations = decode_destination_names(doc)
  let routes = decode_routes(doc)
  let errors =
    list.flatten([
      result_errors(storage),
      result_errors(sources),
      result_errors(destinations),
      result_errors(routes),
    ])
  case errors, storage, sources, destinations, routes {
    [], Ok(storage), Ok(sources), Ok(destinations), Ok(routes) ->
      case validate_replay(sources, destinations, routes) {
        [] -> Ok(ReplayConfig(storage:, sources:, destinations:, routes:))
        messages -> ResultError(ConfigError(messages))
      }
    _, _, _, _, _ -> ResultError(ConfigError(errors))
  }
}

fn decode_source_names(
  doc: Dict(String, Toml),
) -> Result(List(String), List(String)) {
  use tables <- result.try(get_tables(doc, "sources"))
  map_collect(tables, fn(table) { req_string(table, ["name"]) })
}

fn decode_destination_names(
  doc: Dict(String, Toml),
) -> Result(List(String), List(String)) {
  use tables <- result.try(get_tables(doc, "destinations"))
  map_collect(tables, fn(table) { req_string(table, ["name"]) })
}

fn validate_replay(
  sources: List(String),
  destinations: List(String),
  routes: List(Route),
) -> List(String) {
  let route_names = list.map(routes, fn(route) { route.name })
  list.flatten([
    duplicate_names(sources, "source"),
    duplicate_names(destinations, "destination"),
    duplicate_names(route_names, "route"),
    reject_empty_names(sources, "source"),
    reject_empty_names(destinations, "destination"),
    reject_empty_names(route_names, "route"),
    list.flat_map(routes, fn(route) {
      validate_route_names(route, sources, destinations)
    }),
  ])
}

/// `vectum prune` 用に `[storage] path` と `[retention]` だけ読む。
/// sources / destinations の secret 検証エラーで操作不能にならないようにする
/// (load_storage_path と同様)。
pub fn load_retention(
  path: String,
) -> Result(#(String, Retention), ConfigError) {
  use text <- result.try(read_config_text(path))
  parse_retention(text)
}

pub fn parse_retention(
  text: String,
) -> Result(#(String, Retention), ConfigError) {
  use doc <- result.try(parse_toml_doc(text))
  case decode_storage(doc), decode_retention(doc) {
    Ok(storage_config), Ok(retention) -> Ok(#(storage_config.path, retention))
    ResultError(storage_messages), ResultError(retention_messages) ->
      ResultError(
        ConfigError(list.append(storage_messages, retention_messages)),
      )
    ResultError(messages), Ok(_) -> ResultError(ConfigError(messages))
    Ok(_), ResultError(messages) -> ResultError(ConfigError(messages))
  }
}

fn decode_sources(
  doc: Dict(String, Toml),
  getenv: fn(String) -> Result(String, Nil),
) -> Result(List(Source), List(String)) {
  use tables <- result.try(get_tables(doc, "sources"))
  map_collect(tables, fn(table) { decode_source(table, getenv) })
}

const nats_source_only_keys = [
  "broker",
  "subject",
  "queue_group",
  "token",
  "token_env",
  "username",
  "password",
  "password_env",
]

const nats_source_specific_keys = [
  "subject",
  "queue_group",
  "token",
  "token_env",
]

const mqtt_source_only_keys = [
  "topic",
  "qos",
  "retain",
  "client_id",
  "keepalive",
]

const mqtt_destination_only_keys = [
  "topic",
  "qos",
  "retain",
  "client_id",
  "keepalive",
]

const http_source_only_keys = [
  "path",
  "type_from_header",
  "hmac_header",
  "hmac_secret",
  "hmac_secret_env",
  "auth_bearer",
  "auth_bearer_env",
]

const nats_destination_only_keys = [
  "broker",
  "subject",
  "token",
  "token_env",
  "username",
  "password",
  "password_env",
]

const nats_destination_specific_keys = ["subject", "token", "token_env"]

const http_destination_only_keys = [
  "url",
  "hmac_header",
  "hmac_secret",
  "hmac_secret_env",
  "auth_bearer",
  "auth_bearer_env",
]

fn reject_present_keys(
  table: Dict(String, Toml),
  keys: List(String),
  subject: String,
  reason: String,
) -> Result(Nil, List(String)) {
  let present = list.filter(keys, fn(key) { dict.has_key(table, key) })
  case present {
    [] -> Ok(Nil)
    _ ->
      ResultError(
        list.map(present, fn(key) {
          subject <> " sets " <> key <> " which " <> reason
        }),
      )
  }
}

fn decode_source(
  table: Dict(String, Toml),
  getenv: fn(String) -> Result(String, Nil),
) -> Result(Source, List(String)) {
  use name <- result.try(req_string(table, ["name"]))
  use source_type <- result.try(opt_string(table, ["type"], "http"))
  case source_type {
    "http" -> decode_http_source(table, name, getenv)
    "nats" -> decode_nats_source(table, name, getenv)
    "mqtt" -> decode_mqtt_source(table, name, getenv)
    other ->
      ResultError([
        "source " <> name <> " has unsupported adapter type: " <> other,
      ])
  }
}

fn decode_http_source(
  table: Dict(String, Toml),
  name: String,
  getenv: fn(String) -> Result(String, Nil),
) -> Result(Source, List(String)) {
  use _ <- result.try(reject_present_keys(
    table,
    nats_source_only_keys,
    "source " <> name,
    "is only valid for type = \"nats\"",
  ))
  use _ <- result.try(reject_present_keys(
    table,
    mqtt_source_only_keys,
    "source " <> name,
    "is only valid for type = \"mqtt\"",
  ))
  use path <- result.try(opt_string(table, ["path"], "/events/" <> name))
  use type_from_header <- result.try(
    opt_string_opt(table, ["type_from_header"]),
  )
  use type_from_json <- result.try(opt_string_opt(table, ["type_from_json"]))
  use type_fixed <- result.try(opt_string_opt(table, ["type_fixed"]))
  use hmac_header <- result.try(opt_string(
    table,
    ["hmac_header"],
    default_hmac_source_header,
  ))
  use hmac_secret <- result.try(resolve_hmac_secret(
    table,
    name,
    "source",
    getenv,
  ))
  use bearer_token <- result.try(resolve_bearer_token(
    table,
    name,
    "source",
    getenv,
  ))
  Ok(Source(
    name:,
    adapter: HttpSource,
    path:,
    type_from_header:,
    type_from_json:,
    type_fixed:,
    hmac_secret:,
    hmac_header:,
    bearer_token:,
  ))
}

fn decode_nats_source(
  table: Dict(String, Toml),
  name: String,
  getenv: fn(String) -> Result(String, Nil),
) -> Result(Source, List(String)) {
  use _ <- result.try(reject_present_keys(
    table,
    http_source_only_keys,
    "source " <> name,
    "is not valid for type = \"nats\"",
  ))
  use _ <- result.try(reject_present_keys(
    table,
    mqtt_source_only_keys,
    "source " <> name,
    "is not valid for type = \"nats\"",
  ))
  use broker <- result.try(req_string(table, ["broker"]))
  use subject <- result.try(req_string(table, ["subject"]))
  use queue_group <- result.try(opt_string_opt(table, ["queue_group"]))
  use type_from_json <- result.try(opt_string_opt(table, ["type_from_json"]))
  use type_fixed <- result.try(opt_string_opt(table, ["type_fixed"]))
  use auth <- result.try(decode_nats_auth(table, name, "source", getenv))
  Ok(Source(
    name:,
    adapter: NatsSource(broker:, subject:, queue_group:, auth:),
    // HTTP の受信パスは NATS Source では使わない。
    path: "",
    type_from_header: None,
    type_from_json:,
    type_fixed:,
    hmac_secret: None,
    hmac_header: default_hmac_source_header,
    bearer_token: None,
  ))
}

fn decode_mqtt_source(
  table: Dict(String, Toml),
  name: String,
  getenv: fn(String) -> Result(String, Nil),
) -> Result(Source, List(String)) {
  use _ <- result.try(reject_present_keys(
    table,
    http_source_only_keys,
    "source " <> name,
    "is not valid for type = \"mqtt\"",
  ))
  use _ <- result.try(reject_present_keys(
    table,
    nats_source_specific_keys,
    "source " <> name,
    "is not valid for type = \"mqtt\"",
  ))
  use _ <- result.try(reject_present_keys(
    table,
    ["retain"],
    "source " <> name,
    "is only valid for type = \"mqtt\" destinations",
  ))
  use broker <- result.try(req_string(table, ["broker"]))
  use topic <- result.try(req_string(table, ["topic"]))
  use qos <- result.try(opt_int(table, ["qos"], 0))
  use client_id <- result.try(opt_string_opt(table, ["client_id"]))
  use keepalive <- result.try(opt_int(table, ["keepalive"], 60))
  use type_from_json <- result.try(opt_string_opt(table, ["type_from_json"]))
  use type_fixed <- result.try(opt_string_opt(table, ["type_fixed"]))
  use auth <- result.try(decode_mqtt_auth(table, name, "source", getenv))
  Ok(Source(
    name:,
    adapter: MqttSource(broker:, topic:, qos:, client_id:, keepalive:, auth:),
    // HTTP の受信パスは MQTT Source では使わない。
    path: "",
    type_from_header: None,
    type_from_json:,
    type_fixed:,
    hmac_secret: None,
    hmac_header: default_hmac_source_header,
    bearer_token: None,
  ))
}

/// MQTT credentials の解決。username + password / password_env。
/// inline と env の併設・空値・env 欠落はエラー。値はエラー文言・ログへ出さない。
fn decode_mqtt_auth(
  table: Dict(String, Toml),
  name: String,
  kind: String,
  getenv: fn(String) -> Result(String, Nil),
) -> Result(MqttAuth, List(String)) {
  use username <- result.try(opt_string_opt(table, ["username"]))
  use password <- result.try(resolve_secret_pair(
    table,
    name,
    kind,
    "password",
    "password_env",
    getenv,
  ))
  let subject = kind <> " " <> name
  case username, password {
    Some(user), Some(pass) ->
      case string.trim(user) {
        "" -> ResultError([subject <> " has empty username"])
        _ ->
          case string.byte_size(user) > 65_535 {
            True ->
              ResultError([
                subject <> " username must be at most 65535 bytes",
              ])
            False ->
              case string.byte_size(pass) > 65_535 {
                True ->
                  ResultError([
                    subject <> " password must be at most 65535 bytes",
                  ])
                False -> Ok(MqttUserPassAuth(user, pass))
              }
          }
      }
    Some(_), None ->
      ResultError([subject <> " sets username without password/password_env"])
    None, Some(_) ->
      ResultError([subject <> " sets password/password_env without username"])
    None, None -> Ok(MqttNoAuth)
  }
}

/// NATS credentials の解決。token / token_env、username + password / password_env。
/// 値はエラー文言・ログへ一切出さない。
fn decode_nats_auth(
  table: Dict(String, Toml),
  name: String,
  kind: String,
  getenv: fn(String) -> Result(String, Nil),
) -> Result(NatsAuth, List(String)) {
  use token <- result.try(resolve_secret_pair(
    table,
    name,
    kind,
    "token",
    "token_env",
    getenv,
  ))
  use username <- result.try(opt_string_opt(table, ["username"]))
  use password <- result.try(resolve_secret_pair(
    table,
    name,
    kind,
    "password",
    "password_env",
    getenv,
  ))
  let subject = kind <> " " <> name
  case token, username, password {
    Some(_), Some(_), _ | Some(_), _, Some(_) ->
      ResultError([
        subject <> " must not combine token/token_env with username/password",
      ])
    Some(token), None, None -> Ok(NatsTokenAuth(token))
    None, Some(username), Some(password) ->
      case string.trim(username) {
        "" -> ResultError([subject <> " has empty username"])
        _ -> Ok(NatsUserPassAuth(username, password))
      }
    None, Some(_), None ->
      ResultError([subject <> " sets username without password/password_env"])
    None, None, Some(_) ->
      ResultError([subject <> " sets password/password_env without username"])
    None, None, None -> Ok(NatsNoAuth)
  }
}

fn decode_destinations(
  doc: Dict(String, Toml),
  getenv: fn(String) -> Result(String, Nil),
) -> Result(List(Destination), List(String)) {
  use tables <- result.try(get_tables(doc, "destinations"))
  map_collect(tables, fn(table) { decode_destination(table, getenv) })
}

fn decode_destination(
  table: Dict(String, Toml),
  getenv: fn(String) -> Result(String, Nil),
) -> Result(Destination, List(String)) {
  use name <- result.try(req_string(table, ["name"]))
  use dest_type <- result.try(opt_string(table, ["type"], "http"))
  case dest_type {
    "http" -> decode_http_destination(table, name, getenv)
    "nats" -> decode_nats_destination(table, name, getenv)
    "mqtt" -> decode_mqtt_destination(table, name, getenv)
    other ->
      ResultError([
        "destination " <> name <> " has unsupported adapter type: " <> other,
      ])
  }
}

fn decode_http_destination(
  table: Dict(String, Toml),
  name: String,
  getenv: fn(String) -> Result(String, Nil),
) -> Result(Destination, List(String)) {
  use _ <- result.try(reject_present_keys(
    table,
    nats_destination_only_keys,
    "destination " <> name,
    "is only valid for type = \"nats\"",
  ))
  use _ <- result.try(reject_present_keys(
    table,
    mqtt_destination_only_keys,
    "destination " <> name,
    "is only valid for type = \"mqtt\"",
  ))
  use url <- result.try(req_string(table, ["url"]))
  use timeout_ms <- result.try(opt_int_opt(table, ["timeout_ms"]))
  use hmac_header <- result.try(opt_string(
    table,
    ["hmac_header"],
    default_hmac_dest_header,
  ))
  use hmac_secret <- result.try(resolve_hmac_secret(
    table,
    name,
    "destination",
    getenv,
  ))
  use bearer_token <- result.try(resolve_bearer_token(
    table,
    name,
    "destination",
    getenv,
  ))
  Ok(HttpDestination(
    name:,
    url:,
    timeout_ms:,
    hmac_secret:,
    hmac_header:,
    bearer_token:,
  ))
}

fn decode_nats_destination(
  table: Dict(String, Toml),
  name: String,
  getenv: fn(String) -> Result(String, Nil),
) -> Result(Destination, List(String)) {
  use _ <- result.try(reject_present_keys(
    table,
    http_destination_only_keys,
    "destination " <> name,
    "is not valid for type = \"nats\"",
  ))
  use _ <- result.try(reject_present_keys(
    table,
    mqtt_destination_only_keys,
    "destination " <> name,
    "is not valid for type = \"nats\"",
  ))
  use broker <- result.try(req_string(table, ["broker"]))
  use subject <- result.try(req_string(table, ["subject"]))
  use timeout_ms <- result.try(opt_int_opt(table, ["timeout_ms"]))
  use auth <- result.try(decode_nats_auth(table, name, "destination", getenv))
  Ok(NatsDestination(name:, broker:, subject:, timeout_ms:, auth:))
}

fn decode_mqtt_destination(
  table: Dict(String, Toml),
  name: String,
  getenv: fn(String) -> Result(String, Nil),
) -> Result(Destination, List(String)) {
  use _ <- result.try(reject_present_keys(
    table,
    http_destination_only_keys,
    "destination " <> name,
    "is not valid for type = \"mqtt\"",
  ))
  use _ <- result.try(reject_present_keys(
    table,
    nats_destination_specific_keys,
    "destination " <> name,
    "is not valid for type = \"mqtt\"",
  ))
  use broker <- result.try(req_string(table, ["broker"]))
  use topic <- result.try(req_string(table, ["topic"]))
  use qos <- result.try(opt_int(table, ["qos"], 0))
  use retain <- result.try(opt_bool(table, ["retain"], False))
  use client_id <- result.try(opt_string_opt(table, ["client_id"]))
  use keepalive <- result.try(opt_int(table, ["keepalive"], 60))
  use timeout_ms <- result.try(opt_int_opt(table, ["timeout_ms"]))
  use auth <- result.try(decode_mqtt_auth(table, name, "destination", getenv))
  Ok(MqttDestination(
    name:,
    broker:,
    topic:,
    qos:,
    retain:,
    client_id:,
    keepalive:,
    timeout_ms:,
    auth:,
  ))
}

fn decode_routes(doc: Dict(String, Toml)) -> Result(List(Route), List(String)) {
  use tables <- result.try(get_tables(doc, "routes"))
  map_collect(tables, decode_route)
}

fn decode_route(table: Dict(String, Toml)) -> Result(Route, List(String)) {
  use name <- result.try(req_string(table, ["name"]))
  use source <- result.try(req_string(table, ["source"]))
  use event <- result.try(req_string(table, ["event"]))
  use destinations <- result.try(req_string_list(table, ["destinations"]))
  // filters(AND) と condition(grouped) は意図が曖昧なため併設を拒否する。
  use _exclusive <- result.try(
    case tom.get(table, ["filters"]), tom.get(table, ["condition"]) {
      Ok(_), Ok(_) ->
        ResultError([
          "route " <> name <> " sets both filters and condition; use only one",
        ])
      _, _ -> Ok(Nil)
    },
  )
  use filters <- result.try(decode_filters(table, name))
  use condition <- result.try(decode_condition(table, name))
  use route_transform <- result.try(decode_transform(table, name))
  Ok(Route(
    name:,
    source:,
    event:,
    destinations:,
    filters:,
    condition:,
    transform: route_transform,
  ))
}

fn decode_transform(
  table: Dict(String, Toml),
  route_name: String,
) -> Result(option.Option(transform.Transform), List(String)) {
  let subject = "route " <> route_name <> " transform"
  case dict.get(table, "transform") {
    ResultError(_) -> Ok(None)
    Ok(tom.Table(inner)) | Ok(tom.InlineTable(inner)) -> {
      let unknown =
        dict.keys(inner)
        |> list.filter(fn(key) { !list.contains(transform_keys, key) })
        |> list.sort(by: string.compare)
        |> list.map(fn(key) { subject <> ": unknown key " <> key })
      case unknown {
        [] -> {
          use rename <- result.try(decode_transform_path_map(
            inner,
            subject,
            "rename",
          ))
          use mapped <- result.try(decode_transform_path_map(
            inner,
            subject,
            "map",
          ))
          use drop <- result.try(decode_transform_string_list(
            inner,
            subject,
            "drop",
          ))
          use select <- result.try(decode_transform_select(inner, subject))
          use set <- result.try(decode_transform_set(inner, subject))
          use event_type <- result.try(decode_transform_type(inner, subject))
          let rule =
            transform.Transform(
              rename:,
              map: mapped,
              select:,
              drop:,
              set:,
              event_type:,
            )
          case transform.validate(rule, subject) {
            [] -> Ok(Some(rule))
            messages -> ResultError(messages)
          }
        }
        messages -> ResultError(messages)
      }
    }
    Ok(_) -> ResultError([subject <> " must be a table"])
  }
}

fn decode_transform_path_map(
  table: Dict(String, Toml),
  subject: String,
  key: String,
) -> Result(List(#(String, String)), List(String)) {
  case dict.get(table, key) {
    ResultError(_) -> Ok([])
    Ok(tom.Table(inner)) | Ok(tom.InlineTable(inner)) ->
      inner
      |> dict.to_list
      |> list.sort(by: fn(a, b) { string.compare(a.0, b.0) })
      |> list.try_map(fn(entry) {
        let #(source, value) = entry
        case value {
          tom.String(target) -> Ok(#(source, target))
          _ ->
            ResultError([
              subject <> ": " <> key <> ".\"" <> source <> "\" must be a string",
            ])
        }
      })
    Ok(_) -> ResultError([subject <> ": " <> key <> " must be a table"])
  }
}

fn decode_transform_string_list(
  table: Dict(String, Toml),
  subject: String,
  key: String,
) -> Result(List(String), List(String)) {
  case dict.get(table, key) {
    ResultError(_) -> Ok([])
    Ok(tom.Array(items)) ->
      list.try_map(items, fn(item) {
        case item {
          tom.String(value) -> Ok(value)
          _ ->
            ResultError([
              subject <> ": " <> key <> " must be an array of strings",
            ])
        }
      })
    Ok(_) ->
      ResultError([subject <> ": " <> key <> " must be an array of strings"])
  }
}

fn decode_transform_select(
  table: Dict(String, Toml),
  subject: String,
) -> Result(option.Option(List(String)), List(String)) {
  case dict.get(table, "select") {
    ResultError(_) -> Ok(None)
    Ok(tom.Array(items)) ->
      list.try_map(items, fn(item) {
        case item {
          tom.String(value) -> Ok(value)
          _ -> ResultError([subject <> ": select must be an array of strings"])
        }
      })
      |> result.map(Some)
    Ok(_) -> ResultError([subject <> ": select must be an array of strings"])
  }
}

fn decode_transform_set(
  table: Dict(String, Toml),
  subject: String,
) -> Result(List(#(String, EventValue)), List(String)) {
  case dict.get(table, "set") {
    ResultError(_) -> Ok([])
    Ok(tom.Table(inner)) | Ok(tom.InlineTable(inner)) ->
      inner
      |> dict.to_list
      |> list.sort(by: fn(a, b) { string.compare(a.0, b.0) })
      |> list.try_map(fn(entry) {
        let #(path, value) = entry
        case transform_toml_value(value) {
          Ok(converted) -> Ok(#(path, converted))
          ResultError(_) ->
            ResultError([
              subject <> ": set." <> path <> " has an unsupported value type",
            ])
        }
      })
    Ok(_) -> ResultError([subject <> ": set must be a table"])
  }
}

fn decode_transform_type(
  table: Dict(String, Toml),
  subject: String,
) -> Result(option.Option(String), List(String)) {
  case dict.get(table, "type") {
    ResultError(_) -> Ok(None)
    Ok(tom.String(value)) -> Ok(Some(value))
    Ok(_) -> ResultError([subject <> ": type must be a string"])
  }
}

/// `set` で書ける値。JSON 互換の TOML 値(string / int / float / bool /
/// array / table)を再帰的に EventValue へ変換する。日時などは非対応。
fn transform_toml_value(value: Toml) -> Result(EventValue, Nil) {
  case value {
    tom.String(text) -> Ok(event.String(text))
    tom.Int(number) -> Ok(event.Int(number))
    tom.Float(number) -> Ok(event.Float(number))
    tom.Bool(flag) -> Ok(event.Bool(flag))
    tom.Array(items) -> {
      use converted <- result.try(list.try_map(items, transform_toml_value))
      Ok(event.Array(converted))
    }
    tom.Table(inner) | tom.InlineTable(inner) -> {
      use converted <- result.try(
        inner
        |> dict.to_list
        |> list.sort(by: fn(a, b) { string.compare(a.0, b.0) })
        |> list.try_map(fn(entry) {
          use converted_value <- result.try(transform_toml_value(entry.1))
          Ok(#(entry.0, converted_value))
        }),
      )
      Ok(event.Object(dict.from_list(converted)))
    }
    _ -> ResultError(Nil)
  }
}

fn decode_filters(
  table: Dict(String, Toml),
  route_name: String,
) -> Result(List(Filter), List(String)) {
  case tom.get(table, ["filters"]) {
    ResultError(tom.NotFound(_)) -> Ok([])
    Ok(tom.ArrayOfTables(tables)) ->
      map_collect(tables, fn(filter_table) {
        decode_filter(filter_table, route_name)
      })
    Ok(tom.Array(items)) ->
      map_collect(items, fn(item) {
        case item {
          tom.Table(inner) | tom.InlineTable(inner) ->
            decode_filter(inner, route_name)
          _ ->
            ResultError(["route " <> route_name <> " filters must be tables"])
        }
      })
    Ok(_) ->
      ResultError(["route " <> route_name <> " filters must be an array"])
    ResultError(tom.WrongType(_, expected, got)) ->
      ResultError([
        "route "
        <> route_name
        <> " filters must be "
        <> expected
        <> ", got "
        <> got,
      ])
  }
}

fn decode_filter(
  table: Dict(String, Toml),
  route_name: String,
) -> Result(Filter, List(String)) {
  decode_filter_at(table, "route " <> route_name)
}

/// `subject` はエラー文言に載せる位置情報(`route <name>` または
/// condition 内の階層位置)。エラー文言の互換性のため legacy 呼び出しは
/// decode_filter 経由で `route <name>` を渡す。
fn decode_filter_at(
  table: Dict(String, Toml),
  subject: String,
) -> Result(Filter, List(String)) {
  use path <- result.try(req_string(table, ["path"]))
  use _ <- result.try(validate_filter_path(path, subject))
  use op_name <- result.try(req_string(table, ["op"]))
  use op <- result.try(
    filter.parse_op(op_name)
    |> result.map_error(fn(message) { [subject <> ": " <> message] }),
  )
  use value <- result.try(case op {
    filter.Exists | filter.NotExists ->
      case tom.get(table, ["value"]) {
        ResultError(tom.NotFound(_)) -> Ok(event.Null)
        Ok(toml) -> toml_value(toml)
        ResultError(tom.WrongType(_, expected, got)) ->
          ResultError(["filter value must be " <> expected <> ", got " <> got])
      }
    _ ->
      case tom.get(table, ["value"]) {
        ResultError(tom.NotFound(_)) ->
          ResultError([subject <> " filter " <> path <> " requires value"])
        Ok(toml) -> toml_value(toml)
        ResultError(tom.WrongType(_, expected, got)) ->
          ResultError(["filter value must be " <> expected <> ", got " <> got])
      }
  })
  Ok(Filter(path:, op:, value:))
}

/// Filter / condition leaf の path は transform / type_from_json と同じ
/// 非空 dotted segment 規則に従う。`metadata.` プレフィックスも含めて
/// 空・先頭/末尾/連続ドットを拒否する。
fn validate_filter_path(
  path: String,
  subject: String,
) -> Result(Nil, List(String)) {
  case transform.valid_path(path) {
    True -> Ok(Nil)
    False ->
      ResultError([
        subject <> " filter path \"" <> path <> "\" is not a valid dotted path",
      ])
  }
}

/// group のネストは root を 1 段として最大 4 段(#36)。leaf は最深 group の下に
/// 置ける(leaf 自体は depth 制限に数えない)。
const max_condition_depth = 4

/// `[routes.condition]` をデコードする。ルートは group ノード(op/filters)。
fn decode_condition(
  table: Dict(String, Toml),
  route_name: String,
) -> Result(Option(Condition), List(String)) {
  let location = "route " <> route_name <> " condition"
  case tom.get(table, ["condition"]) {
    ResultError(tom.NotFound(_)) -> Ok(None)
    Ok(tom.Table(inner)) | Ok(tom.InlineTable(inner)) ->
      decode_condition_group(inner, location, 1)
      |> result.map(Some)
    Ok(_) -> ResultError([location <> " must be a table"])
    ResultError(tom.WrongType(_, expected, got)) ->
      ResultError([location <> " must be " <> expected <> ", got " <> got])
  }
}

/// 1 つの group ノード(`op` + `filters`)をデコードする。
/// `depth` はこの group 自身の深さ(root = 1)。
fn decode_condition_group(
  table: Dict(String, Toml),
  location: String,
  depth: Int,
) -> Result(Condition, List(String)) {
  case depth > max_condition_depth {
    True ->
      ResultError([
        location
        <> " exceeds the maximum condition nesting depth of "
        <> int.to_string(max_condition_depth),
      ])
    False -> {
      use op_name <- result.try(
        req_string(table, ["op"])
        |> result.map_error(fn(messages) {
          list.map(messages, fn(message) { location <> ": " <> message })
        }),
      )
      use op <- result.try(
        filter.parse_group_op(op_name)
        |> result.map_error(fn(message) { [location <> ": " <> message] }),
      )
      use children <- result.try(decode_condition_children(
        table,
        location,
        depth,
      ))
      case children {
        [] -> ResultError([location <> ": group must not be empty"])
        _ -> Ok(filter.Condition(op:, children:))
      }
    }
  }
}

/// group ノードの `filters` 配列をデコードする。各要素は leaf(filters キーなし)
/// か group(filters キーあり)。
fn decode_condition_children(
  table: Dict(String, Toml),
  location: String,
  depth: Int,
) -> Result(List(ConditionNode), List(String)) {
  case tom.get(table, ["filters"]) {
    ResultError(tom.NotFound(_)) ->
      ResultError([location <> " is missing filters"])
    Ok(tom.Array(items)) -> decode_condition_items(items, location, depth)
    Ok(tom.ArrayOfTables(tables)) ->
      decode_condition_items(
        list.map(tables, fn(inner) { tom.Table(inner) }),
        location,
        depth,
      )
    Ok(_) -> ResultError([location <> " filters must be an array of tables"])
    ResultError(tom.WrongType(_, expected, got)) ->
      ResultError([
        location <> " filters must be " <> expected <> ", got " <> got,
      ])
  }
}

fn decode_condition_items(
  items: List(Toml),
  location: String,
  depth: Int,
) -> Result(List(ConditionNode), List(String)) {
  let located =
    list.index_map(items, with: fn(item, index) {
      #(item, location <> " filters[" <> int.to_string(index + 1) <> "]")
    })
  map_collect(located, fn(pair) {
    decode_condition_node(pair.0, pair.1, depth + 1)
  })
}

/// condition の子 1 つを leaf / group のどちらかにデコードする。
fn decode_condition_node(
  item: Toml,
  location: String,
  depth: Int,
) -> Result(ConditionNode, List(String)) {
  case item {
    tom.Table(inner) | tom.InlineTable(inner) ->
      case dict.has_key(inner, "filters"), dict.has_key(inner, "path") {
        True, True ->
          ResultError([
            location <> " mixes filter (path) and group (filters) keys",
          ])
        True, False ->
          decode_condition_group(inner, location, depth)
          |> result.map(filter.Group)
        False, True ->
          decode_filter_at(inner, location)
          |> result.map(filter.Leaf)
        False, False ->
          ResultError([
            location
            <> " must be a filter (path/op/value) or a group (op/filters)",
          ])
      }
    _ -> ResultError([location <> " must be a table"])
  }
}

fn toml_value(toml: Toml) -> Result(EventValue, List(String)) {
  case toml {
    tom.String(text) -> Ok(event.String(text))
    tom.Int(n) -> Ok(event.Int(n))
    tom.Float(n) -> Ok(event.Float(n))
    tom.Bool(flag) -> Ok(event.Bool(flag))
    _ -> ResultError(["unsupported filter value type"])
  }
}

/// `hmac_secret` / `hmac_secret_env` を `resolve_secret_pair` で解決する。
fn resolve_hmac_secret(
  table: Dict(String, Toml),
  name: String,
  kind: String,
  getenv: fn(String) -> Result(String, Nil),
) -> Result(Option(String), List(String)) {
  resolve_secret_pair(
    table,
    name,
    kind,
    "hmac_secret",
    "hmac_secret_env",
    getenv,
  )
}

/// `auth_bearer` / `auth_bearer_env` を解決する。#79: HMAC secret と異なり
/// 値は RFC 6750 の b64token として検証する。空白・タブ・CR/LF・制御文字を
/// 含む値は設定エラーにし、エラー文言に値は一切載せない。
fn resolve_bearer_token(
  table: Dict(String, Toml),
  name: String,
  kind: String,
  getenv: fn(String) -> Result(String, Nil),
) -> Result(Option(String), List(String)) {
  use inline <- result.try(opt_string_opt(table, ["auth_bearer"]))
  use env_name <- result.try(opt_string_opt(table, ["auth_bearer_env"]))
  case inline, env_name {
    Some(_), Some(var) ->
      ResultError([
        kind
        <> " "
        <> name
        <> " sets both auth_bearer and auth_bearer_env ("
        <> var
        <> "); use only one",
      ])
    _, Some(var) ->
      case getenv(var) {
        Ok(value) ->
          case classify_bearer_token(value) {
            BearerTokenEmpty ->
              ResultError([
                kind
                <> " "
                <> name
                <> " references empty environment variable "
                <> var,
              ])
            BearerTokenInvalid ->
              ResultError([
                kind
                <> " "
                <> name
                <> " references invalid bearer token in environment variable "
                <> var
                <> " (auth_bearer_env must match RFC 6750 b64token: no whitespace or control characters)",
              ])
            BearerTokenValid -> Ok(Some(value))
          }
        ResultError(_) ->
          ResultError([
            kind
            <> " "
            <> name
            <> " references missing environment variable "
            <> var,
          ])
      }
    Some(value), None ->
      case classify_bearer_token(value) {
        BearerTokenEmpty ->
          ResultError([kind <> " " <> name <> " has empty auth_bearer"])
        BearerTokenInvalid ->
          ResultError([
            kind
            <> " "
            <> name
            <> " has invalid auth_bearer (must match RFC 6750 b64token: no whitespace or control characters)",
          ])
        BearerTokenValid -> Ok(Some(value))
      }
    None, None -> Ok(None)
  }
}

type BearerTokenCheck {
  BearerTokenValid
  BearerTokenEmpty
  BearerTokenInvalid
}

fn classify_bearer_token(token: String) -> BearerTokenCheck {
  case string.trim(token) {
    "" -> BearerTokenEmpty
    _ ->
      case is_b64token(token) {
        True -> BearerTokenValid
        False -> BearerTokenInvalid
      }
  }
}

/// RFC 6750 2.1: b64token = 1*( ALPHA / DIGIT / "-" / "." / "_" / "~" /
/// "+" / "/" ) *"=". 空は不可、`=` padding は base 文字の後ろの末尾のみ。
fn is_b64token(token: String) -> Bool {
  let chars = string.to_graphemes(token)
  case chars {
    [] -> False
    _ -> b64token_chars(chars, False, False)
  }
}

fn b64token_chars(
  chars: List(String),
  seen_base: Bool,
  in_padding: Bool,
) -> Bool {
  case chars {
    [] -> seen_base
    [char, ..rest] ->
      case is_b64token_base(char) {
        True ->
          case in_padding {
            True -> False
            False -> b64token_chars(rest, True, False)
          }
        False ->
          case char == "=" && seen_base {
            True -> b64token_chars(rest, seen_base, True)
            False -> False
          }
      }
  }
}

fn is_b64token_base(char: String) -> Bool {
  case string.to_utf_codepoints(char) {
    [codepoint] -> {
      let code = string.utf_codepoint_to_int(codepoint)
      is_ascii_alnum(code)
      || code == 45
      // -
      || code == 46
      // .
      || code == 95
      // _
      || code == 126
      // ~
      || code == 43
      // +
      || code == 47
      // /
    }
    _ -> False
  }
}

fn is_ascii_alnum(code: Int) -> Bool {
  code >= 48
  && code <= 57
  || code >= 65
  && code <= 90
  || code >= 97
  && code <= 122
}

/// HMAC secret の inline キーと env 参照キーのペアを解決する。
/// 併設は意図が曖昧なため拒否、空文字・空白のみの値は無意味なため拒否、
/// env が指す変数の欠落は設定エラー。エラー文言に値は一切載せない。
fn resolve_secret_pair(
  table: Dict(String, Toml),
  name: String,
  kind: String,
  inline_key: String,
  env_key: String,
  getenv: fn(String) -> Result(String, Nil),
) -> Result(Option(String), List(String)) {
  use inline <- result.try(opt_string_opt(table, [inline_key]))
  use env_name <- result.try(opt_string_opt(table, [env_key]))
  // inline と env 参照の併設は意図が曖昧なため拒否する。
  // 空文字の secret は検証鍵として無意味なため拒否する。
  case inline, env_name {
    Some(_), Some(var) ->
      ResultError([
        kind
        <> " "
        <> name
        <> " sets both "
        <> inline_key
        <> " and "
        <> env_key
        <> " ("
        <> var
        <> "); use only one",
      ])
    _, Some(var) ->
      case getenv(var) {
        Ok(value) ->
          case string.trim(value) {
            "" ->
              ResultError([
                kind
                <> " "
                <> name
                <> " references empty environment variable "
                <> var,
              ])
            _ -> Ok(Some(value))
          }
        ResultError(_) ->
          ResultError([
            kind
            <> " "
            <> name
            <> " references missing environment variable "
            <> var,
          ])
      }
    Some(value), None ->
      case string.trim(value) {
        "" -> ResultError([kind <> " " <> name <> " has empty " <> inline_key])
        _ -> Ok(Some(value))
      }
    None, None -> Ok(None)
  }
}

fn result_errors(result: Result(a, List(String))) -> List(String) {
  case result {
    ResultError(messages) -> messages
    Ok(_) -> []
  }
}

fn validate(config: Config) -> List(String) {
  let source_names = list.map(config.sources, fn(source) { source.name })
  let destination_names = list.map(config.destinations, destination_name)
  let route_names = list.map(config.routes, fn(route) { route.name })
  list.flatten([
    validate_server(config.server),
    validate_delivery(config.delivery, config.concurrency),
    duplicate_names(source_names, "source"),
    duplicate_names(destination_names, "destination"),
    duplicate_names(route_names, "route"),
    reject_empty_names(source_names, "source"),
    reject_empty_names(destination_names, "destination"),
    reject_empty_names(route_names, "route"),
    list.flat_map(config.sources, validate_source),
    list.flat_map(config.destinations, validate_destination),
    validate_mqtt_client_id_uniqueness(config.sources, config.destinations),
    validate_source_paths(config.sources),
    list.flat_map(config.routes, fn(route) {
      validate_route_names(route, source_names, destination_names)
    }),
  ])
}

fn validate_server(server: ServerConfig) -> List(String) {
  let port = case server.port >= 1 && server.port <= 65_535 {
    True -> []
    False -> ["server.port must be between 1 and 65535"]
  }
  let body = case server.max_body_bytes >= 1 {
    True -> []
    False -> ["server.max_body_bytes must be >= 1"]
  }
  list.append(port, body)
}

fn validate_delivery(policy: Policy, concurrency: Int) -> List(String) {
  let timeout_error = case policy.timeout_ms > max_timeout_ms {
    True ->
      Some("delivery.timeout_ms must be <= " <> int.to_string(max_timeout_ms))
    False -> require_positive(policy.timeout_ms, "delivery.timeout_ms")
  }
  [
    require_positive(policy.max_attempts, "delivery.max_attempts"),
    require_positive(policy.initial_backoff_ms, "delivery.initial_backoff_ms"),
    require_positive(policy.max_backoff_ms, "delivery.max_backoff_ms"),
    timeout_error,
    require_positive(concurrency, "delivery.concurrency"),
    case policy.initial_backoff_ms <= policy.max_backoff_ms {
      True -> None
      False ->
        Some("delivery.initial_backoff_ms must be <= delivery.max_backoff_ms")
    },
  ]
  |> option.values
}

fn validate_source(source: Source) -> List(String) {
  // source 名は POST /events/:source の単一パス要素と照合される。
  // 空や `/` 含みは到達不能な定義になるため config 時に落とす。
  let name_errors = case source.name {
    "" -> ["source name must not be empty"]
    _ ->
      case string.contains(source.name, "/") {
        True -> [
          "source \""
          <> source.name
          <> "\" must not contain '/' (source name is a single path segment)",
        ]
        False -> []
      }
  }
  case source.adapter {
    HttpSource -> {
      let label = "source " <> source.name
      let type_errors = case
        source.type_from_header,
        source.type_from_json,
        source.type_fixed
      {
        None, None, None -> [
          label <> " must set type_from_header, type_from_json, or type_fixed",
        ]
        _, _, _ -> []
      }
      let selector_errors =
        list.flatten([
          validate_type_from_header(source.type_from_header, label),
          validate_type_from_json(source.type_from_json, label),
          validate_type_selector("type_fixed", source.type_fixed, label),
        ])
      let hmac_errors = validate_hmac_header(source.hmac_header, label)
      let auth_conflict_errors =
        validate_auth_header_conflict(
          source.hmac_secret,
          source.hmac_header,
          source.bearer_token,
          label,
        )
      list.flatten([
        name_errors,
        type_errors,
        selector_errors,
        hmac_errors,
        auth_conflict_errors,
      ])
    }
    NatsSource(broker:, subject:, queue_group:, ..) -> {
      let label = "source " <> source.name
      let type_errors = case source.type_from_json, source.type_fixed {
        None, None -> [
          label <> " must set type_from_json or type_fixed for type = \"nats\"",
        ]
        _, _ -> []
      }
      let selector_errors =
        list.append(
          validate_type_from_json(source.type_from_json, label),
          validate_type_selector("type_fixed", source.type_fixed, label),
        )
      let broker_errors = validate_broker(broker, label, nats_broker_spec)
      let subject_errors =
        validate_nats_subject(subject, label <> " subject", True)
      let queue_errors = validate_nats_queue_group(queue_group, label)
      list.flatten([
        name_errors,
        type_errors,
        selector_errors,
        broker_errors,
        subject_errors,
        queue_errors,
      ])
    }
    MqttSource(broker:, topic:, qos:, client_id:, keepalive:, ..) -> {
      let label = "source " <> source.name
      let type_errors = case source.type_from_json, source.type_fixed {
        None, None -> [
          label <> " must set type_from_json or type_fixed for type = \"mqtt\"",
        ]
        _, _ -> []
      }
      let selector_errors =
        list.append(
          validate_type_from_json(source.type_from_json, label),
          validate_type_selector("type_fixed", source.type_fixed, label),
        )
      let broker_errors = validate_broker(broker, label, mqtt_broker_spec)
      let topic_errors =
        validate_mqtt_topic(topic, label <> " topic filter", True)
      let qos_errors = validate_mqtt_qos(qos, label)
      let keepalive_errors = validate_mqtt_keepalive(keepalive, label)
      let client_id_errors = validate_mqtt_client_id(client_id, label)
      list.flatten([
        name_errors,
        type_errors,
        selector_errors,
        broker_errors,
        topic_errors,
        qos_errors,
        keepalive_errors,
        client_id_errors,
      ])
    }
  }
}

fn validate_type_selector(
  key: String,
  value: Option(String),
  label: String,
) -> List(String) {
  case value {
    None -> []
    Some(text) ->
      case string.trim(text) {
        "" -> [label <> " " <> key <> " must not be blank"]
        _ -> []
      }
  }
}

fn validate_type_from_header(
  value: Option(String),
  label: String,
) -> List(String) {
  case value {
    None -> []
    Some(text) ->
      case string.trim(text) {
        "" -> [label <> " type_from_header must not be blank"]
        _ ->
          case is_http_field_name_token(text) {
            True -> []
            False -> [
              label
              <> " type_from_header must be a valid HTTP header field name (RFC 7230 token)",
            ]
          }
      }
  }
}

fn validate_type_from_json(
  value: Option(String),
  label: String,
) -> List(String) {
  case value {
    None -> []
    Some(path) ->
      case string.trim(path) {
        "" -> [label <> " type_from_json must not be blank"]
        _ ->
          case transform.valid_path(path) {
            True -> []
            False -> [
              label
              <> " type_from_json path \""
              <> path
              <> "\" is not a valid dotted path",
            ]
          }
      }
  }
}

type BrokerSpec {
  BrokerSpec(
    schemes: List(String),
    schemes_label: String,
    credential_hint: String,
  )
}

const nats_broker_spec = BrokerSpec(
  schemes: ["nats", "tls"],
  schemes_label: "nats or tls",
  credential_hint: "use token_env or password_env",
)

const mqtt_broker_spec = BrokerSpec(
  schemes: ["mqtt", "mqtts"],
  schemes_label: "mqtt or mqtts",
  credential_hint: "use username and password_env",
)

fn validate_broker(
  broker: String,
  subject: String,
  spec: BrokerSpec,
) -> List(String) {
  case has_control_or_whitespace(broker) {
    True -> [
      subject <> " broker URL must not contain whitespace or control characters",
    ]
    False ->
      case uri.parse(broker) {
        ResultError(_) -> [subject <> " has invalid broker URL"]
        Ok(parsed) -> {
          let scheme_errors = case parsed.scheme {
            Some(scheme) ->
              case list.contains(spec.schemes, scheme) {
                True -> []
                False -> [
                  subject
                  <> " broker URL scheme must be "
                  <> spec.schemes_label
                  <> ", got "
                  <> scheme,
                ]
              }
            None -> [subject <> " has invalid broker URL"]
          }
          let userinfo_errors = case parsed.userinfo {
            None -> []
            Some(_) -> [
              subject
              <> " broker URL must not embed credentials; "
              <> spec.credential_hint,
            ]
          }
          let host_errors = case parsed.host {
            Some(host) if host != "" -> []
            _ -> [subject <> " broker URL must include a host"]
          }
          let port_errors = case parsed.port {
            None ->
              case has_explicit_empty_port(broker) {
                True -> [
                  subject <> " broker URL port must be between 1 and 65535",
                ]
                False -> []
              }
            Some(port) if port >= 1 && port <= 65_535 -> []
            Some(_) -> [
              subject <> " broker URL port must be between 1 and 65535",
            ]
          }
          let rest_errors = case
            parsed.path == "" || parsed.path == "/",
            parsed.query,
            parsed.fragment
          {
            True, None, None -> []
            _, _, _ -> [
              subject <> " broker URL must not include path, query, or fragment",
            ]
          }
          list.flatten([
            scheme_errors,
            userinfo_errors,
            host_errors,
            port_errors,
            rest_errors,
          ])
        }
      }
  }
}

/// `scheme://authority` の authority が明示的な空 port(末尾 `:`)で終わるかを
/// 生の文字列で検出する。`uri.parse` は `host:` `[::1]:` を port 未指定として
/// 扱うため、`/` `?` `#` の手前までの authority 末尾を確認する。
fn has_explicit_empty_port(url: String) -> Bool {
  case string.split_once(url, on: "://") {
    ResultError(_) -> False
    Ok(#(_scheme, rest)) -> {
      let authority =
        rest
        |> truncate_at("/")
        |> truncate_at("?")
        |> truncate_at("#")
      string.ends_with(authority, ":")
    }
  }
}

fn truncate_at(text: String, delimiter: String) -> String {
  case string.split_once(text, on: delimiter) {
    Ok(#(before, _)) -> before
    ResultError(_) -> text
  }
}

/// NATS subject 検証。`allow_wildcards = True` は購読用 (`*` 単一 token、
/// `>` 最終 token)、False は publish 用の具体 subject(ワイルドカード禁止)。
fn validate_nats_subject(
  value: String,
  subject: String,
  allow_wildcards: Bool,
) -> List(String) {
  case value {
    "" -> [subject <> " must not be empty"]
    _ ->
      case has_control_or_whitespace(value) {
        True -> [
          subject <> " must not contain whitespace or control characters",
        ]
        False -> {
          let tokens = string.split(value, ".")
          let empty_tokens = list.any(tokens, fn(token) { token == "" })
          let #(_last, token_errors) =
            list.fold(tokens, #(0, []), fn(acc, token) {
              let #(index, errors) = acc
              let is_last = index == list.length(tokens) - 1
              let token_errors = case token, allow_wildcards {
                "", _ -> []
                "*", True -> []
                "*", False -> [subject <> " must be concrete (no wildcards)"]
                ">", True if !is_last -> [
                  subject <> " wildcard '>' must be the final token",
                ]
                ">", True -> []
                ">", False -> [subject <> " must be concrete (no wildcards)"]
                _, _ ->
                  case
                    string.contains(token, "*") || string.contains(token, ">")
                  {
                    True -> [
                      subject
                      <> " has invalid wildcard token (wildcards must be a whole token)",
                    ]
                    False -> []
                  }
              }
              #(index + 1, list.append(errors, token_errors))
            })
          list.append(
            case empty_tokens {
              True -> [subject <> " must not contain empty tokens"]
              False -> []
            },
            token_errors,
          )
        }
      }
  }
}

/// MQTT topic filter / topic name 検証。`allow_wildcards = True` は購読用
/// (`+` 単一 level、`#` 最終 level かつ level 全体)、False は publish 用。
fn validate_mqtt_topic(
  value: String,
  subject: String,
  allow_wildcards: Bool,
) -> List(String) {
  case value {
    "" -> [subject <> " must not be empty"]
    _ ->
      case has_control_or_whitespace(value) {
        True -> [
          subject <> " must not contain whitespace or control characters",
        ]
        False ->
          case string.byte_size(value) > 65_535 {
            True -> [subject <> " must be at most 65535 bytes"]
            False ->
              case allow_wildcards {
                False ->
                  case
                    string.contains(value, "+") || string.contains(value, "#")
                  {
                    True -> [subject <> " must be concrete (no wildcards)"]
                    False -> []
                  }
                True -> {
                  let levels = string.split(value, "/")
                  let last = list.length(levels) - 1
                  validate_mqtt_topic_levels(levels, subject, 0, last)
                }
              }
          }
      }
  }
}

fn validate_mqtt_topic_levels(
  levels: List(String),
  subject: String,
  index: Int,
  last: Int,
) -> List(String) {
  case levels {
    [] -> []
    [level, ..rest] -> {
      let errors = case level {
        "#" ->
          case index == last {
            True -> []
            False -> [subject <> " wildcard '#' must be the final level"]
          }
        "+" -> []
        _ ->
          case string.contains(level, "+") || string.contains(level, "#") {
            True -> [
              subject <> " wildcards '+' and '#' must occupy an entire level",
            ]
            False -> []
          }
      }
      list.append(
        errors,
        validate_mqtt_topic_levels(rest, subject, index + 1, last),
      )
    }
  }
}

fn validate_mqtt_qos(qos: Int, label: String) -> List(String) {
  case qos {
    0 | 1 -> []
    2 -> [label <> " qos 2 is not supported (only qos 0 or 1)"]
    _ -> [label <> " qos must be 0 or 1"]
  }
}

fn validate_mqtt_keepalive(keepalive: Int, label: String) -> List(String) {
  case keepalive >= 1 && keepalive <= 65_535 {
    True -> []
    False -> [label <> " keepalive must be between 1 and 65535 seconds"]
  }
}

fn validate_mqtt_client_id(
  client_id: Option(String),
  label: String,
) -> List(String) {
  case client_id {
    None -> []
    Some(id) ->
      case string.trim(id) {
        "" -> [label <> " client_id must not be empty"]
        _ ->
          case string.byte_size(id) > 65_535 {
            True -> [label <> " client_id must be at most 65535 bytes"]
            False ->
              case has_control_or_whitespace(id) {
                True -> [
                  label
                  <> " client_id must not contain whitespace or control characters",
                ]
                False -> []
              }
          }
      }
  }
}

fn validate_nats_queue_group(
  queue_group: Option(String),
  label: String,
) -> List(String) {
  case queue_group {
    None -> []
    Some(value) ->
      case value {
        "" -> [label <> " queue_group must not be empty"]
        _ ->
          case has_control_or_whitespace(value) {
            True -> [
              label
              <> " queue_group must not contain whitespace or control characters",
            ]
            False ->
              case string.contains(value, "*") || string.contains(value, ">") {
                True -> [label <> " queue_group must not contain wildcards"]
                False -> []
              }
          }
      }
  }
}

/// C0(<=0x1F)・DEL/C1(0x7F..0x9F)・Unicode White_Space をすべて拒否する。
/// NBSP / OGHAM SPACE MARK / U+2000..200A / LINE SE PARAGRAPH SEP /
/// NARROW NO-BREAK SPACE / MEDIUM MATH SPACE / IDEOGRAPHIC SPACE を含む。
fn is_control_or_whitespace_code(code: Int) -> Bool {
  code <= 0x1F
  || code >= 0x7F
  && code <= 0x9F
  || code == 0x20
  || code == 0xA0
  || code == 0x1680
  || code >= 0x2000
  && code <= 0x200A
  || code == 0x2028
  || code == 0x2029
  || code == 0x202F
  || code == 0x205F
  || code == 0x3000
}

fn has_control_or_whitespace(text: String) -> Bool {
  string.to_utf_codepoints(text)
  |> list.any(fn(codepoint) {
    is_control_or_whitespace_code(string.utf_codepoint_to_int(codepoint))
  })
}

/// `sources.path` の個別の構文規則。重複・予約パス衝突は全体照合で扱う。
fn validate_source_path(source: Source) -> List(String) {
  let subject = "source " <> source.name <> " path"
  let empty = case source.path {
    "" -> [subject <> " must not be empty"]
    _ -> []
  }
  let starts = case string.starts_with(source.path, "/") {
    True -> []
    False -> [subject <> " must start with '/'"]
  }
  let root = case source.path == "/" {
    True -> [subject <> " must not be '/'"]
    False -> []
  }
  let forbidden =
    string.contains(source.path, "?")
    || string.contains(source.path, "#")
    || has_control_or_whitespace(source.path)
  let chars = case forbidden {
    True -> [
      subject <> " must not contain '?', '#' or whitespace/control characters",
    ]
    False -> []
  }
  list.append(empty, list.append(starts, list.append(root, chars)))
}

/// HTTP source の受信パス照合: 個別の構文規則・重複・予約パス衝突を拒否する。
/// NATS source は HTTP パスを持たないため対象外。
fn validate_source_paths(sources: List(Source)) -> List(String) {
  let http_sources = list.filter(sources, source_is_http)
  let syntax = list.flat_map(http_sources, validate_source_path)
  let reserved = ["/health", "/ready", "/metrics"]
  let #(_seen, dups, collided) =
    list.fold(http_sources, #(dict.new(), [], []), fn(acc, source) {
      let #(seen, dups, collided) = acc
      let dups = case dict.get(seen, source.path) {
        Ok(_) -> [
          "duplicate source path: "
            <> source.path
            <> " (defined by "
            <> source.name
            <> ")",
          ..dups
        ]
        ResultError(_) -> dups
      }
      let collided = case list.contains(reserved, source.path) {
        True -> [
          "source path "
            <> source.path
            <> " collides with a reserved ingress endpoint",
          ..collided
        ]
        False -> collided
      }
      #(dict.insert(seen, source.path, True), dups, collided)
    })
  let #(dups, collided) = #(list.reverse(dups), list.reverse(collided))
  list.append(syntax, list.append(dups, collided))
}

/// RFC 7230 3.2.6 の tchar のみを許可する HTTP header field-name 検証。
/// 空白・CR/LF・`:`・制御文字・非 ASCII をすべて拒否する。
fn is_http_field_name_token(name: String) -> Bool {
  case name {
    "" -> False
    _ ->
      string.to_utf_codepoints(name)
      |> list.all(fn(codepoint) {
        is_http_tchar(string.utf_codepoint_to_int(codepoint))
      })
  }
}

fn is_http_tchar(code: Int) -> Bool {
  is_ascii_alnum(code)
  || code == 33
  // !
  || code == 35
  // #
  || code == 36
  // $
  || code == 37
  // %
  || code == 38
  // &
  || code == 39
  // '
  || code == 42
  // *
  || code == 43
  // +
  || code == 45
  // -
  || code == 46
  // .
  || code == 94
  // ^
  || code == 95
  // _
  || code == 96
  // `
  || code == 124
  // |
  || code == 126
  // ~
}

fn validate_hmac_header(header: String, subject: String) -> List(String) {
  case string.trim(header) {
    "" -> [subject <> " hmac_header must not be empty"]
    _ ->
      case is_http_field_name_token(header) {
        True -> []
        False -> [
          subject
          <> " hmac_header must be a valid HTTP header field name (RFC 7230 token)",
        ]
      }
  }
}

/// HMAC と Bearer の両方が有効な場合、hmac_header が Authorization だと
/// Authorization ヘッダが重複するため設定エラーにする(大文字小文字は無視)。
/// 片方だけ有効なら Authorization を hmac_header に使える。
fn validate_auth_header_conflict(
  hmac_secret: Option(String),
  hmac_header: String,
  bearer_token: Option(String),
  subject: String,
) -> List(String) {
  case hmac_secret, bearer_token {
    Some(_), Some(_) ->
      case string.lowercase(hmac_header) == "authorization" {
        True -> [
          subject
          <> " hmac_header must not be Authorization when both HMAC (hmac_secret/hmac_secret_env) and auth_bearer/auth_bearer_env are configured",
        ]
        False -> []
      }
    _, _ -> []
  }
}

/// Erlang の `receive after` が受け付ける最大タイムアウト(ms)。
const max_timeout_ms = 4_294_967_295

fn validate_timeout_ms(
  timeout_ms: Option(Int),
  subject: String,
) -> List(String) {
  case timeout_ms {
    None -> []
    Some(ms) if ms >= 1 && ms <= max_timeout_ms -> []
    Some(ms) if ms < 1 -> [subject <> " timeout_ms must be >= 1"]
    Some(_) -> [
      subject <> " timeout_ms must be <= " <> int.to_string(max_timeout_ms),
    ]
  }
}

fn validate_destination(destination: Destination) -> List(String) {
  case destination {
    HttpDestination(
      name:,
      url:,
      timeout_ms:,
      hmac_secret:,
      hmac_header:,
      bearer_token:,
    ) -> {
      let label = "destination " <> name
      let url_errors = validate_http_destination_url(url, name)
      let timeout_errors = validate_timeout_ms(timeout_ms, label)
      let hmac_errors = validate_hmac_header(hmac_header, label)
      let auth_conflict_errors =
        validate_auth_header_conflict(
          hmac_secret,
          hmac_header,
          bearer_token,
          label,
        )
      list.flatten([
        url_errors,
        timeout_errors,
        hmac_errors,
        auth_conflict_errors,
      ])
    }
    NatsDestination(name:, broker:, subject:, timeout_ms:, ..) -> {
      let label = "destination " <> name
      let broker_errors = validate_broker(broker, label, nats_broker_spec)
      let subject_errors =
        validate_nats_subject(subject, label <> " subject", False)
      let timeout_errors = validate_timeout_ms(timeout_ms, label)
      list.flatten([broker_errors, subject_errors, timeout_errors])
    }
    MqttDestination(
      name:,
      broker:,
      topic:,
      qos:,
      client_id:,
      keepalive:,
      timeout_ms:,
      ..,
    ) -> {
      let label = "destination " <> name
      let broker_errors = validate_broker(broker, label, mqtt_broker_spec)
      let topic_errors = validate_mqtt_topic(topic, label <> " topic", False)
      let qos_errors = validate_mqtt_qos(qos, label)
      let keepalive_errors = validate_mqtt_keepalive(keepalive, label)
      let client_id_errors = validate_mqtt_client_id(client_id, label)
      let timeout_errors = validate_timeout_ms(timeout_ms, label)
      list.flatten([
        broker_errors,
        topic_errors,
        qos_errors,
        keepalive_errors,
        client_id_errors,
        timeout_errors,
      ])
    }
  }
}

/// HTTP Destination URL 検証。scheme は http/https、host は非空、
/// port は未指定または 1..65535 を要求する(broker URL と同じ範囲)。
fn validate_http_destination_url(url: String, name: String) -> List(String) {
  let label = "destination " <> name
  case uri.parse(url) {
    ResultError(_) -> [label <> " has invalid URL"]
    Ok(parsed) ->
      case parsed.scheme {
        None -> [label <> " has invalid URL"]
        Some(scheme) ->
          case scheme == "http" || scheme == "https" {
            False -> [
              label
              <> " has invalid URL: scheme must be http or https, got "
              <> scheme,
            ]
            True -> {
              let host_errors = case parsed.host {
                Some(host) if host != "" -> []
                _ -> [label <> " has invalid URL: host must not be empty"]
              }
              let port_errors = case parsed.port {
                None ->
                  case has_explicit_empty_port(url) {
                    True -> [
                      label
                      <> " has invalid URL: port must be between 1 and 65535",
                    ]
                    False -> []
                  }
                Some(port) if port >= 1 && port <= 65_535 -> []
                Some(_) -> [
                  label <> " has invalid URL: port must be between 1 and 65535",
                ]
              }
              list.append(host_errors, port_errors)
            }
          }
      }
  }
}

/// 明示的な MQTT client_id が同じ broker 上で複数接続に使われると、
/// broker が同一 ClientId のセッションを奪い合って再接続ループになる。
/// source / destination の全体で `(broker, client_id)` の重複を拒否する。
/// broker は実行時 parse_broker と同じ接続先同一性 (scheme 小文字化・
/// host 小文字化・既定ポート補完・許容される trailing `/` の無視) で比較し、
/// `mqtt` と `mqtts` は別トランスポートとして区別する。
/// client_id は大文字小文字を区別し、未指定(None、自動生成)は競合しない。
fn validate_mqtt_client_id_uniqueness(
  sources: List(Source),
  destinations: List(Destination),
) -> List(String) {
  let source_entries =
    list.filter_map(sources, fn(source) {
      case source.adapter {
        MqttSource(broker:, client_id: Some(client_id), ..) ->
          Ok(#(broker, client_id, "source " <> source.name))
        _ -> ResultError(Nil)
      }
    })
  let destination_entries =
    list.filter_map(destinations, fn(destination) {
      case destination {
        MqttDestination(name:, broker:, client_id: Some(client_id), ..) ->
          Ok(#(broker, client_id, "destination " <> name))
        _ -> ResultError(Nil)
      }
    })
  let entries = list.append(source_entries, destination_entries)
  let #(_seen, errors) =
    list.fold(entries, #(dict.new(), []), fn(acc, entry) {
      let #(broker, client_id, label) = entry
      let #(seen, errors) = acc
      let key = case canonical_mqtt_broker_identity(broker) {
        Ok(#(scheme, host, port)) -> #(scheme, host, port, client_id)
        ResultError(_) -> #("raw", broker, 0, client_id)
      }
      case dict.get(seen, key) {
        Ok(first_label) -> #(seen, [
          first_label
            <> " and "
            <> label
            <> " configure the same explicit MQTT client_id for the same broker; use a unique client_id per connection",
          ..errors
        ])
        ResultError(_) -> #(dict.insert(seen, key, label), errors)
      }
    })
  list.reverse(errors)
}

/// MQTT broker URL を実行時 parse_broker と同じ接続先同一性へ正規化する。
/// scheme は小文字化し `mqtt`(tcp, 既定 1883) / `mqtts`(ssl, 既定 8883) を
/// 区別する。host は小文字化し、明示ポートが無ければ scheme の既定ポートを
/// 補完する。validator が許容する trailing `/` は同一視するため path は見ない。
/// 構文エラーや未対応 scheme は個別検証で拒否されるため Error を返し、
/// 呼出側は raw broker 文字列で安全に重複検出のみ継続する。
fn canonical_mqtt_broker_identity(
  broker: String,
) -> Result(#(String, String, Int), Nil) {
  case uri.parse(broker) {
    ResultError(_) -> ResultError(Nil)
    Ok(parsed) ->
      case parsed.scheme, parsed.host {
        Some(scheme), Some(host) if host != "" -> {
          let normalized_scheme = string.lowercase(scheme)
          let default_port = case normalized_scheme {
            "mqtt" -> Ok(1883)
            "mqtts" -> Ok(8883)
            _ -> ResultError(Nil)
          }
          case default_port {
            ResultError(_) -> ResultError(Nil)
            Ok(default_port) -> {
              let port = case parsed.port {
                Some(port) -> port
                None -> default_port
              }
              Ok(#(normalized_scheme, string.lowercase(host), port))
            }
          }
        }
        _, _ -> ResultError(Nil)
      }
  }
}

fn validate_route_names(
  route: Route,
  sources: List(String),
  destinations: List(String),
) -> List(String) {
  let source_ok = list.contains(sources, route.source)
  let source_error = case source_ok {
    True -> []
    False -> [
      "route " <> route.name <> " references unknown source " <> route.source,
    ]
  }
  let empty_error = case route.destinations {
    [] -> ["route " <> route.name <> " must list at least one destination"]
    _ -> []
  }
  let event_error = case string.trim(route.event) {
    "" -> ["route " <> route.name <> " event must not be empty"]
    _ -> []
  }
  let dest_errors =
    list.filter_map(route.destinations, fn(dest) {
      case list.contains(destinations, dest) {
        True -> ResultError(Nil)
        False ->
          Ok(
            "route " <> route.name <> " references unknown destination " <> dest,
          )
      }
    })
  list.append(
    source_error,
    list.append(event_error, list.append(empty_error, dest_errors)),
  )
}

/// 空・空白のみの name を拒否する。空 source 名は到達不能、
/// 空 route/destination 名は参照解決を曖昧にするため。
fn reject_empty_names(names: List(String), kind: String) -> List(String) {
  case list.any(names, fn(name) { string.trim(name) == "" }) {
    True -> [kind <> " name must not be empty"]
    False -> []
  }
}

fn duplicate_names(names: List(String), kind: String) -> List(String) {
  let #(_seen, dups) =
    list.fold(names, #(dict.new(), []), fn(acc, name) {
      let #(seen, dups) = acc
      case dict.get(seen, name) {
        Ok(_) -> #(seen, ["duplicate " <> kind <> " name: " <> name, ..dups])
        ResultError(_) -> #(dict.insert(seen, name, True), dups)
      }
    })
  list.reverse(dups)
}

fn require_positive(value: Int, label: String) -> Option(String) {
  case value >= 1 {
    True -> None
    False -> Some(label <> " must be >= 1")
  }
}

fn get_tables(
  doc: Dict(String, Toml),
  key: String,
) -> Result(List(Dict(String, Toml)), List(String)) {
  case tom.get(doc, [key]) {
    ResultError(tom.NotFound(_)) -> Ok([])
    Ok(tom.ArrayOfTables(tables)) -> Ok(tables)
    Ok(tom.Array(items)) ->
      list.try_map(items, fn(item) {
        case item {
          tom.Table(table) | tom.InlineTable(table) -> Ok(table)
          _ -> ResultError(Nil)
        }
      })
      |> result.map_error(fn(_) { [key <> " must be an array of tables"] })
    Ok(_) -> ResultError([key <> " must be an array of tables"])
    ResultError(tom.WrongType(_, expected, got)) ->
      ResultError([key <> " must be " <> expected <> ", got " <> got])
  }
}

fn req_string(
  table: Dict(String, Toml),
  key: List(String),
) -> Result(String, List(String)) {
  case tom.get_string(table, key) {
    Ok(value) -> Ok(value)
    ResultError(tom.NotFound(_)) -> ResultError(["missing " <> key_label(key)])
    ResultError(tom.WrongType(_, expected, got)) ->
      ResultError([key_label(key) <> " must be " <> expected <> ", got " <> got])
  }
}

fn opt_string(
  table: Dict(String, Toml),
  key: List(String),
  default: String,
) -> Result(String, List(String)) {
  case tom.get_string(table, key) {
    Ok(value) -> Ok(value)
    ResultError(tom.NotFound(_)) -> Ok(default)
    ResultError(tom.WrongType(_, expected, got)) ->
      ResultError([key_label(key) <> " must be " <> expected <> ", got " <> got])
  }
}

fn opt_string_opt(
  table: Dict(String, Toml),
  key: List(String),
) -> Result(Option(String), List(String)) {
  case tom.get_string(table, key) {
    Ok(value) -> Ok(Some(value))
    ResultError(tom.NotFound(_)) -> Ok(None)
    ResultError(tom.WrongType(_, expected, got)) ->
      ResultError([key_label(key) <> " must be " <> expected <> ", got " <> got])
  }
}

fn opt_int(
  table: Dict(String, Toml),
  key: List(String),
  default: Int,
) -> Result(Int, List(String)) {
  case tom.get_int(table, key) {
    Ok(value) -> Ok(value)
    ResultError(tom.NotFound(_)) -> Ok(default)
    ResultError(tom.WrongType(_, expected, got)) ->
      ResultError([key_label(key) <> " must be " <> expected <> ", got " <> got])
  }
}

fn opt_int_opt(
  table: Dict(String, Toml),
  key: List(String),
) -> Result(Option(Int), List(String)) {
  case tom.get_int(table, key) {
    Ok(value) -> Ok(Some(value))
    ResultError(tom.NotFound(_)) -> Ok(None)
    ResultError(tom.WrongType(_, expected, got)) ->
      ResultError([key_label(key) <> " must be " <> expected <> ", got " <> got])
  }
}

fn opt_bool(
  table: Dict(String, Toml),
  key: List(String),
  default: Bool,
) -> Result(Bool, List(String)) {
  case tom.get_bool(table, key) {
    Ok(value) -> Ok(value)
    ResultError(tom.NotFound(_)) -> Ok(default)
    ResultError(tom.WrongType(_, expected, got)) ->
      ResultError([key_label(key) <> " must be " <> expected <> ", got " <> got])
  }
}

fn req_string_list(
  table: Dict(String, Toml),
  key: List(String),
) -> Result(List(String), List(String)) {
  case tom.get_array(table, key) {
    ResultError(tom.NotFound(_)) -> ResultError(["missing " <> key_label(key)])
    ResultError(tom.WrongType(_, expected, got)) ->
      ResultError([key_label(key) <> " must be " <> expected <> ", got " <> got])
    Ok(items) ->
      list.try_map(items, fn(item) {
        case item {
          tom.String(value) -> Ok(value)
          _ -> ResultError(Nil)
        }
      })
      |> result.map_error(fn(_) {
        [key_label(key) <> " must be an array of strings"]
      })
  }
}

fn map_collect(
  items: List(a),
  fun: fn(a) -> Result(b, List(String)),
) -> Result(List(b), List(String)) {
  let #(oks, errors) =
    list.fold(items, #([], []), fn(acc, item) {
      let #(oks, errors) = acc
      case fun(item) {
        Ok(value) -> #([value, ..oks], errors)
        ResultError(messages) -> #(oks, list.append(errors, messages))
      }
    })
  case errors {
    [] -> Ok(list.reverse(oks))
    _ -> ResultError(errors)
  }
}

fn key_label(key: List(String)) -> String {
  string.join(key, ".")
}

// ---------------------------------------------------------------------------
// 未知キー警告 (Task B)
// 未知キーは失敗させず、Config.warnings に載せて stderr へ出すだけ。
// ---------------------------------------------------------------------------

const server_keys = ["host", "port", "max_body_bytes"]

const storage_keys = ["path"]

const retention_keys = ["succeeded_days", "dead_letter_days", "events_days"]

const log_keys = ["level", "async", "queue_limit"]

const delivery_keys = [
  "max_attempts",
  "initial_backoff_ms",
  "max_backoff_ms",
  "timeout_ms",
  "jitter",
  "concurrency",
]

const source_keys = [
  "name",
  "type",
  "broker",
  "subject",
  "queue_group",
  "token",
  "token_env",
  "username",
  "password",
  "password_env",
  "topic",
  "qos",
  "client_id",
  "keepalive",
  "path",
  "type_from_header",
  "type_from_json",
  "type_fixed",
  "hmac_header",
  "hmac_secret",
  "hmac_secret_env",
  "auth_bearer",
  "auth_bearer_env",
]

const destination_keys = [
  "name",
  "type",
  "url",
  "broker",
  "subject",
  "token",
  "token_env",
  "username",
  "password",
  "password_env",
  "topic",
  "qos",
  "retain",
  "client_id",
  "keepalive",
  "timeout_ms",
  "hmac_header",
  "hmac_secret",
  "hmac_secret_env",
  "auth_bearer",
  "auth_bearer_env",
]

const route_keys = [
  "name",
  "source",
  "event",
  "destinations",
  "filters",
  "condition",
  "transform",
]

const transform_keys = ["rename", "map", "select", "drop", "set", "type"]

const filter_keys = ["path", "op", "value"]

/// condition の group ノードのキー。leaf ノードは filter_keys と同じ形。
const condition_group_keys = ["op", "filters"]

const top_level_keys = [
  "server",
  "storage",
  "retention",
  "delivery",
  "log",
  "sources",
  "destinations",
  "routes",
]

/// 失敗させない未知キー検出。構造が想定と異なれば decode 側が別途エラーにするため、
/// ここでは未知キーの報告のみ行い、常に非破壊で返す。
fn collect_warnings(doc: Dict(String, Toml)) -> List(String) {
  list.flatten([
    warn_top_level_keys(doc),
    warn_table_keys(doc, "server", server_keys),
    warn_table_keys(doc, "storage", storage_keys),
    warn_table_keys(doc, "retention", retention_keys),
    warn_table_keys(doc, "delivery", delivery_keys),
    warn_table_keys(doc, "log", log_keys),
    warn_row_keys(doc, "sources", source_keys, "source"),
    warn_row_keys(doc, "destinations", destination_keys, "destination"),
    warn_route_tables(doc),
  ])
}

/// 未知のトップレベルセクション/キー (`[log]` や `[servr]` など)。
fn warn_top_level_keys(doc: Dict(String, Toml)) -> List(String) {
  dict.keys(doc)
  |> list.filter(fn(key) { !list.contains(top_level_keys, key) })
  |> list.map(fn(key) { "unknown config key at top level: " <> key })
}

/// 単一 `[section]` テーブルの未知キー。
fn warn_table_keys(
  doc: Dict(String, Toml),
  section: String,
  allowed: List(String),
) -> List(String) {
  case dict.get(doc, section) {
    Ok(tom.Table(inner)) | Ok(tom.InlineTable(inner)) ->
      unknown_key_messages(dict.keys(inner), allowed, "[" <> section <> "]")
    _ -> []
  }
}

/// `[[section]]` の各テーブルの未知キー。
fn warn_row_keys(
  doc: Dict(String, Toml),
  section: String,
  allowed: List(String),
  kind: String,
) -> List(String) {
  collect_row_tables(doc, section)
  |> list.index_map(with: fn(row, index) {
    let subject = case dict.get(row, "name") {
      Ok(tom.String(name)) -> kind <> " " <> name
      _ -> section <> "[" <> int.to_string(index + 1) <> "]"
    }
    unknown_key_messages(dict.keys(row), allowed, subject)
  })
  |> list.flatten
}

/// routes は row 本体に加え、各 row の `filters` / `condition` テーブル群の
/// 未知キーも報告する。
fn warn_route_tables(doc: Dict(String, Toml)) -> List(String) {
  collect_row_tables(doc, "routes")
  |> list.index_map(with: fn(row, index) {
    let subject = case dict.get(row, "name") {
      Ok(tom.String(name)) -> "route " <> name
      _ -> "routes[" <> int.to_string(index + 1) <> "]"
    }
    let own = unknown_key_messages(dict.keys(row), route_keys, subject)
    let filter_msgs =
      case dict.get(row, "filters") {
        Ok(tom.ArrayOfTables(tables)) -> tables
        Ok(tom.Array(items)) ->
          list.filter_map(items, fn(item) {
            case item {
              tom.Table(table) | tom.InlineTable(table) -> Ok(table)
              _ -> ResultError(Nil)
            }
          })
        _ -> []
      }
      |> list.index_map(with: fn(filter_table, f_index) {
        unknown_key_messages(
          dict.keys(filter_table),
          filter_keys,
          subject <> " filters[" <> int.to_string(f_index + 1) <> "]",
        )
      })
      |> list.flatten
    let condition_msgs = case dict.get(row, "condition") {
      Ok(tom.Table(table)) | Ok(tom.InlineTable(table)) ->
        warn_condition_table(table, subject <> " condition")
      _ -> []
    }
    list.append(own, list.append(filter_msgs, condition_msgs))
  })
  |> list.flatten
}

/// condition ツリーの未知キー。group ノード(filters キーあり)は op/filters、
/// leaf ノードは path/op/value を許可し、group は子へ再帰する。
/// decode は group と leaf の混在を先にエラーにするため、ここは有効な形だけを扱う。
fn warn_condition_table(
  table: Dict(String, Toml),
  subject: String,
) -> List(String) {
  let allowed = case dict.has_key(table, "filters") {
    True -> condition_group_keys
    False -> filter_keys
  }
  let own = unknown_key_messages(dict.keys(table), allowed, subject)
  let nested = case dict.has_key(table, "filters") {
    True ->
      case dict.get(table, "filters") {
        Ok(tom.Array(items)) -> items
        Ok(tom.ArrayOfTables(tables)) ->
          list.map(tables, fn(inner) { tom.Table(inner) })
        _ -> []
      }
      |> list.index_map(with: fn(item, index) {
        case item {
          tom.Table(inner) | tom.InlineTable(inner) ->
            warn_condition_table(
              inner,
              subject <> " filters[" <> int.to_string(index + 1) <> "]",
            )
          _ -> []
        }
      })
      |> list.flatten
    False -> []
  }
  list.append(own, nested)
}

/// `[[section]]` 相当のテーブル一覧を、構造が違えば空で返す (非破壊)。
fn collect_row_tables(
  doc: Dict(String, Toml),
  section: String,
) -> List(Dict(String, Toml)) {
  case dict.get(doc, section) {
    Ok(tom.ArrayOfTables(tables)) -> tables
    Ok(tom.Array(items)) ->
      list.filter_map(items, fn(item) {
        case item {
          tom.Table(table) | tom.InlineTable(table) -> Ok(table)
          _ -> ResultError(Nil)
        }
      })
    _ -> []
  }
}

fn unknown_key_messages(
  keys: List(String),
  allowed: List(String),
  subject: String,
) -> List(String) {
  keys
  |> list.filter(fn(key) { !list.contains(allowed, key) })
  |> list.map(fn(key) { "unknown config key in " <> subject <> ": " <> key })
}
