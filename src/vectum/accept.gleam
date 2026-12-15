import gleam/dict
import gleam/int
import gleam/list
import gleam/option.{type Option, None, Some}
import gleam/result
import gleam/string
import vectum/bearer
import vectum/config.{
  type Config, type Source, HttpSource, MqttSource, NatsSource,
}
import vectum/event.{type Event, Event}
import vectum/hmac
import vectum/id
import vectum/route

pub type Reject {
  Reject(status: Int, reason: String)
}

pub type Accepted {
  Accepted(event: Event, deliveries: List(route.PlannedDelivery))
}

pub fn normalize(
  config: Config,
  source_name: String,
  content_type: String,
  headers: List(#(String, String)),
  body: String,
  timestamp: String,
  event_id: String,
) -> Result(Accepted, Reject) {
  use source <- result.try(require_http_source(config, source_name))
  use _ <- result.try(require_json_content_type(content_type))
  use _ <- result.try(verify_hmac(source, headers, body))
  use _ <- result.try(verify_bearer(source, headers))
  use data <- result.try(parse_body(body))
  use event_type <- result.try(extract_event_type(source, headers, data))
  let event =
    Event(
      id: event_id,
      source: source.name,
      event_type:,
      timestamp:,
      data:,
      metadata: collect_metadata(headers, source.hmac_header),
    )
  finish(config, event, False)
}

/// NATS Source の受信正規化。HTTP 固有の Content-Type / HMAC / Bearer 検証は
/// 行わず、JSON payload と `type_from_json` / `type_fixed` から Event を作る。
/// metadata には NATS subject / reply / queue_group を小文字キーで入れる。
pub fn normalize_nats(
  config: Config,
  source_name: String,
  subject: String,
  reply: String,
  queue_group: Option(String),
  body: String,
  timestamp: String,
  event_id: String,
) -> Result(Accepted, Reject) {
  use source <- result.try(require_nats_source(config, source_name))
  use data <- result.try(parse_body(body))
  use event_type <- result.try(extract_adapter_event_type(source, data))
  let event =
    Event(
      id: event_id,
      source: source.name,
      event_type:,
      timestamp:,
      data:,
      metadata: collect_nats_metadata(subject, reply, queue_group),
    )
  finish(config, event, True)
}

/// MQTT Source の受信正規化。JSON payload と `type_from_json` / `type_fixed`
/// から Event を作り、metadata に mqtt.topic / mqtt.qos / mqtt.retain を入れる。
pub fn normalize_mqtt(
  config: Config,
  source_name: String,
  topic: String,
  qos: Int,
  retain: Bool,
  body: String,
  timestamp: String,
  event_id: String,
) -> Result(Accepted, Reject) {
  use source <- result.try(require_mqtt_source(config, source_name))
  use data <- result.try(parse_body(body))
  use event_type <- result.try(extract_adapter_event_type(source, data))
  let event =
    Event(
      id: event_id,
      source: source.name,
      event_type:,
      timestamp:,
      data:,
      metadata: collect_mqtt_metadata(topic, qos, retain),
    )
  finish(config, event, True)
}

fn finish(
  config: Config,
  event: Event,
  reject_empty_routes: Bool,
) -> Result(Accepted, Reject) {
  case route.plan_deliveries(config.routes, event) {
    Ok([]) if reject_empty_routes -> Error(Reject(422, "no matching routes"))
    Ok(deliveries) -> Ok(Accepted(event:, deliveries:))
    Error(plan_error) ->
      Error(Reject(422, route.plan_error_message(plan_error)))
  }
}

pub fn normalize_new(
  config: Config,
  source_name: String,
  content_type: String,
  headers: List(#(String, String)),
  body: String,
  timestamp: String,
) -> Result(Accepted, Reject) {
  normalize(
    config,
    source_name,
    content_type,
    headers,
    body,
    timestamp,
    id.event_id(),
  )
}

fn require_source(config: Config, name: String) -> Result(Source, Reject) {
  config.find_source(config, name)
  |> result.replace_error(Reject(404, "unknown source"))
}

fn require_http_source(config: Config, name: String) -> Result(Source, Reject) {
  use source <- result.try(require_source(config, name))
  case source.adapter {
    HttpSource -> Ok(source)
    NatsSource(..) -> Error(Reject(404, "unknown source"))
    MqttSource(..) -> Error(Reject(404, "unknown source"))
  }
}

fn require_nats_source(config: Config, name: String) -> Result(Source, Reject) {
  use source <- result.try(require_source(config, name))
  case source.adapter {
    NatsSource(..) -> Ok(source)
    HttpSource -> Error(Reject(404, "unknown source"))
    MqttSource(..) -> Error(Reject(404, "unknown source"))
  }
}

fn require_mqtt_source(config: Config, name: String) -> Result(Source, Reject) {
  use source <- result.try(require_source(config, name))
  case source.adapter {
    MqttSource(..) -> Ok(source)
    HttpSource -> Error(Reject(404, "unknown source"))
    NatsSource(..) -> Error(Reject(404, "unknown source"))
  }
}

fn extract_adapter_event_type(
  source: Source,
  data: event.EventValue,
) -> Result(String, Reject) {
  let from_json = case source.type_from_json {
    Some(path) ->
      case event.get_path(data, path) {
        Ok(event.String(value)) -> non_blank(Ok(value))
        _ -> Error(Nil)
      }
    None -> Error(Nil)
  }
  let from_fixed = case source.type_fixed {
    Some(value) -> Ok(value)
    None -> Error(Nil)
  }
  from_json
  |> result.or(from_fixed)
  |> result.replace_error(Reject(400, "missing event type"))
}

fn collect_mqtt_metadata(
  topic: String,
  qos: Int,
  retain: Bool,
) -> dict.Dict(String, String) {
  dict.from_list([
    #("mqtt.topic", topic),
    #("mqtt.qos", int.to_string(qos)),
    #("mqtt.retain", case retain {
      True -> "true"
      False -> "false"
    }),
  ])
}

fn collect_nats_metadata(
  subject: String,
  reply: String,
  queue_group: Option(String),
) -> dict.Dict(String, String) {
  let metadata = dict.from_list([#("nats.subject", subject)])
  let metadata = case reply {
    "" -> metadata
    _ -> dict.insert(metadata, "nats.reply", reply)
  }
  case queue_group {
    Some(group) if group != "" ->
      dict.insert(metadata, "nats.queue_group", group)
    _ -> metadata
  }
}

fn require_json_content_type(content_type: String) -> Result(Nil, Reject) {
  // `;` 以降のパラメータを除いた media type で完全一致させる。
  // `text/plain; x=application/json` のようなすり抜けを防ぐ。
  // `+json` サフィックスは v0.1 では受け付けない。
  let media =
    content_type
    |> string.split(";")
    |> list.first
    |> result.unwrap("")
    |> string.trim
    |> string.lowercase
  case media == "application/json" {
    True -> Ok(Nil)
    False -> Error(Reject(415, "invalid content-type"))
  }
}

fn parse_body(body: String) -> Result(event.EventValue, Reject) {
  event.parse_json(body)
  |> result.replace_error(Reject(400, "invalid json"))
}

fn verify_hmac(
  source: Source,
  headers: List(#(String, String)),
  body: String,
) -> Result(Nil, Reject) {
  case source.hmac_secret {
    None -> Ok(Nil)
    Some(secret) ->
      case header_value(headers, source.hmac_header) {
        Error(_) -> Error(Reject(401, "hmac failure"))
        Ok(provided) ->
          case hmac.verify_string(secret, body, provided) {
            True -> Ok(Nil)
            False -> Error(Reject(401, "hmac failure"))
          }
      }
  }
}

/// Bearer Token 検証。設定されていれば `Authorization: Bearer <token>` を
/// 必須とし、欠落・不一致は 401。token はエラー文言に載せない。
/// HMAC と併設の場合は両方合格が必要 (AND)。
fn verify_bearer(
  source: Source,
  headers: List(#(String, String)),
) -> Result(Nil, Reject) {
  case source.bearer_token {
    None -> Ok(Nil)
    Some(token) ->
      case header_value(headers, "authorization") {
        Error(_) -> Error(Reject(401, "bearer failure"))
        Ok(provided) ->
          case bearer.verify(token, provided) {
            True -> Ok(Nil)
            False -> Error(Reject(401, "bearer failure"))
          }
      }
  }
}

fn extract_event_type(
  source: Source,
  headers: List(#(String, String)),
  data: event.EventValue,
) -> Result(String, Reject) {
  let from_header = case source.type_from_header {
    Some(name) -> non_blank(header_value(headers, name))
    None -> Error(Nil)
  }
  let from_json = case source.type_from_json {
    Some(path) ->
      case event.get_path(data, path) {
        Ok(event.String(value)) -> non_blank(Ok(value))
        _ -> Error(Nil)
      }
    None -> Error(Nil)
  }
  let from_fixed = case source.type_fixed {
    Some(value) -> Ok(value)
    None -> Error(Nil)
  }
  from_header
  |> result.or(from_json)
  |> result.or(from_fixed)
  |> result.replace_error(Reject(400, "missing event type"))
}

/// 空・空白のみの値は欠損扱いにし、fallback 鎖を短絡させない。
fn non_blank(value: Result(String, Nil)) -> Result(String, Nil) {
  case value {
    Ok(text) ->
      case string.trim(text) {
        "" -> Error(Nil)
        _ -> Ok(text)
      }
    Error(_) -> Error(Nil)
  }
}

fn collect_metadata(
  headers: List(#(String, String)),
  hmac_header: String,
) -> dict.Dict(String, String) {
  let skip = [
    "authorization",
    "cookie",
    string.lowercase(hmac_header),
  ]
  headers
  |> list.filter(fn(pair) { !list.contains(skip, string.lowercase(pair.0)) })
  |> list.map(fn(pair) { #(string.lowercase(pair.0), pair.1) })
  |> dict.from_list
}

pub fn header_value(
  headers: List(#(String, String)),
  name: String,
) -> Result(String, Nil) {
  let wanted = string.lowercase(name)
  headers
  |> list.find(fn(pair) { string.lowercase(pair.0) == wanted })
  |> result.map(fn(pair) { pair.1 })
}
