import gleam/dict
import gleam/list
import gleam/option.{None, Some}
import gleam/string
import vectum/accept
import vectum/config
import vectum/event
import vectum/hmac
import vectum/ingress
import vectum/metrics
import vectum/storage

@external(erlang, "log_capture_ffi", "capture")
fn capture_output(body: fn() -> Nil) -> String

const toml = "
[[sources]]
name = \"github\"
type_from_header = \"X-GitHub-Event\"
hmac_secret = \"s3cret\"

[[sources]]
name = \"internal\"
type_from_json = \"type\"

[[destinations]]
name = \"audit\"
url = \"http://127.0.0.1:9/events\"

[[routes]]
name = \"push\"
source = \"github\"
event = \"push\"
destinations = [\"audit\"]
"

fn cfg() -> config.Config {
  let assert Ok(parsed) = config.parse_with(toml, fn(_) { Error(Nil) })
  parsed
}

pub fn unknown_source_is_404_test() {
  let assert Error(accept.Reject(404, "unknown source")) =
    accept.normalize(cfg(), "nope", "application/json", [], "{}", "t", "id")
}

pub fn invalid_content_type_is_415_test() {
  let assert Error(accept.Reject(415, "invalid content-type")) =
    accept.normalize(cfg(), "internal", "text/plain", [], "{}", "t", "id")
}

pub fn invalid_json_is_400_test() {
  let assert Error(accept.Reject(400, "invalid json")) =
    accept.normalize(
      cfg(),
      "internal",
      "application/json; charset=utf-8",
      [],
      "{",
      "t",
      "id",
    )
}

pub fn missing_event_type_is_400_test() {
  let body = "{}"
  let assert Error(accept.Reject(400, "missing event type")) =
    accept.normalize(
      cfg(),
      "github",
      "application/json",
      [#("x-hub-signature-256", hmac.sign_string("s3cret", body))],
      body,
      "t",
      "id",
    )
}

pub fn hmac_failure_is_401_test() {
  let assert Error(accept.Reject(401, "hmac failure")) =
    accept.normalize(
      cfg(),
      "github",
      "application/json",
      [
        #("x-github-event", "push"),
        #("x-hub-signature-256", "sha256=deadbeef"),
      ],
      "{}",
      "t",
      "id",
    )
}

pub fn github_push_is_accepted_and_routed_test() {
  let body = "{\"ok\":true}"
  let assert Ok(accept.Accepted(event:, deliveries:)) =
    accept.normalize(
      cfg(),
      "github",
      "application/json",
      [
        #("X-GitHub-Event", "push"),
        #("X-Hub-Signature-256", hmac.sign_string("s3cret", body)),
        #("X-GitHub-Delivery", "abc"),
      ],
      body,
      "t",
      "id-1",
    )
  assert event.id == "id-1"
  assert event.event_type == "push"
  assert list.map(deliveries, fn(item) { item.destination }) == ["audit"]
  assert list.map(deliveries, fn(item) { item.payload }) == [None]
  assert dict.get(event.metadata, "x-github-delivery") == Ok("abc")
  assert dict.get(event.metadata, "x-hub-signature-256") == Error(Nil)
}

pub fn tricky_content_type_is_415_test() {
  let assert Error(accept.Reject(415, "invalid content-type")) =
    accept.normalize(
      cfg(),
      "internal",
      "text/plain; x=application/json",
      [],
      "{}",
      "t",
      "id",
    )
}

pub fn empty_header_event_type_is_missing_test() {
  // 空文字の type header は欠損扱いで fallback せず、空 type で永続化しない。
  // github source には header 以外の type 解決手段がないため 400 になる。
  let body = "{}"
  let assert Error(accept.Reject(400, "missing event type")) =
    accept.normalize(
      cfg(),
      "github",
      "application/json",
      [
        #("x-github-event", ""),
        #("x-hub-signature-256", hmac.sign_string("s3cret", body)),
      ],
      body,
      "t",
      "id",
    )
}

const adapter_sources_toml = "
[[sources]]
name = \"http\"
type_fixed = \"ping\"

[[sources]]
name = \"bus\"
type = \"nats\"
broker = \"nats://127.0.0.1:4222\"
subject = \"events\"
type_fixed = \"ping\"

[[sources]]
name = \"sensors\"
type = \"mqtt\"
broker = \"mqtt://127.0.0.1:1883\"
topic = \"sensors/#\"
type_fixed = \"ping\"

[[destinations]]
name = \"audit\"
url = \"http://127.0.0.1:9/events\"

[[routes]]
name = \"r-http\"
source = \"http\"
event = \"*\"
destinations = [\"audit\"]

[[routes]]
name = \"r-nats\"
source = \"bus\"
event = \"*\"
destinations = [\"audit\"]

[[routes]]
name = \"r-mqtt\"
source = \"sensors\"
event = \"*\"
destinations = [\"audit\"]
"

pub fn blank_fixed_type_in_hand_built_config_is_missing_event_type_test() {
  let assert Ok(base) =
    config.parse_with(adapter_sources_toml, fn(_) { Error(Nil) })
  let assert Ok(http_source) = config.find_source(base, "http")
  let assert Ok(nats_source) = config.find_source(base, "bus")
  let assert Ok(mqtt_source) = config.find_source(base, "sensors")
  let parsed =
    config.Config(..base, sources: [
      config.Source(
        ..http_source,
        type_from_header: None,
        type_from_json: None,
        type_fixed: Some("   "),
      ),
      config.Source(..nats_source, type_from_json: None, type_fixed: Some("")),
      config.Source(..mqtt_source, type_from_json: None, type_fixed: Some("  ")),
    ])

  let assert Error(accept.Reject(400, "missing event type")) =
    accept.normalize(parsed, "http", "application/json", [], "{}", "t", "id")
  let assert Error(accept.Reject(400, "missing event type")) =
    accept.normalize_nats(parsed, "bus", "events", "", None, "{}", "t", "id")
  let assert Error(accept.Reject(400, "missing event type")) =
    accept.normalize_mqtt(
      parsed,
      "sensors",
      "sensors/x",
      0,
      False,
      "{}",
      "t",
      "id",
    )
}

// ---- Bearer Token 認証 (#38) ----

const bearer_token = "tok-secret"

const bearer_toml = "
[[sources]]
name = \"tok\"
type_fixed = \"ping\"
auth_bearer = \"tok-secret\"

[[sources]]
name = \"both\"
type_fixed = \"ping\"
hmac_secret = \"hmac-secret\"
auth_bearer = \"tok-secret\"

[[destinations]]
name = \"audit\"
url = \"http://127.0.0.1:9/events\"

[[routes]]
name = \"tok-ping\"
source = \"tok\"
event = \"ping\"
destinations = [\"audit\"]

[[routes]]
name = \"both-ping\"
source = \"both\"
event = \"ping\"
destinations = [\"audit\"]
"

fn bearer_cfg() -> config.Config {
  let assert Ok(parsed) = config.parse_with(bearer_toml, fn(_) { Error(Nil) })
  parsed
}

pub fn bearer_valid_token_is_accepted_test() {
  let assert Ok(accept.Accepted(event:, deliveries:)) =
    accept.normalize(
      bearer_cfg(),
      "tok",
      "application/json",
      [#("authorization", "Bearer " <> bearer_token)],
      "{}",
      "t",
      "id",
    )
  assert event.event_type == "ping"
  assert list.map(deliveries, fn(item) { item.destination }) == ["audit"]
  // Authorization は設定の有無にかかわらず Metadata に載らない。
  assert dict.get(event.metadata, "authorization") == Error(Nil)
  assert dict.get(event.metadata, "Authorization") == Error(Nil)
  // token が Metadata のどの値にも漏れないこと。
  assert list.all(dict.values(event.metadata), fn(value) {
    !string.contains(value, bearer_token)
  })
}

pub fn bearer_scheme_is_case_insensitive_test() {
  // RFC 7235: scheme 名は大小文字非依存。
  let assert Ok(accept.Accepted(..)) =
    accept.normalize(
      bearer_cfg(),
      "tok",
      "application/json",
      [#("authorization", "bearer " <> bearer_token)],
      "{}",
      "t",
      "id",
    )
}

/// #79: RFC 7235 の credentials は `1*SP` を許容するため、scheme と token
/// の間の複数スペースを受理する (タブは同 RFC の SP ではないので拒否)。
pub fn bearer_multiple_spaces_after_scheme_is_accepted_test() {
  let assert Ok(accept.Accepted(..)) =
    accept.normalize(
      bearer_cfg(),
      "tok",
      "application/json",
      [#("authorization", "Bearer   " <> bearer_token)],
      "{}",
      "t",
      "id",
    )
}

pub fn bearer_missing_token_is_401_test() {
  let assert Error(accept.Reject(401, "bearer failure")) =
    accept.normalize(
      bearer_cfg(),
      "tok",
      "application/json",
      [],
      "{}",
      "t",
      "id",
    )
}

pub fn bearer_wrong_or_malformed_token_is_401_test() {
  // 誤 token・別 scheme・形式不正はいずれも 401。reason に token は出ない。
  let bad = [
    "Bearer not-the-token",
    "Basic dXNlcjpwYXNz",
    "bearer",
    "Bearer a b",
    "Bearer\t" <> bearer_token,
    "Bearer " <> bearer_token <> " extra",
    "",
  ]
  assert list.all(bad, fn(value) {
    case
      accept.normalize(
        bearer_cfg(),
        "tok",
        "application/json",
        [#("authorization", value)],
        "{}",
        "t",
        "id",
      )
    {
      Error(accept.Reject(status, reason)) ->
        status == 401
        && !string.contains(reason, bearer_token)
        && !string.contains(reason, "not-the-token")
      _ -> False
    }
  })
}

/// #38: HMAC と Bearer を両方設定した Source は両方合格しないと受理しない (AND)。
pub fn bearer_and_hmac_must_both_pass_test() {
  let body = "{}"
  let signed = [#("x-hub-signature-256", hmac.sign_string("hmac-secret", body))]

  // 両方正しい → 受理
  let assert Ok(accept.Accepted(..)) =
    accept.normalize(
      bearer_cfg(),
      "both",
      "application/json",
      [#("authorization", "Bearer " <> bearer_token), ..signed],
      body,
      "t",
      "id",
    )
  // HMAC 不一致は Bearer が正しくても拒否
  let assert Error(accept.Reject(401, "hmac failure")) =
    accept.normalize(
      bearer_cfg(),
      "both",
      "application/json",
      [
        #("authorization", "Bearer " <> bearer_token),
        #("x-hub-signature-256", "sha256=deadbeef"),
      ],
      body,
      "t",
      "id",
    )
  // Bearer 不一致は HMAC が正しくても拒否
  let assert Error(accept.Reject(401, "bearer failure")) =
    accept.normalize(
      bearer_cfg(),
      "both",
      "application/json",
      [#("authorization", "Bearer nope"), ..signed],
      body,
      "t",
      "id",
    )
  // Authorization 自体が無い場合も拒否
  let assert Error(accept.Reject(401, "bearer failure")) =
    accept.normalize(
      bearer_cfg(),
      "both",
      "application/json",
      signed,
      body,
      "t",
      "id",
    )
}

pub fn bearer_not_configured_source_still_passes_without_auth_test() {
  // Bearer 未設定の Source は Authorization 無しでも従来どおり通る。
  // internal source は type_from_json で event type を解決する。
  let assert Ok(accept.Accepted(..)) =
    accept.normalize(
      cfg(),
      "internal",
      "application/json",
      [],
      "{\"type\":\"ping\"}",
      "t",
      "id",
    )
}

/// #79: Bearer token が受理/拒否ログ、Event Metadata、Event envelope、
/// エラー文言のいずれにも現れないことを固定する。
pub fn bearer_token_does_not_leak_into_logs_or_event_test() {
  let assert Ok(store) = storage.start(":memory:")
  let assert Ok(m) = metrics.start()

  let accepted_logs =
    capture_output(fn() {
      let _ =
        ingress.persist_admitted(
          bearer_cfg(),
          store,
          m,
          "tok",
          "application/json",
          [#("authorization", "Bearer " <> bearer_token)],
          "{}",
        )
      Nil
    })
  assert string.contains(accepted_logs, "event_accepted")
  assert !string.contains(accepted_logs, bearer_token)

  // 永続化された Event の Metadata / envelope にも token は載らない。
  let assert Ok([persisted]) = storage.call_list_events(store, None, None, 10)
  assert dict.get(persisted.metadata, "authorization") == Error(Nil)
  assert list.all(dict.values(persisted.metadata), fn(value) {
    !string.contains(value, bearer_token)
  })
  assert !string.contains(event.envelope_string(persisted), bearer_token)

  // 拒否ログ・理由にも設定 token も提示 token も載らない。
  let rejected_logs =
    capture_output(fn() {
      let _ =
        ingress.persist_admitted(
          bearer_cfg(),
          store,
          m,
          "tok",
          "application/json",
          [#("authorization", "Bearer wrong-LEAKMARK-token")],
          "{}",
        )
      Nil
    })
  assert string.contains(rejected_logs, "event_rejected")
  assert !string.contains(rejected_logs, bearer_token)
  assert !string.contains(rejected_logs, "wrong-LEAKMARK-token")
}

// ---- #35: Event Transformation ----

const transform_toml = "
[[sources]]
name = \"shop\"
type_from_json = \"type\"

[[destinations]]
name = \"erp\"
url = \"http://127.0.0.1:9/erp\"

[[destinations]]
name = \"audit\"
url = \"http://127.0.0.1:9/audit\"

[[routes]]
name = \"order-erp\"
source = \"shop\"
event = \"order.created\"
destinations = [\"erp\"]

[routes.transform]
rename.\"orderNo\" = \"order_id\"
type = \"order.synced\"

[[routes]]
name = \"order-audit\"
source = \"shop\"
event = \"order.created\"
destinations = [\"audit\"]
"

fn transform_cfg() -> config.Config {
  let assert Ok(parsed) =
    config.parse_with(transform_toml, fn(_) { Error(Nil) })
  parsed
}

pub fn transform_is_applied_per_delivery_and_original_event_is_kept_test() {
  let assert Ok(accept.Accepted(event:, deliveries:)) =
    accept.normalize(
      transform_cfg(),
      "shop",
      "application/json",
      [],
      "{\"type\":\"order.created\",\"orderNo\":\"A-1\"}",
      "t",
      "evt-transform",
    )
  assert list.map(deliveries, fn(item) { item.destination }) == ["erp", "audit"]
  let assert [erp, audit] = deliveries
  assert audit.payload == None
  let assert Some(erp_body) = erp.payload
  let assert Ok(parsed) = event.parse_json(erp_body)
  assert event.get_path(parsed, "type") == Ok(event.String("order.synced"))
  assert event.get_path(parsed, "data.order_id") == Ok(event.String("A-1"))
  assert event.get_path(parsed, "data.orderNo") == Error(Nil)

  // 受理 Event 自体は変換前のまま(元 Event として SQLite に保存される)
  assert event.event_type == "order.created"
  assert event.get_path(event.data, "orderNo") == Ok(event.String("A-1"))
  assert event.get_path(event.data, "order_id") == Error(Nil)
}

pub fn transform_failure_is_rejected_422_and_observed_test() {
  let toml =
    "
[[sources]]
name = \"s\"
type_fixed = \"ping\"

[[destinations]]
name = \"out\"
url = \"http://127.0.0.1:9/events\"

[[routes]]
name = \"r\"
source = \"s\"
event = \"ping\"
destinations = [\"out\"]

[routes.transform]
drop = [\"x\"]
"
  let assert Ok(parsed) = config.parse_with(toml, fn(_) { Error(Nil) })
  let assert Error(accept.Reject(422, reason)) =
    accept.normalize(parsed, "s", "application/json", [], "[1]", "t", "evt-bad")
  assert string.contains(reason, "route r transform failed")

  let assert Ok(store) = storage.start(":memory:")
  let assert Ok(m) = metrics.start()
  let logs =
    capture_output(fn() {
      let response =
        ingress.persist_admitted(
          parsed,
          store,
          m,
          "s",
          "application/json",
          [],
          "[1]",
        )
      assert response.status == 422
      Nil
    })
  assert string.contains(logs, "event_rejected")
  assert string.contains(logs, "422")
  let assert Ok(events) = storage.call_list_events(store, None, None, 10)
  assert events == []
  let assert Ok(snap) = metrics.snapshot(m)
  assert snap.events_rejected == 1
  assert snap.events_received == 0
}

pub fn conflicting_transforms_for_same_destination_are_rejected_test() {
  let toml =
    "
[[sources]]
name = \"s\"
type_from_json = \"type\"

[[destinations]]
name = \"out\"
url = \"http://127.0.0.1:9/events\"

[[routes]]
name = \"r1\"
source = \"s\"
event = \"ping\"
destinations = [\"out\"]

[routes.transform]
rename.\"a\" = \"x\"

[[routes]]
name = \"r2\"
source = \"s\"
event = \"ping\"
destinations = [\"out\"]

[routes.transform]
rename.\"a\" = \"y\"
"
  let assert Ok(parsed) = config.parse_with(toml, fn(_) { Error(Nil) })
  let assert Error(accept.Reject(422, reason)) =
    accept.normalize(
      parsed,
      "s",
      "application/json",
      [],
      "{\"type\":\"ping\",\"a\":\"1\"}",
      "t",
      "evt-conflict",
    )
  assert reason == "conflicting transforms for destination out"
}

pub fn identical_transforms_for_same_destination_are_deduped_test() {
  let toml =
    "
[[sources]]
name = \"s\"
type_from_json = \"type\"

[[destinations]]
name = \"out\"
url = \"http://127.0.0.1:9/events\"

[[routes]]
name = \"r1\"
source = \"s\"
event = \"ping\"
destinations = [\"out\"]

[routes.transform]
rename.\"a\" = \"x\"

[[routes]]
name = \"r2\"
source = \"s\"
event = \"ping\"
destinations = [\"out\"]

[routes.transform]
rename.\"a\" = \"x\"
"
  let assert Ok(parsed) = config.parse_with(toml, fn(_) { Error(Nil) })
  let assert Ok(accept.Accepted(event: _, deliveries:)) =
    accept.normalize(
      parsed,
      "s",
      "application/json",
      [],
      "{\"type\":\"ping\",\"a\":\"1\"}",
      "t",
      "evt-same",
    )
  assert list.length(deliveries) == 1
  let assert [plan] = deliveries
  assert plan.destination == "out"
  let assert Some(body) = plan.payload
  let assert Ok(value) = event.parse_json(body)
  assert event.get_path(value, "data.x") == Ok(event.String("1"))
  assert event.get_path(value, "data.a") == Error(Nil)
}
