import gleam/dict
import gleam/list
import gleam/option.{type Option, None, Some}
import gleam/string
import vectum/event
import vectum/filter.{Filter}
import vectum/route.{Route}
import vectum/transform

fn ev(source: String, typ: String, name: String) -> event.Event {
  event.Event(
    id: "e1",
    source:,
    event_type: typ,
    timestamp: "t",
    data: event.Object(
      dict.from_list([
        #(
          "repository",
          event.Object(dict.from_list([#("name", event.String(name))])),
        ),
      ]),
    ),
    metadata: dict.new(),
  )
}

pub fn fan_out_and_dedup_test() {
  let routes = [
    Route(
      name: "a",
      source: "github",
      event: "push",
      destinations: ["ci", "audit"],
      filters: [],
      condition: None,
      transform: None,
    ),
    Route(
      name: "b",
      source: "github",
      event: "push",
      destinations: ["audit", "notify"],
      filters: [],
      condition: None,
      transform: None,
    ),
    Route(
      name: "c",
      source: "stripe",
      event: "push",
      destinations: ["fraud"],
      filters: [],
      condition: None,
      transform: None,
    ),
  ]
  let dests = route.select_destinations(routes, ev("github", "push", "any"))
  assert dests == ["ci", "audit", "notify"]
}

pub fn wildcard_event_and_filter_test() {
  let routes = [
    Route(
      name: "backend-pr",
      source: "github",
      event: "pull_request",
      destinations: ["audit"],
      filters: [
        Filter(
          path: "repository.name",
          op: filter.Eq,
          value: event.String("backend"),
        ),
      ],
      condition: None,
      transform: None,
    ),
    Route(
      name: "all-internal",
      source: "internal",
      event: "*",
      destinations: ["audit"],
      filters: [],
      condition: None,
      transform: None,
    ),
  ]
  assert route.select_destinations(
      routes,
      ev("github", "pull_request", "backend"),
    )
    == ["audit"]
  assert route.select_destinations(routes, ev("github", "pull_request", "docs"))
    == []
  assert route.select_destinations(routes, ev("internal", "anything", "x"))
    == ["audit"]
}

// ---- Metadata フィルタ ----

fn meta_ev(metadata: List(#(String, String))) -> event.Event {
  event.Event(
    id: "m1",
    source: "github",
    event_type: "push",
    timestamp: "t",
    data: event.Object(dict.from_list([#("n", event.Int(1))])),
    metadata: dict.from_list(metadata),
  )
}

fn meta_route(op: filter.Op, value: event.EventValue) -> route.Route {
  Route(
    name: "m",
    source: "github",
    event: "*",
    destinations: ["out"],
    filters: [Filter(path: "metadata.x-github-event", op:, value:)],
    condition: None,
    transform: None,
  )
}

pub fn metadata_filter_eq_matches_header_test() {
  let e = meta_ev([#("x-github-event", "push"), #("authorization", "secret")])
  assert route.matches_route(meta_route(filter.Eq, event.String("push")), e)
  assert !route.matches_route(
    meta_route(filter.Eq, event.String("pull_request")),
    e,
  )
}

pub fn metadata_filter_exists_and_neq_test() {
  let with_header = meta_ev([#("x-github-event", "push")])
  let without = meta_ev([])

  // exists / not_exists
  assert route.matches_route(meta_route(filter.Exists, event.Null), with_header)
  assert !route.matches_route(meta_route(filter.Exists, event.Null), without)

  // 欠損パスへの neq は偽。存在しない field は NotExists で表現する。
  assert !route.matches_route(
    meta_route(filter.Neq, event.String("push")),
    without,
  )
  assert route.matches_route(
    meta_route(filter.Neq, event.String("pull_request")),
    with_header,
  )
}

pub fn metadata_numeric_eq_matches_test() {
  let e = meta_ev([#("x-retry", "3")])
  let r =
    Route(
      name: "m",
      source: "github",
      event: "*",
      destinations: ["out"],
      filters: [
        Filter(path: "metadata.x-retry", op: filter.Eq, value: event.Int(3)),
      ],
      condition: None,
      transform: None,
    )
  assert route.matches_route(r, e)
}

pub fn metadata_numeric_range_coercion_test() {
  let metadata_route = fn(op: filter.Op, value: event.EventValue) {
    Route(
      name: "m",
      source: "github",
      event: "*",
      destinations: ["out"],
      filters: [Filter(path: "metadata.x-retry", op:, value:)],
      condition: None,
      transform: None,
    )
  }

  // 数値フィルタ値なら metadata の文字列を数値へ解決し直して range 比較する。
  let e = meta_ev([#("x-retry", "5")])
  assert route.matches_route(metadata_route(filter.Gte, event.Int(5)), e)
  assert route.matches_route(metadata_route(filter.Gt, event.Int(4)), e)
  assert route.matches_route(metadata_route(filter.Lt, event.Int(6)), e)
  assert route.matches_route(metadata_route(filter.Lte, event.Int(5)), e)

  // filter 値が文字列なら metadata も文字列のまま扱い、数値 range にしない。
  assert !route.matches_route(metadata_route(filter.Lt, event.String("6")), e)
  assert !route.matches_route(metadata_route(filter.Gt, event.String("4")), e)

  // 小数 metadata は Float に解決される。
  let decimal = meta_ev([#("x-retry", "5.5")])
  assert route.matches_route(
    metadata_route(filter.Gt, event.Float(5.0)),
    decimal,
  )
  assert route.matches_route(
    metadata_route(filter.Eq, event.Float(5.5)),
    decimal,
  )

  // 数値でない metadata は string として eq のみ。
  let text = meta_ev([#("x-retry", "abc")])
  assert !route.matches_route(metadata_route(filter.Gt, event.Int(0)), text)
  assert route.matches_route(
    metadata_route(filter.Eq, event.String("abc")),
    text,
  )
}

pub fn metadata_filter_does_not_leak_into_data_test() {
  // Data 側に同名キーがあっても、metadata. プレフィックスは Metadata を見る
  let e =
    event.Event(
      id: "d1",
      source: "github",
      event_type: "push",
      timestamp: "t",
      data: event.Object(
        dict.from_list([
          #("x-github-event", event.String("decoy")),
        ]),
      ),
      metadata: dict.from_list([#("x-github-event", "push")]),
    )
  assert route.matches_route(meta_route(filter.Eq, event.String("push")), e)
}

pub fn metadata_filter_key_is_case_insensitive_test() {
  let e = meta_ev([#("x-github-event", "push")])

  // ヘッダ名慣習の大小文字でも同じキーにマッチする(#27)
  let upper =
    Route(
      name: "u",
      source: "github",
      event: "*",
      destinations: ["out"],
      filters: [
        Filter(
          path: "metadata.X-GitHub-Event",
          op: filter.Eq,
          value: event.String("push"),
        ),
      ],
      condition: None,
      transform: None,
    )
  assert route.matches_route(upper, e)
  assert route.matches_route(meta_route(filter.Eq, event.String("push")), e)
}

// ---- Grouped condition(#36) ----

fn cond_ev(
  name: String,
  n: Int,
  metadata: List(#(String, String)),
) -> event.Event {
  event.Event(
    id: "c1",
    source: "github",
    event_type: "push",
    timestamp: "t",
    data: event.Object(
      dict.from_list([
        #("n", event.Int(n)),
        #(
          "repository",
          event.Object(dict.from_list([#("name", event.String(name))])),
        ),
      ]),
    ),
    metadata: dict.from_list(metadata),
  )
}

fn cond_route(condition: filter.Condition) -> route.Route {
  Route(
    name: "c",
    source: "github",
    event: "*",
    destinations: ["out"],
    filters: [],
    condition: Some(condition),
    transform: None,
  )
}

/// `A OR B`: どちらかの leaf がマッチすれば route にマッチする。
pub fn condition_any_matches_either_leaf_test() {
  let condition =
    filter.Condition(op: filter.Any, children: [
      filter.Leaf(filter.Filter(path: "n", op: filter.Gte, value: event.Int(5))),
      filter.Leaf(filter.Filter(
        path: "metadata.x-github-event",
        op: filter.Eq,
        value: event.String("alert"),
      )),
    ])
  let r = cond_route(condition)
  // A だけマッチ
  assert route.matches_route(r, cond_ev("docs", 10, []))
  // B だけマッチ(metadata leaf)
  assert route.matches_route(
    r,
    cond_ev("docs", 1, [#("x-github-event", "alert")]),
  )
  // どちらもマッチしない
  assert !route.matches_route(r, cond_ev("docs", 1, []))
}

/// `(A AND B) OR C`: dotted path と metadata. を nested group に含めて評価する。
pub fn condition_all_inside_any_test() {
  let condition =
    filter.Condition(op: filter.Any, children: [
      filter.Group(
        filter.Condition(op: filter.All, children: [
          filter.Leaf(filter.Filter(
            path: "repository.name",
            op: filter.Eq,
            value: event.String("backend"),
          )),
          filter.Leaf(filter.Filter(
            path: "metadata.x-github-event",
            op: filter.Eq,
            value: event.String("push"),
          )),
        ]),
      ),
      filter.Leaf(filter.Filter(
        path: "n",
        op: filter.Gte,
        value: event.Int(100),
      )),
    ])
  let r = cond_route(condition)
  // (A AND B): dotted + metadata が両方マッチ
  assert route.matches_route(
    r,
    cond_ev("backend", 1, [#("x-github-event", "push")]),
  )
  // C だけマッチ(group は偽)
  assert route.matches_route(r, cond_ev("docs", 200, []))
  // どれもマッチしない
  assert !route.matches_route(
    r,
    cond_ev("docs", 1, [#("x-github-event", "push")]),
  )
  // A AND B の片方だけではマッチしない
  assert !route.matches_route(r, cond_ev("backend", 1, []))
}

/// exists / not_exists を group の中で使える(Data と Metadata 両方)。
pub fn condition_exists_inside_group_test() {
  let condition =
    filter.Condition(op: filter.All, children: [
      filter.Leaf(filter.Filter(
        path: "repository.name",
        op: filter.Exists,
        value: event.Null,
      )),
      filter.Leaf(filter.Filter(
        path: "metadata.x-github-event",
        op: filter.Exists,
        value: event.Null,
      )),
      filter.Leaf(filter.Filter(
        path: "metadata.x-nope",
        op: filter.NotExists,
        value: event.Null,
      )),
    ])
  let r = cond_route(condition)
  assert route.matches_route(
    r,
    cond_ev("backend", 1, [#("x-github-event", "push")]),
  )
  // metadata leaf が偽
  assert !route.matches_route(r, cond_ev("backend", 1, []))
  // metadata の not_exists leaf が偽
  assert !route.matches_route(
    r,
    cond_ev("backend", 1, [#("x-github-event", "push"), #("x-nope", "x")]),
  )
}

// ---- #35: Event Transformation の route planning ----

fn shop_event(data: event.EventValue) -> event.Event {
  event.Event(
    id: "evt-plan",
    source: "shop",
    event_type: "order.created",
    timestamp: "2026-01-01T00:00:00.000Z",
    data:,
    metadata: dict.from_list([#("x-keep", "yes")]),
  )
}

fn shop_data() -> event.EventValue {
  event.Object(
    dict.from_list([
      #("orderNo", event.String("A-1")),
      #(
        "customer",
        event.Object(dict.from_list([#("name", event.String("Ada"))])),
      ),
    ]),
  )
}

fn transform_route(
  name: String,
  destinations: List(String),
  rule: Option(transform.Transform),
) -> route.Route {
  Route(
    name:,
    source: "shop",
    event: "order.created",
    destinations:,
    filters: [],
    condition: None,
    transform: rule,
  )
}

pub fn plan_deliveries_applies_per_route_transforms_test() {
  let renamed =
    transform.Transform(
      ..transform.empty(),
      rename: [#("orderNo", "order_id")],
      event_type: Some("order.synced"),
    )
  let routes = [
    transform_route("to-erp", ["erp"], Some(renamed)),
    transform_route("to-audit", ["audit"], None),
  ]
  let original = shop_event(shop_data())
  let assert Ok(plans) = route.plan_deliveries(routes, original)
  assert list.map(plans, fn(plan) { plan.destination }) == ["erp", "audit"]
  let assert [erp, audit] = plans
  let assert Some(erp_body) = erp.payload
  assert audit.payload == None

  let assert Ok(parsed) = event.parse_json(erp_body)
  assert event.get_path(parsed, "type") == Ok(event.String("order.synced"))
  assert event.get_path(parsed, "data.order_id") == Ok(event.String("A-1"))
  assert event.get_path(parsed, "data.orderNo") == Error(Nil)
  assert event.get_path(parsed, "metadata.x-keep") == Ok(event.String("yes"))
  assert event.get_path(parsed, "id") == Ok(event.String("evt-plan"))

  // 元 Event は変換されない
  assert event.get_path(original.data, "orderNo") == Ok(event.String("A-1"))
  assert event.get_path(original.data, "order_id") == Error(Nil)
  assert original.event_type == "order.created"
}

pub fn plan_deliveries_dedups_same_output_and_rejects_conflict_test() {
  let rule_a =
    transform.Transform(..transform.empty(), rename: [#("orderNo", "order_id")])
  let same = [
    transform_route("r1", ["shared"], Some(rule_a)),
    transform_route("r2", ["shared"], Some(rule_a)),
  ]
  let assert Ok(plans) = route.plan_deliveries(same, shop_event(shop_data()))
  assert list.length(plans) == 1
  let assert [plan] = plans
  assert plan.destination == "shared"
  let assert Some(_) = plan.payload

  let rule_b =
    transform.Transform(..transform.empty(), rename: [
      #("orderNo", "order_id_2"),
    ])
  let conflict = [
    transform_route("r1", ["shared"], Some(rule_a)),
    transform_route("r2", ["shared"], Some(rule_b)),
  ]
  let assert Error(route.TransformConflict("shared")) =
    route.plan_deliveries(conflict, shop_event(shop_data()))
  assert string.contains(
    route.plan_error_message(route.TransformConflict("shared")),
    "conflicting transforms for destination shared",
  )

  // 変換結果が元 Envelope と同一(欠損 path の map)なら transform なしと統合できる
  let noop =
    transform.Transform(..transform.empty(), map: [#("missing", "target")])
  let equivalent = [
    transform_route("r1", ["shared"], Some(noop)),
    transform_route("r2", ["shared"], None),
  ]
  let assert Ok([merged]) =
    route.plan_deliveries(equivalent, shop_event(shop_data()))
  assert merged.payload == None
}

pub fn plan_deliveries_transform_failure_is_error_test() {
  let rule = transform.Transform(..transform.empty(), drop: ["x"])
  let routes = [
    transform_route("broken", ["erp"], Some(rule)),
    transform_route("ok", ["audit"], None),
  ]
  let array_event = shop_event(event.Array([]))
  let assert Error(route.TransformFailed("broken", transform.DataNotObject)) =
    route.plan_deliveries(routes, array_event)
  assert string.contains(
    route.plan_error_message(route.TransformFailed(
      "broken",
      transform.DataNotObject,
    )),
    "route broken transform failed: transform requires event data to be a JSON object",
  )
}

pub fn plan_deliveries_no_match_returns_empty_test() {
  let routes = [transform_route("to-erp", ["erp"], None)]
  let event =
    event.Event(
      id: "e2",
      source: "other",
      event_type: "order.created",
      timestamp: "t",
      data: event.Object(dict.new()),
      metadata: dict.new(),
    )
  assert route.plan_deliveries(routes, event) == Ok([])
}
