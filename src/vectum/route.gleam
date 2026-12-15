import gleam/dict
import gleam/float
import gleam/int
import gleam/list
import gleam/option.{type Option, None, Some}
import gleam/result
import gleam/set
import gleam/string
import vectum/event.{type Event}
import vectum/filter.{type Condition, type Filter}
import vectum/transform

pub type Route {
  Route(
    name: String,
    source: String,
    event: String,
    destinations: List(String),
    /// legacy: `[[routes.filters]]`。`condition` とは排他(AND のみ)。
    filters: List(Filter),
    /// `[routes.condition]`(#36)。設定時は `filters` の代わりに評価される。
    condition: Option(Condition),
    /// `[routes.transform]`(#35)。未設定なら Event をそのまま配送する。
    transform: Option(transform.Transform),
  )
}

/// `[routes.transform]` を適用した配送内容。
/// `payload` は変換後 Envelope JSON。`None` は「元 Event の Envelope をそのまま使う」
/// の意味(変換なし、または変換結果が元 Envelope と同一)。
pub type PlannedDelivery {
  PlannedDelivery(destination: String, payload: Option(String))
}

pub type PlanError {
  TransformFailed(route: String, error: transform.TransformError)
  TransformConflict(destination: String)
}

pub fn plan_error_message(error: PlanError) -> String {
  case error {
    TransformFailed(route, transform_error) ->
      "route "
      <> route
      <> " transform failed: "
      <> transform.error_message(transform_error)
    TransformConflict(destination) ->
      "conflicting transforms for destination " <> destination
  }
}

/// マッチした route ごとに transform を適用し、destination 単位にまとめる。
/// 同一 destination に複数 route がマッチした場合、変換後の outbound Envelope が
/// 完全一致すれば 1 件に統合し、異なれば衝突として Error を返す。
pub fn plan_deliveries(
  routes: List(Route),
  event: Event,
) -> Result(List(PlannedDelivery), PlanError) {
  let matched = matching_routes(routes, event)
  case matched {
    [] -> Ok([])
    _ ->
      case list.any(matched, has_transform) {
        // transform が無い通常経路では Envelope のシリアライズを増やさない。
        False -> Ok(plan_untransformed(matched, []))
        True -> {
          let original_body = event.envelope_string(event)
          plan_matched_routes(matched, event, original_body, [])
        }
      }
  }
}

fn has_transform(route: Route) -> Bool {
  case route.transform {
    Some(_) -> True
    None -> False
  }
}

fn plan_untransformed(
  routes: List(Route),
  acc: List(PlannedDelivery),
) -> List(PlannedDelivery) {
  case routes {
    [] -> acc
    [route, ..rest] -> {
      let acc =
        list.fold(route.destinations, acc, fn(plans, destination) {
          case list.any(plans, fn(plan) { plan.destination == destination }) {
            True -> plans
            False ->
              list.append(plans, [PlannedDelivery(destination:, payload: None)])
          }
        })
      plan_untransformed(rest, acc)
    }
  }
}

fn plan_matched_routes(
  routes: List(Route),
  event: Event,
  original_body: String,
  acc: List(PlannedDelivery),
) -> Result(List(PlannedDelivery), PlanError) {
  case routes {
    [] -> Ok(acc)
    [route, ..rest] -> {
      use body <- result.try(
        route_body(route, event, original_body)
        |> result.map_error(fn(error) { TransformFailed(route.name, error) }),
      )
      let payload = case body == original_body {
        True -> None
        False -> Some(body)
      }
      use acc <- result.try(add_destinations(acc, route.destinations, payload))
      plan_matched_routes(rest, event, original_body, acc)
    }
  }
}

fn route_body(
  route: Route,
  event: Event,
  original_body: String,
) -> Result(String, transform.TransformError) {
  case route.transform {
    None -> Ok(original_body)
    Some(rule) ->
      transform.apply(rule, event)
      |> result.map(event.envelope_string)
  }
}

fn add_destinations(
  plans: List(PlannedDelivery),
  destinations: List(String),
  payload: Option(String),
) -> Result(List(PlannedDelivery), PlanError) {
  case destinations {
    [] -> Ok(plans)
    [destination, ..rest] ->
      case list.find(plans, fn(plan) { plan.destination == destination }) {
        Ok(existing) ->
          case existing.payload == payload {
            True -> add_destinations(plans, rest, payload)
            False -> Error(TransformConflict(destination))
          }
        Error(_) ->
          add_destinations(
            list.append(plans, [PlannedDelivery(destination:, payload:)]),
            rest,
            payload,
          )
      }
  }
}

/// Collect matching destinations. Same Event × Destination is emitted once.
pub fn select_destinations(routes: List(Route), event: Event) -> List(String) {
  routes
  |> list.filter(fn(route) { matches_route(route, event) })
  |> list.flat_map(fn(route) { route.destinations })
  |> deduplicate
}

pub fn matching_routes(routes: List(Route), event: Event) -> List(Route) {
  list.filter(routes, fn(route) { matches_route(route, event) })
}

pub fn matches_route(route: Route, event: Event) -> Bool {
  route.source == event.source
  && event_type_matches(route.event, event.event_type)
  && case route.condition {
    // legacy: filters はすべて AND。
    None ->
      list.all(route.filters, fn(filter) {
        filter.matches_value(filter, lookup_value(event, filter))
      })
    Some(condition) ->
      filter.matches_condition(condition, fn(filter) {
        lookup_value(event, filter)
      })
  }
}

/// フィルタパスの解決。`metadata.` プレフィックスで Event Metadata を、
/// それ以外は Event Data の dotted path を辿る。
/// Metadata は文字列で保持されるが、filter 値が数値の場合は数値として
/// 解決し直す。Eq と range 系で同一パスの一貫性を保つため。
fn lookup_value(event: Event, filter: Filter) -> Result(event.EventValue, Nil) {
  case string.starts_with(filter.path, "metadata.") {
    True -> {
      // Metadata のキーは受信時に小文字化されるため、照合側でも揃える。
      // ヘッダ名慣習(X-GitHub-Event)どおりに書いても一致する。
      let key =
        filter.path
        |> string.drop_start(string.length("metadata."))
        |> string.lowercase
      case dict.get(event.metadata, key) {
        Error(_) -> Error(Nil)
        Ok(text) -> Ok(coerce_metadata(text, filter.value))
      }
    }
    False -> event.get_path(event.data, filter.path)
  }
}

fn coerce_metadata(
  text: String,
  expected: event.EventValue,
) -> event.EventValue {
  case expected {
    event.Int(_) | event.Float(_) ->
      case int.parse(text) {
        Ok(n) -> event.Int(n)
        Error(_) ->
          case float.parse(text) {
            Ok(f) -> event.Float(f)
            Error(_) -> event.String(text)
          }
      }
    _ -> event.String(text)
  }
}

fn event_type_matches(pattern: String, event_type: String) -> Bool {
  pattern == "*" || pattern == event_type
}

fn deduplicate(names: List(String)) -> List(String) {
  let #(_seen, unique) =
    list.fold(names, #(set.new(), []), fn(acc, name) {
      let #(seen, out) = acc
      case set.contains(seen, name) {
        True -> acc
        False -> #(set.insert(seen, name), list.append(out, [name]))
      }
    })
  unique
}
