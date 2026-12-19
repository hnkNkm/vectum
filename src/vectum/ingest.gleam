//// Transport-neutral な受理・永続化。HTTP Ingress と NATS Source Adapter が
//// 同じ `accept.Accepted` を同じ storage transaction・metrics・ログで扱う。

import gleam/int
import gleam/list
import gleam/option.{type Option, None, Some}
import gleam/string
import sqlight
import vectum/accept
import vectum/clock
import vectum/event
import vectum/id
import vectum/log
import vectum/metrics.{type Metrics}
import vectum/storage.{type Store}

pub type Rejection {
  Rejection(status: Int, reason: String)
}

pub type Outcome {
  Outcome(event_id: String, deliveries: Int)
}

/// 受理前の拒否を共通処理する。`events_rejected_total` を加算し、
/// `event_rejected` を構造化ログへ出す。
pub fn reject(
  metrics: Metrics,
  source: String,
  status: Int,
  reason: String,
) -> Rejection {
  reject_optional(Some(metrics), source, status, reason)
}

/// Metrics が不在でも拒否ログは必ず出し、計測だけ省略する。
pub fn reject_optional(
  metrics: Option(Metrics),
  source: String,
  status: Int,
  reason: String,
) -> Rejection {
  case metrics {
    Some(metrics) -> metrics.record_rejected(metrics)
    None -> Nil
  }
  log.error([
    #("msg", "event_rejected"),
    #("source", source),
    #("reason", reason),
    #("status", int.to_string(status)),
  ])
  Rejection(status, reason)
}

/// 正規化済み Event と planned deliveries を 1 トランザクションで永続化する。
pub fn persist(
  store: Store,
  metrics: Metrics,
  accepted: accept.Accepted,
) -> Result(Outcome, Rejection) {
  let accept.Accepted(event:, deliveries:) = accepted
  let destinations = list.map(deliveries, fn(planned) { planned.destination })
  let payloads = list.map(deliveries, fn(planned) { planned.payload })
  let ids = list.map(destinations, fn(_) { id.delivery_id() })
  case
    storage.call_accept_with_payloads(
      store,
      event,
      destinations,
      payloads,
      clock.now_ms(),
      ids,
    )
  {
    Error(error) -> persist_failed(Some(metrics), event, error)
    Ok(persisted) -> {
      metrics.record_received(metrics)
      log.info([
        #("msg", "event_accepted"),
        #("event_id", event.id),
        #("source", event.source),
        #("event_type", event.event_type),
        #("deliveries", int.to_string(list.length(persisted))),
      ])
      Ok(Outcome(event_id: event.id, deliveries: list.length(persisted)))
    }
  }
}

/// 正規化済み Event 群を storage の 1 回の accept_many で永続化する。
/// 結果は accepted と同じ長さ・位置対応で、ログと metrics は `persist` と同一。
/// 1 件の制約違反は storage 側で隔離され、他の正常項目は commit される。
pub fn persist_many(
  store: Store,
  metrics: Metrics,
  accepted: List(accept.Accepted),
) -> List(Result(Outcome, Rejection)) {
  persist_many_optional(store, Some(metrics), accepted)
}

/// Metrics が不在でも永続化は行い、受理/拒否の計測だけ省略する。
pub fn persist_many_optional(
  store: Store,
  metrics: Option(Metrics),
  accepted: List(accept.Accepted),
) -> List(Result(Outcome, Rejection)) {
  case accepted {
    [] -> []
    _ -> {
      let now_ms = clock.now_ms()
      let items =
        list.map(accepted, fn(item) {
          let accept.Accepted(event:, deliveries:) = item
          let destinations =
            list.map(deliveries, fn(planned) { planned.destination })
          let payloads = list.map(deliveries, fn(planned) { planned.payload })
          let ids = list.map(destinations, fn(_) { id.delivery_id() })
          storage.AcceptItem(
            event:,
            destinations:,
            payloads:,
            now_ms:,
            delivery_ids: ids,
          )
        })
      case storage.call_accept_many(store, items) {
        Ok(results) -> persist_many_results(metrics, accepted, results)
        Error(error) ->
          list.map(accepted, fn(item) {
            let accept.Accepted(event:, ..) = item
            persist_failed(metrics, event, error)
          })
      }
    }
  }
}

fn persist_many_results(
  metrics: Option(Metrics),
  accepted: List(accept.Accepted),
  results: List(Result(List(storage.Delivery), sqlight.Error)),
) -> List(Result(Outcome, Rejection)) {
  case accepted {
    [] -> []
    [accept.Accepted(event:, ..), ..rest_accepted] ->
      case results {
        [] -> []
        [result, ..rest_results] -> {
          let outcome = case result {
            Ok(persisted) -> {
              case metrics {
                Some(metrics) -> metrics.record_received(metrics)
                None -> Nil
              }
              log.info([
                #("msg", "event_accepted"),
                #("event_id", event.id),
                #("source", event.source),
                #("event_type", event.event_type),
                #("deliveries", int.to_string(list.length(persisted))),
              ])
              Ok(Outcome(event_id: event.id, deliveries: list.length(persisted)))
            }
            Error(error) -> persist_failed(metrics, event, error)
          }
          [
            outcome,
            ..persist_many_results(metrics, rest_accepted, rest_results)
          ]
        }
      }
  }
}

fn persist_failed(
  metrics: Option(Metrics),
  event: event.Event,
  error: sqlight.Error,
) -> Result(Outcome, Rejection) {
  case metrics {
    Some(metrics) -> metrics.record_rejected(metrics)
    None -> Nil
  }
  log.error([
    #("msg", "persist_failed"),
    #("source", event.source),
    #("error", string.inspect(error)),
  ])
  Error(Rejection(500, "persist failed"))
}
