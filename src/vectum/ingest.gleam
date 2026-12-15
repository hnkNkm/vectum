//// Transport-neutral な受理・永続化。HTTP Ingress と NATS Source Adapter が
//// 同じ `accept.Accepted` を同じ storage transaction・metrics・ログで扱う。

import gleam/int
import gleam/list
import gleam/string
import vectum/accept
import vectum/clock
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
  metrics.record_rejected(metrics)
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
    Error(error) -> {
      metrics.record_rejected(metrics)
      log.error([
        #("msg", "persist_failed"),
        #("source", event.source),
        #("error", string.inspect(error)),
      ])
      Error(Rejection(500, "persist failed"))
    }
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
