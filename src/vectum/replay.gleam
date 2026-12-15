import gleam/dict
import gleam/list
import gleam/result
import gleam/string
import sqlight
import vectum/config.{type ReplayConfig}
import vectum/event.{type Event, Event}
import vectum/id
import vectum/route
import vectum/storage.{type Delivery, type Store}

/// Basic Replay (#32) の失敗理由。CLI は `error_message` を表示して終了コード 1。
pub type ReplayError {
  EventNotFound(id: String)
  CorruptEvent(id: String, detail: String)
  SourceNotConfigured(source: String)
  NoMatchingDestinations(event_id: String)
  TransformFailed(event_id: String, detail: String)
  StorageFailure(detail: String)
}

pub type Replayed {
  Replayed(original_id: String, event: Event, deliveries: List(Delivery))
}

/// 保存済み Event を新しい Event ID / envelope 時刻で clone し、現行の routing
/// rule で destination を再評価する。元 Event と元 Delivery は変更しない。
///
/// - `replayed_from` metadata に元 Event ID を記録する(既存の同名キーは上書き)。
/// - 元 Event の source が現行設定に存在しなければエラー。
/// - 現行ルールで 1 件も destination が一致しなければエラー(何も永続化しない)。
pub fn prepare(
  config: ReplayConfig,
  original: Event,
  new_event_id: String,
  timestamp: String,
) -> Result(#(Event, List(route.PlannedDelivery)), ReplayError) {
  case list.contains(config.sources, original.source) {
    False -> Error(SourceNotConfigured(original.source))
    True -> {
      let metadata =
        dict.insert(original.metadata, "replayed_from", original.id)
      let replay_event =
        Event(
          id: new_event_id,
          source: original.source,
          event_type: original.event_type,
          timestamp:,
          data: original.data,
          metadata:,
        )
      case route.plan_deliveries(config.routes, replay_event) {
        Ok([]) -> Error(NoMatchingDestinations(original.id))
        Ok(deliveries) -> Ok(#(replay_event, deliveries))
        Error(plan_error) ->
          Error(TransformFailed(
            original.id,
            route.plan_error_message(plan_error),
          ))
      }
    }
  }
}

/// 保存済み Event を読み出して clone し、新 Event + pending Delivery を
/// `storage.accept` の 1 トランザクションで永続化する。
/// 読み出し・ルーティング・clone の失敗は書き込み前に返るため部分書き込みはない。
pub fn execute(
  config: ReplayConfig,
  store: Store,
  original_id: String,
  now_ms: Int,
  timestamp: String,
  new_event_id: String,
) -> Result(Replayed, ReplayError) {
  use original <- result.try(load_original(store, original_id))
  use #(replay_event, planned) <- result.try(prepare(
    config,
    original,
    new_event_id,
    timestamp,
  ))
  let destinations = list.map(planned, fn(item) { item.destination })
  let payloads = list.map(planned, fn(item) { item.payload })
  let delivery_ids = list.map(destinations, fn(_) { id.delivery_id() })
  case
    storage.call_accept_with_payloads(
      store,
      replay_event,
      destinations,
      payloads,
      now_ms,
      delivery_ids,
    )
  {
    Ok(deliveries) ->
      Ok(Replayed(original_id: original.id, event: replay_event, deliveries:))
    Error(error) -> Error(StorageFailure(string.inspect(error)))
  }
}

fn load_original(store: Store, id: String) -> Result(Event, ReplayError) {
  case storage.call_get_event(store, id) {
    Ok(event) -> Ok(event)
    Error(sqlight.SqlightError(sqlight.Notfound, _, _)) ->
      Error(EventNotFound(id))
    Error(sqlight.SqlightError(_, detail, _)) ->
      // sqlight の decode 失敗は "Decoder failed, ..." になる。壊れた payload /
      // metadata を Notfound や storage 障害と区別し、内容はエラーに出さない。
      case string.contains(detail, "Decoder failed") {
        True -> Error(CorruptEvent(id, detail))
        False -> Error(StorageFailure(detail))
      }
  }
}

pub fn error_message(error: ReplayError) -> String {
  case error {
    EventNotFound(id) -> "no event with id " <> id
    CorruptEvent(id, _) ->
      "stored event "
      <> id
      <> " cannot be decoded; replay aborted without changes"
    SourceNotConfigured(source) ->
      "source "
      <> source
      <> " is not configured; replay aborted without changes"
    NoMatchingDestinations(event_id) ->
      "no destinations match event "
      <> event_id
      <> " under current routes; replay aborted without changes"
    TransformFailed(event_id, detail) ->
      "cannot transform event "
      <> event_id
      <> " under current routes: "
      <> detail
      <> "; replay aborted without changes"
    StorageFailure(detail) -> "failed to replay: " <> detail
  }
}
