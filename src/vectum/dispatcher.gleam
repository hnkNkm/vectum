import gleam/crypto
import gleam/erlang/process.{type Subject}
import gleam/int
import gleam/list
import gleam/option.{None, Some}
import gleam/otp/actor
import gleam/result
import gleam/string
import sqlight
import vectum/clock
import vectum/config.{type Config}
import vectum/config_store
import vectum/delivery.{type Outgoing, type SendResult}
import vectum/log
import vectum/metrics.{type Metrics}
import vectum/registry
import vectum/shutdown
import vectum/storage.{
  type Delivery, type PruneCounts, type Retention, type Store,
}

/// body を実行し、例外(panic)があっても必ず after を呼んでから返す。
/// ワーカー枠の解放を panic でも保証するためのガード。
/// 戻り値は body が完走したかどうか。panic 時は False。
@external(erlang, "vectum_ffi", "run_guarded")
fn run_guarded(body: fn() -> a, after: fn() -> Nil) -> Bool

@external(erlang, "vectum_ffi", "run_guarded_value")
fn run_guarded_value(body: fn() -> a, after: fn() -> Nil) -> Result(a, Nil)

/// 自動 prune ワーカーの単一実行ガード。登録名はプロセス終了時に自動解放される。
@external(erlang, "vectum_ffi", "register_prune_worker")
fn register_prune_worker() -> Bool

@external(erlang, "vectum_ffi", "unregister_prune_worker")
fn unregister_prune_worker() -> Nil

/// claim 間隔(ミリ秒)。
const poll_interval_ms = 200

/// reap チェック間隔(ミリ秒)。
const reap_interval_ms = 10_000

/// retention prune の実行間隔(ミリ秒)。1 時間に最大 1 回。
const retention_interval_ms = 3_600_000

/// prune が一時失敗した際の再試行間隔(ミリ秒)。次の 1 時間周期を待たない。
pub const prune_retry_interval_ms = 60_000

fn stale_threshold_ms(timeout_ms: Int) -> Int {
  int.max(timeout_ms * 2, 10_000)
}

fn max_effective_timeout_ms(config: Config) -> Int {
  list.fold(config.destinations, config.delivery.timeout_ms, fn(acc, dest) {
    int.max(
      acc,
      config.destination_timeout_ms(dest, config.delivery.timeout_ms),
    )
  })
}

/// delivering が滞留と見なすまでのグローバルな閾値。
/// Destination の実効タイムアウト(個別指定、無ければ [delivery].timeout_ms)
/// の最大値の 2 倍、最低 10 秒。現在の config に無い Destination
/// (hot reload で削除済みなど) のフォールバックとして使う。
/// claim_deadline_ms を持つ行はこのフォールバックではなく期限を優先する。
pub fn stale_after_ms(config: Config) -> Int {
  stale_threshold_ms(max_effective_timeout_ms(config))
}

/// claim 時点の live config から宛先ごとの claim 期限を計算する。
/// 宛先の実効 timeout + 配送ワーカーの body 取得/mark 用 storage RPC 予算。
pub fn claim_deadlines(config: Config, now_ms: Int) -> List(#(String, Int)) {
  list.map(config.destinations, fn(dest) {
    #(
      config.destination_name(dest),
      storage.claim_deadline_at(
        now_ms,
        config.destination_timeout_ms(dest, config.delivery.timeout_ms),
      ),
    )
  })
}

/// 現行 config に無い宛先(claim 後に削除された等)向けの claim 期限。
/// 最長の実効 timeout を保守的に使う。
pub fn claim_fallback_deadline(config: Config, now_ms: Int) -> Int {
  storage.claim_deadline_at(now_ms, max_effective_timeout_ms(config))
}

/// Destination ごとの reaper 閾値(ミリ秒): 実効タイムアウト×2、最低 10 秒。
/// 速い Destination が遅い Destination のタイムアウトに引きずられて
/// reaper を待たないよう、各行は自身の Destination の閾値で判定する。
pub fn stale_thresholds(config: Config) -> List(#(String, Int)) {
  list.map(config.destinations, fn(dest) {
    #(
      config.destination_name(dest),
      stale_threshold_ms(config.destination_timeout_ms(
        dest,
        config.delivery.timeout_ms,
      )),
    )
  })
}

/// 現行 config の Destination 別閾値で stale な delivering を pending に戻す。
/// config に無い Destination は `stale_after_ms(config)`(最大実効
/// タイムアウト×2、最低 10 秒)を保守的フォールバックとして使う。
pub fn reap_stale(
  store: Store,
  config: Config,
  now_ms: Int,
) -> Result(Int, sqlight.Error) {
  storage.call_reap_stale_with_thresholds(
    store,
    stale_thresholds(config),
    stale_after_ms(config),
    now_ms,
  )
}

type State {
  State(
    config: Config,
    send: fn(Outgoing) -> SendResult,
    self: Subject(Msg),
    last_reap_ms: Int,
    last_retention_ms: Int,
    prune_in_flight: Bool,
  )
}

/// 非同期 prune ワーカーの結果。失敗は短い間隔で再試行し、shutdown による
/// 中断はバッチ境界で停止し、既に別ワーカーが実行中なら重複起動をスキップする。
pub type PruneOutcome {
  PruneCompleted
  PruneFailed
  PruneInterrupted
  PruneSkipped
}

pub type Msg {
  Tick
  PruneFinished(PruneOutcome)
}

/// Supervisor 配下で dispatcher loop を起動する。
/// Storage / Metrics の参照は registry から毎 tick 読むため、
/// 先のプロセスが再起動しても自動的に新しい Subject を使う。
pub fn start_supervised(
  config: Config,
  send: fn(Outgoing) -> SendResult,
) -> Result(actor.Started(Nil), actor.StartError) {
  actor.new_with_initialiser(2000, fn(subject) {
    process.send_after(subject, poll_interval_ms, Tick)
    let now = clock.now_ms()
    actor.initialised(State(
      config:,
      send:,
      self: subject,
      last_reap_ms: now,
      // #80: 起動を周期的 prune の 1 間隔前とみなし、最初の tick で
      // (retention が設定されていれば) 即座に 1 回実行させる。
      // 1 時間未満で再起動を繰り返しても prune が走る。
      last_retention_ms: now - retention_interval_ms,
      prune_in_flight: False,
    ))
    |> actor.returning(Nil)
    |> Ok
  })
  |> actor.on_message(handle)
  |> actor.start
}

fn handle(state: State, message: Msg) -> actor.Next(State, Msg) {
  case message {
    PruneFinished(outcome) ->
      actor.continue(
        State(
          ..state,
          prune_in_flight: False,
          last_retention_ms: retention_marker_after(outcome, clock.now_ms()),
        ),
      )
    Tick -> {
      case registry.get_store_alive(), registry.get_metrics_alive() {
        Ok(store), Ok(metrics) -> {
          // hot reload された live snapshot を tick 冒頭で 1 回だけ読む。
          // この tick から spawn する worker は同じスナップショットを使う。
          let config = current_config(state.config)
          case tick(config, store, metrics, state.send) {
            Ok(_) -> Nil
            Error(error) -> {
              metrics.record_delivery_claim_failure(metrics)
              log.error([
                #("msg", "delivery_claim_failed"),
                #("error", string.inspect(error)),
              ])
            }
          }
          let state = reap_if_due(state, config, store, metrics)
          let state = prune_if_due(state, config, store, metrics)
          let _ = process.send_after(state.self, poll_interval_ms, Tick)
          actor.continue(state)
        }
        _, _ -> {
          let _ = process.send_after(state.self, poll_interval_ms, Tick)
          actor.continue(state)
        }
      }
    }
  }
}

/// hot reload の live config を返す。未 publish(テスト等)の場合は
/// start_supervised に渡された起動時 config を fallback に使う。
fn current_config(fallback: Config) -> Config {
  case config_store.current() {
    Ok(config) -> config
    Error(_) -> fallback
  }
}

/// reaper を実行してよいか。shutdown 中は stale の再開を行わない。
pub fn reap_due(shutting_down: Bool, now_ms: Int, last_reap_ms: Int) -> Bool {
  !shutting_down && now_ms - last_reap_ms >= reap_interval_ms
}

fn reap_if_due(
  state: State,
  config: Config,
  store: Store,
  metrics: Metrics,
) -> State {
  let now = clock.now_ms()
  case reap_due(shutdown.is_shutting_down(), now, state.last_reap_ms) {
    False -> state
    True -> {
      reap_and_record(store, config, metrics, now)
      State(..state, last_reap_ms: now)
    }
  }
}

/// 1 回分の reaper を実行し、結果に応じてメトリクスとログを記録する。
/// reaper の失敗は `delivery_reap_failures_total` に 1 回だけ計上する。
pub fn reap_and_record(
  store: Store,
  config: Config,
  metrics: Metrics,
  now_ms: Int,
) -> Nil {
  // ログの cutoff_ms はフォールバック(設定に無い宛先)の cutoff。
  // 通常宛先はそれぞれの閾値で判定されるため単一 cutoff ではない。
  let fallback_cutoff = now_ms - stale_after_ms(config)
  case reap_stale(store, config, now_ms) {
    Ok(0) -> Nil
    Ok(count) -> {
      metrics.record_reaped(metrics, count)
      log.info([
        #("msg", "delivery_reaped"),
        #("count", int.to_string(count)),
        #("cutoff_ms", int.to_string(fallback_cutoff)),
      ])
    }
    Error(error) -> {
      metrics.record_delivery_reap_failure(metrics)
      log.error([#("msg", "reap_failed"), #("error", string.inspect(error))])
    }
  }
}

/// 自動 prune の実行判定(retention 設定の有無と、前回実行からの経過)。
/// `last_run_ms` を注入できるため、時間を止めたテストが書ける。
pub fn prune_due(retention: Retention, now_ms: Int, last_run_ms: Int) -> Bool {
  storage.retention_enabled(retention)
  && now_ms - last_run_ms >= retention_interval_ms
}

/// prune worker の結果に応じて `last_retention_ms` に記録する基準時刻。
/// 失敗時は 1 時間後を待たず `prune_retry_interval_ms` 後に再試行する。
pub fn retention_marker_after(outcome: PruneOutcome, now_ms: Int) -> Int {
  case outcome {
    PruneFailed -> now_ms - retention_interval_ms + prune_retry_interval_ms
    _ -> now_ms
  }
}

/// [retention] が設定されていれば、起動後最初の tick を含め 1 時間に
/// 最大 1 回 prune を開始する(#80)。実削除は別プロセスが storage actor に
/// 有界バッチ (`call_prune_batch`) を順次投げるため、dispatcher tick を
/// ブロックせず、batch 間に accept / claim が割り込める。
/// shutdown 中は新規 prune を開始しない (実行中バッチは WAL で安全に中断).
fn prune_if_due(
  state: State,
  config: Config,
  store: Store,
  metrics: Metrics,
) -> State {
  let now = clock.now_ms()
  case state.prune_in_flight || shutdown.is_shutting_down() {
    True -> state
    False ->
      case prune_due(config.retention, now, state.last_retention_ms) {
        False -> state
        True -> {
          launch_prune(state, config.retention, store, metrics, now)
          State(..state, last_retention_ms: now, prune_in_flight: True)
        }
      }
  }
}

fn launch_prune(
  state: State,
  retention: Retention,
  store: Store,
  metrics: Metrics,
  now_ms: Int,
) -> Nil {
  let dispatcher = state.self
  let _ =
    process.spawn_unlinked(fn() {
      // dispatcher 再起動後も旧ワーカーが継続している場合、登録名が既に
      // 取られているため重複起動せず即座に PruneFinished を返す。
      // 旧ワーカーはそのまま継続し、グローバルな active_tasks に計上される。
      case register_prune_worker() {
        False -> process.send(dispatcher, PruneFinished(PruneSkipped))
        True -> {
          shutdown.task_started()
          metrics.record_retention_prune_in_flight(metrics, True)
          let completed =
            run_guarded_value(
              fn() {
                prune_worker(
                  retention,
                  store,
                  metrics,
                  now_ms,
                  storage.PruneCounts(succeeded: 0, dead_letter: 0, events: 0),
                )
              },
              fn() {
                shutdown.task_finished()
                unregister_prune_worker()
                metrics.record_retention_prune_in_flight(metrics, False)
              },
            )
          let outcome = case completed {
            Ok(outcome) -> outcome
            Error(_) -> {
              metrics.record_retention_prune_failure(metrics)
              log.error([
                #("msg", "retention_prune_failed"),
                #("error", "prune worker panicked"),
              ])
              PruneFailed
            }
          }
          process.send(dispatcher, PruneFinished(outcome))
        }
      }
    })
  Nil
}

fn prune_worker(
  retention: Retention,
  store: Store,
  metrics: Metrics,
  now_ms: Int,
  totals: PruneCounts,
) -> PruneOutcome {
  // 各バッチの実行前に shutdown を確認し、バッチ境界で安全に中断する。
  case shutdown.is_shutting_down() {
    True -> {
      log_retention_prune_interrupted(totals)
      PruneInterrupted
    }
    False ->
      case
        storage.call_prune_batch(
          store,
          now_ms,
          retention,
          storage.prune_batch_size,
        )
      {
        Ok(batch) -> {
          // コミット済みバッチの削除件数は即時計上する。後続バッチの SQL エラー、
          // shutdown 中断、panic のいずれでも確定分が失われないようにする。
          record_retention_metrics(metrics, batch.counts)
          let totals =
            storage.PruneCounts(
              succeeded: totals.succeeded + batch.counts.succeeded,
              dead_letter: totals.dead_letter + batch.counts.dead_letter,
              events: totals.events + batch.counts.events,
            )
          case batch.more {
            True -> prune_worker(retention, store, metrics, now_ms, totals)
            False -> {
              log_retention_pruned(totals)
              PruneCompleted
            }
          }
        }
        Error(error) -> {
          metrics.record_retention_prune_failure(metrics)
          log.error([
            #("msg", "retention_prune_failed"),
            #("error", string.inspect(error)),
          ])
          PruneFailed
        }
      }
  }
}

fn record_retention_metrics(metrics: Metrics, totals: PruneCounts) -> Nil {
  let deleted_deliveries = totals.succeeded + totals.dead_letter
  case deleted_deliveries > 0 || totals.events > 0 {
    True ->
      metrics.record_retention_deleted(
        metrics,
        deleted_deliveries,
        totals.events,
      )
    False -> Nil
  }
}

fn log_retention_prune_interrupted(counts: PruneCounts) -> Nil {
  log.info([
    #("msg", "retention_prune_interrupted"),
    #("succeeded", int.to_string(counts.succeeded)),
    #("dead_letter", int.to_string(counts.dead_letter)),
    #("events", int.to_string(counts.events)),
  ])
}

fn log_retention_pruned(counts: PruneCounts) -> Nil {
  log.info([
    #("msg", "retention_pruned"),
    #("succeeded", int.to_string(counts.succeeded)),
    #("dead_letter", int.to_string(counts.dead_letter)),
    #("events", int.to_string(counts.events)),
  ])
}

pub fn tick(
  config: Config,
  store: Store,
  metrics: Metrics,
  send: fn(Outgoing) -> SendResult,
) -> Result(Int, sqlight.Error) {
  case shutdown.is_shutting_down() {
    True -> Ok(0)
    False -> {
      // concurrency は同時実行ワーカー数の上限。spawn 予約(pending_spawns)も
      // 枠として数え、空き枠だけ claim する。
      let active = shutdown.active_workers() + shutdown.pending_spawns()
      let capacity = int.max(config.concurrency - active, 0)
      case capacity {
        0 -> Ok(0)
        _ -> {
          let now_ms = clock.now_ms()
          let deadlines = claim_deadlines(config, now_ms)
          let fallback_deadline = claim_fallback_deadline(config, now_ms)
          storage.call_claim_due_with_deadlines(
            store,
            now_ms,
            capacity,
            deadlines,
            fallback_deadline,
          )
          |> result.map(fn(due) {
            list.each(due, fn(item) {
              // spawn_unlinked: Dispatcher が死んでもワーカーは殺さない。
              // spawn 前に pending 予約を立て、ワーカー先頭で worker_started()
              // に引き継ぐ(F5)。この間は shutdown.wait_for_drain が
              // pending_spawns を見て待つため、claim 済み Delivery を
              // 取り残したまま halt しない。spawn 失敗時は FFI が予約を解放する。
              shutdown.spawn_pending_worker(fn() {
                shutdown.worker_started()
                shutdown.spawn_pending_finished()
                let completed =
                  run_guarded(
                    fn() {
                      process_one_inner(config, store, metrics, send, item)
                    },
                    fn() { shutdown.worker_finished() },
                  )
                case completed {
                  True -> Nil
                  False ->
                    log.error([
                      #("msg", "delivery_worker_panic"),
                      #("delivery_id", item.id),
                      #("destination", item.destination),
                    ])
                }
              })
              Nil
            })
            list.length(due)
          })
        }
      }
    }
  }
}

pub fn process_one(
  config: Config,
  store: Store,
  metrics: Metrics,
  send: fn(Outgoing) -> SendResult,
  item: Delivery,
) -> Nil {
  shutdown.worker_started()
  // run_guarded は panic 時に False を返す。枠解放は FFI 側で保証される。
  let completed =
    run_guarded(
      fn() { process_one_inner(config, store, metrics, send, item) },
      fn() { shutdown.worker_finished() },
    )
  case completed {
    True -> Nil
    False ->
      log.error([
        #("msg", "delivery_worker_panic"),
        #("delivery_id", item.id),
        #("destination", item.destination),
      ])
  }
}

fn process_one_inner(
  config: Config,
  store: Store,
  metrics: Metrics,
  send: fn(Outgoing) -> SendResult,
  item: Delivery,
) -> Nil {
  metrics.record_attempt(metrics)
  // decide 前の取得・解決フェーズと decide 後の永続化フェーズを分離する。
  // 永続化の失敗を decide に戻すと誤遷移＋二重計数になるため、
  // persist 層の Error はログに留めて再スケジュールしない。
  let outcome = {
    // 変換済み payload は自己完結した本文 snapshot。Event row の読み出し・
    // 解析は一切行わず、行が欠損・破損していてもそのまま配送する。
    // payload が無い場合だけ保存済み Envelope(または legacy row の再構成)を
    // storage から読む。
    use body <- result.try(case item.payload {
      Some(body) -> Ok(body)
      None ->
        storage.call_get_event_body(store, item.event_id)
        |> result.map_error(event_read_error_message)
    })
    use dest <- result.try(
      config.find_destination(config, item.destination)
      |> result.replace_error("unknown destination " <> item.destination),
    )
    let outgoing =
      delivery.build_outgoing_snapshot(
        dest,
        item.event_id,
        body,
        config.delivery.timeout_ms,
      )
    let started = clock.now_ms()
    let result = send(outgoing)
    let update =
      delivery.decide(
        config.delivery,
        item.attempts,
        result,
        clock.now_ms(),
        random_unit(),
      )
    Ok(#(item.event_id, update, clock.now_ms() - started))
  }
  case outcome {
    Ok(#(event_id, update, latency)) ->
      persist_or_log(store, metrics, item, event_id, update, latency)
    Error(reason) -> {
      log.error([
        #("msg", "delivery_failed"),
        #("delivery_id", item.id),
        #("error", reason),
      ])
      let update =
        delivery.decide(
          config.delivery,
          item.attempts,
          delivery.ConnectFailed(reason),
          clock.now_ms(),
          random_unit(),
        )
      persist_or_log(store, metrics, item, item.event_id, update, 0)
    }
  }
}

/// 取得失敗を配送 retry/dead の error 文字列にする。破損行は原因が
/// 分かるよう corrupt と明記し、従来どおり RetryScheduled/DeadLettered の
/// 対象にする(成功扱いにはしない)。
fn event_read_error_message(error: storage.EventReadError) -> String {
  case error {
    storage.EventNotFound -> "event not found"
    storage.EventCorrupt(detail) -> "corrupt event: " <> detail
    storage.EventUnavailable(error) ->
      "event unavailable: " <> string.inspect(error)
  }
}

fn persist_or_log(
  store: Store,
  metrics: Metrics,
  item: Delivery,
  event_id: String,
  update: delivery.Update,
  latency: Int,
) -> Nil {
  case
    persist_update(
      store,
      metrics,
      item,
      event_id,
      update,
      clock.now_ms(),
      latency,
    )
  {
    Ok(_) -> Nil
    Error(error) ->
      log.error([
        #("msg", "delivery_persist_failed"),
        #("delivery_id", item.id),
        #("error", string.inspect(error)),
      ])
  }
}

fn persist_update(
  store: Store,
  metrics: Metrics,
  item: Delivery,
  event_id: String,
  update: delivery.Update,
  now: Int,
  latency: Int,
) -> Result(Nil, sqlight.Error) {
  // mark 系は delivering の行にだけ効き、更新件数を返す。
  // token には item.updated_at(claim 時に claim_due が返した値)を渡す。
  // 0 件 = 自分の claim 世代が失効している(reaper に奪取済み)ため
  // metrics/ログを出さず再送サイクルに委ねる。
  case update {
    delivery.Succeeded(attempts) -> {
      case
        storage.call_mark_success(
          store,
          item.id,
          attempts,
          now,
          item.updated_at,
        )
      {
        Ok(0) -> {
          log_stale(item, event_id, "success")
          Ok(Nil)
        }
        Ok(_) -> {
          metrics.record_success(metrics, latency)
          log.info([
            #("msg", "delivery_success"),
            #("event_id", event_id),
            #("delivery_id", item.id),
            #("destination", item.destination),
            #("attempt", int.to_string(attempts)),
            #("latency", int.to_string(latency)),
            #("result", "success"),
          ])
          Ok(Nil)
        }
        Error(error) -> Error(error)
      }
    }
    delivery.RetryScheduled(attempts, next, error) -> {
      case
        storage.call_mark_retry(
          store,
          item.id,
          attempts,
          next,
          error,
          now,
          item.updated_at,
        )
      {
        Ok(0) -> {
          log_stale(item, event_id, "retry")
          Ok(Nil)
        }
        Ok(_) -> {
          metrics.record_retry(metrics)
          log.info([
            #("msg", "delivery_retry"),
            #("event_id", event_id),
            #("delivery_id", item.id),
            #("destination", item.destination),
            #("attempt", int.to_string(attempts)),
            #("latency", int.to_string(latency)),
            #("result", "retry"),
            #("error", error),
          ])
          Ok(Nil)
        }
        Error(error) -> Error(error)
      }
    }
    delivery.DeadLettered(attempts, error) -> {
      case
        storage.call_mark_dead(
          store,
          item.id,
          attempts,
          error,
          now,
          item.updated_at,
        )
      {
        Ok(0) -> {
          log_stale(item, event_id, "dead_letter")
          Ok(Nil)
        }
        Ok(_) -> {
          metrics.record_dead(metrics)
          log.error([
            #("msg", "delivery_dead"),
            #("event_id", event_id),
            #("delivery_id", item.id),
            #("destination", item.destination),
            #("attempt", int.to_string(attempts)),
            #("latency", int.to_string(latency)),
            #("result", "dead_letter"),
            #("error", error),
          ])
          Ok(Nil)
        }
        Error(error) -> Error(error)
      }
    }
  }
}

fn log_stale(item: Delivery, event_id: String, outcome: String) -> Nil {
  log.info([
    #("msg", "delivery_stale"),
    #("event_id", event_id),
    #("delivery_id", item.id),
    #("destination", item.destination),
    #("outcome", outcome),
  ])
}

pub fn random_unit() -> Float {
  case crypto.strong_random_bytes(1) {
    <<n>> -> int.to_float(n) /. 255.0
    _ -> 0.5
  }
}
