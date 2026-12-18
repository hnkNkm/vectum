import gleam/erlang/process
import gleam/list
import gleam/string
import vectum/metrics

@external(erlang, "process_ffi", "message_queue_len")
fn message_queue_len(pid: process.Pid) -> Int

pub fn prometheus_export_contains_required_series_test() {
  // 既存系列は変更しない(レイテンシ 2 件は 25ms ずつで sum 50ms / count 2 と整合)。
  let snap =
    metrics.Snapshot(
      events_received: 3,
      events_rejected: 1,
      deliveries: 4,
      deliveries_success: 2,
      deliveries_retry: 1,
      deliveries_dead: 1,
      latency_sum_ms: 50,
      latency_count: 2,
      latency_buckets: [0, 0, 2, 2, 2, 2, 2, 2, 2, 2, 2],
      reaped: 0,
      retention_deleted_deliveries: 0,
      retention_deleted_events: 0,
      delivery_claim_failures: 0,
      delivery_reap_failures: 0,
      retention_prune_failures: 0,
      config_reload_failures: 0,
      retention_prune_in_flight: 0,
    )
  let text = metrics.prometheus(snap, 7)
  assert string.contains(text, "events_received_total 3")
  assert string.contains(text, "events_rejected_total 1")
  assert string.contains(text, "deliveries_success_total 2")
  assert string.contains(text, "pending_deliveries 7")
  // #30: retention 削除カウンタも公開される
  assert string.contains(
    text,
    "# TYPE retention_deleted_deliveries_total counter",
  )
  assert string.contains(text, "retention_deleted_deliveries_total 0")
  assert string.contains(text, "# TYPE retention_deleted_events_total counter")
  assert string.contains(text, "retention_deleted_events_total 0")
  // 既存のミリ秒 sum / count は後方互換のためそのまま出す
  assert string.contains(text, "delivery_latency_milliseconds_sum 50")
  assert string.contains(text, "delivery_latency_milliseconds_count 2")
  assert string.contains(text, "# TYPE delivery_latency_seconds histogram")
}

// retention 削除の記録が累積され、prometheus 出力に反映されること。
pub fn retention_deleted_counts_accumulate_test() {
  let assert Ok(m) = metrics.start()
  metrics.record_retention_deleted(m, 3, 1)
  metrics.record_retention_deleted(m, 2, 4)
  let assert Ok(snap) = metrics.snapshot(m)
  assert snap.retention_deleted_deliveries == 5
  assert snap.retention_deleted_events == 5
  let text = metrics.prometheus(snap, 0)
  assert string.contains(text, "retention_deleted_deliveries_total 5")
  assert string.contains(text, "retention_deleted_events_total 5")
}

// バックグラウンド失敗カウンタと prune in-flight gauge の初期値・
// 加算・Prometheus 出力を検証する。
pub fn background_failure_metrics_and_gauge_test() {
  let initial = metrics.prometheus(metrics.empty(), 0)
  list.each(
    [
      "delivery_claim_failures_total",
      "delivery_reap_failures_total",
      "retention_prune_failures_total",
      "config_reload_failures_total",
    ],
    fn(name) {
      assert string.contains(initial, "# TYPE " <> name <> " counter")
      assert string.contains(initial, name <> " 0")
    },
  )
  assert string.contains(initial, "# TYPE retention_prune_in_flight gauge")
  assert string.contains(initial, "retention_prune_in_flight 0")

  let assert Ok(m) = metrics.start()
  metrics.record_delivery_claim_failure(m)
  metrics.record_delivery_claim_failure(m)
  metrics.record_delivery_reap_failure(m)
  metrics.record_retention_prune_failure(m)
  metrics.record_config_reload_failure(m)
  metrics.record_retention_prune_in_flight(m, True)
  let assert Ok(snap) = metrics.snapshot(m)
  assert snap.delivery_claim_failures == 2
  assert snap.delivery_reap_failures == 1
  assert snap.retention_prune_failures == 1
  assert snap.config_reload_failures == 1
  assert snap.retention_prune_in_flight == 1
  let text = metrics.prometheus(snap, 0)
  assert string.contains(text, "delivery_claim_failures_total 2")
  assert string.contains(text, "delivery_reap_failures_total 1")
  assert string.contains(text, "retention_prune_failures_total 1")
  assert string.contains(text, "config_reload_failures_total 1")
  assert string.contains(text, "retention_prune_in_flight 1")

  metrics.record_retention_prune_in_flight(m, False)
  let assert Ok(snap2) = metrics.snapshot(m)
  assert snap2.retention_prune_in_flight == 0
  assert string.contains(
    metrics.prometheus(snap2, 0),
    "retention_prune_in_flight 0",
  )
}

// 各境界ちょうど / 直上の値と 0ms を全境界に対して記録し、累積 bucket を検証する。
pub fn histogram_bucket_boundaries_test() {
  let assert Ok(m) = metrics.start()
  let samples = [
    0,
    5,
    6,
    10,
    11,
    25,
    26,
    50,
    51,
    100,
    101,
    250,
    251,
    500,
    501,
    1000,
    1001,
    2500,
    2501,
    5000,
    5001,
    10_000,
    10_001,
  ]
  list.each(samples, fn(latency) { metrics.record_success(m, latency) })
  let assert Ok(snap) = metrics.snapshot(m)
  // 境界 b の累積 = b 以下のサンプル数。+Inf 相当は latency_count(=成功数)と一致する。
  assert snap.latency_buckets == [2, 4, 6, 8, 10, 12, 14, 16, 18, 20, 22]
  assert snap.latency_count == 23
  assert snap.latency_sum_ms == 38_891
  assert snap.deliveries_success == 23
}

// 小さい既知サンプル(5ms, 500ms)の出力行が期待どおりのテキストになることを検証する。
pub fn histogram_exposition_lines_test() {
  let snap =
    metrics.Snapshot(
      events_received: 0,
      events_rejected: 0,
      deliveries: 2,
      deliveries_success: 2,
      deliveries_retry: 0,
      deliveries_dead: 0,
      latency_sum_ms: 505,
      latency_count: 2,
      latency_buckets: [1, 1, 1, 1, 1, 1, 2, 2, 2, 2, 2],
      reaped: 0,
      retention_deleted_deliveries: 0,
      retention_deleted_events: 0,
      delivery_claim_failures: 0,
      delivery_reap_failures: 0,
      retention_prune_failures: 0,
      config_reload_failures: 0,
      retention_prune_in_flight: 0,
    )
  let text = metrics.prometheus(snap, 0)
  let expected =
    "# HELP delivery_latency_seconds Delivery latency in seconds\n"
    <> "# TYPE delivery_latency_seconds histogram\n"
    <> "delivery_latency_seconds_bucket{le=\"0.005\"} 1\n"
    <> "delivery_latency_seconds_bucket{le=\"0.01\"} 1\n"
    <> "delivery_latency_seconds_bucket{le=\"0.025\"} 1\n"
    <> "delivery_latency_seconds_bucket{le=\"0.05\"} 1\n"
    <> "delivery_latency_seconds_bucket{le=\"0.1\"} 1\n"
    <> "delivery_latency_seconds_bucket{le=\"0.25\"} 1\n"
    <> "delivery_latency_seconds_bucket{le=\"0.5\"} 2\n"
    <> "delivery_latency_seconds_bucket{le=\"1\"} 2\n"
    <> "delivery_latency_seconds_bucket{le=\"2.5\"} 2\n"
    <> "delivery_latency_seconds_bucket{le=\"5\"} 2\n"
    <> "delivery_latency_seconds_bucket{le=\"10\"} 2\n"
    <> "delivery_latency_seconds_bucket{le=\"+Inf\"} 2\n"
    <> "delivery_latency_seconds_sum 0.505\n"
    <> "delivery_latency_seconds_count 2"
  assert string.contains(text, expected)
  // +Inf bucket / _count は成功数(total 系カウンタ)と同値
  assert string.contains(text, "deliveries_success_total 2")
}

/// タイムアウト後に遅延返信が届いても Error を返し、呼出側メールボックスに
/// 返信や監視メッセージを残さないこと。
pub fn snapshot_timeout_discards_late_reply_test() {
  let baseline = message_queue_len(process.self())
  let ready: process.Subject(process.Subject(metrics.Message)) =
    process.new_subject()
  let late_sent: process.Subject(Nil) = process.new_subject()
  let _ =
    process.spawn_unlinked(fn() {
      let subject: process.Subject(metrics.Message) = process.new_subject()
      process.send(ready, subject)
      let reply = case process.receive(subject, 2000) {
        Ok(metrics.Read(reply:)) -> reply
        _ -> panic as "expected Read"
      }
      process.sleep(1100)
      process.send(reply, metrics.empty())
      process.send(late_sent, Nil)
      Nil
    })
  let assert Ok(subject) = process.receive(ready, 1000)
  let m = metrics.Metrics(subject)
  assert metrics.snapshot(m) == Error(Nil)
  let assert Ok(Nil) = process.receive(late_sent, 2000)
  process.sleep(20)
  assert message_queue_len(process.self()) == baseline
}
