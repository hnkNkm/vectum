//// RootSupervisor。Storage / Metrics / Dispatcher / Reloader を one_for_one で監視する。
////
//// 各子プロセスは permanent で再起動される。Storage / Metrics は起動後に
//// registry へ自分の参照を登録し、Ingress / Dispatcher は registry から
//// 毎回読み出すため、再起動で Subject が変わっても追従できる。
//// Reloader は起動時に自身の subject/pid を persistent_term に登録し、
//// SIGHUP からの reload 要求を直列処理する。

import gleam/otp/static_supervisor
import gleam/otp/supervision
import gleam/result
import gleam/string
import vectum/config.{type Config}
import vectum/config_store
import vectum/delivery.{type Outgoing, type SendResult}
import vectum/destination_manager
import vectum/dispatcher
import vectum/log
import vectum/log_worker
import vectum/metrics
import vectum/mqtt_manager
import vectum/nats_manager
import vectum/registry
import vectum/storage

/// 監視木を起動する。失敗時はエラーメッセージを返す。
pub fn start_tree(
  config: Config,
  config_path: String,
  send: fn(Outgoing) -> SendResult,
) -> Result(Nil, String) {
  // 起動時の `[log]` 設定を適用する。logger actor は同期モードでも常に
  // 起動し、ホットリロードで async=true に切り替えても即座に使える。
  log.configure(config.log)
  static_supervisor.new(static_supervisor.OneForOne)
  |> static_supervisor.restart_tolerance(intensity: 10, period: 5)
  |> static_supervisor.add(logger_child())
  |> static_supervisor.add(metrics_child())
  |> static_supervisor.add(storage_child(config.storage.path))
  |> static_supervisor.add(destination_manager_child(config))
  |> static_supervisor.add(dispatcher_child(config, send))
  |> static_supervisor.add(reloader_child(config_path))
  |> static_supervisor.add(nats_manager_child(config))
  |> static_supervisor.add(mqtt_manager_child(config))
  |> static_supervisor.start
  |> result.map(fn(_) { Nil })
  |> result.map_error(fn(error) { string.inspect(error) })
}

fn logger_child() {
  supervision.worker(fn() { log_worker.start_supervised() })
}

fn metrics_child() {
  supervision.worker(fn() {
    case metrics.start_supervised() {
      Ok(started) -> {
        registry.put_metrics(started.data)
        Ok(started)
      }
      Error(e) -> Error(e)
    }
  })
}

fn storage_child(path: String) {
  supervision.worker(fn() {
    case storage.start_supervised(path) {
      Ok(started) -> {
        registry.put_store(started.data)
        Ok(started)
      }
      Error(e) -> Error(e)
    }
  })
}

fn destination_manager_child(config: Config) {
  supervision.worker(fn() { destination_manager.start_supervised(config) })
}

fn dispatcher_child(config: Config, send: fn(Outgoing) -> SendResult) {
  supervision.worker(fn() { dispatcher.start_supervised(config, send) })
}

fn reloader_child(path: String) {
  supervision.worker(fn() { config_store.start_supervised(path) })
}

fn nats_manager_child(config: Config) {
  supervision.worker(fn() { nats_manager.start_supervised(config) })
}

fn mqtt_manager_child(config: Config) {
  supervision.worker(fn() { mqtt_manager.start_supervised(config) })
}
