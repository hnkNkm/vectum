//// NATS Source Adapter の manager。
////
//// RootSupervisor 配下では manager だけが supervised actor で、各 NATS Source
//// worker は `process.spawn_unlinked` で起動・監視される。共通の照合・
//// backoff・停止ロジックは `source_manager` に委譲し、この module は
//// NATS 固有の Source 抽出・worker 起動・停止だけを提供する。

import gleam/erlang/process.{type Pid}
import gleam/otp/actor
import vectum/config.{type Config}
import vectum/nats_ffi
import vectum/nats_source
import vectum/source_manager
import vectum/source_worker

/// 互換用のメッセージ型エイリアス。
pub type Msg =
  source_manager.Msg

pub opaque type Manager {
  Manager(inner: source_manager.Manager)
}

/// Supervisor 配下で manager actor を起動する。
/// 返り値の `data` はテスト/観測用の Manager ハンドル。
pub fn start_supervised(
  config: Config,
) -> Result(actor.Started(Manager), actor.StartError) {
  case source_manager.start_supervised(config, adapter()) {
    Ok(started) -> Ok(actor.Started(..started, data: Manager(started.data)))
    Error(error) -> Error(error)
  }
}

/// manager を停止し、管理下の worker に stop を送る。
pub fn stop(manager: Manager) -> Nil {
  source_manager.stop(manager.inner)
}

/// 現在の worker 一覧 (source 名 → worker pid)。テスト・観測用。
pub fn worker_pids(manager: Manager) -> List(#(String, Pid)) {
  source_manager.worker_pids(manager.inner)
}

fn adapter() -> source_manager.Adapter {
  source_manager.Adapter(
    kind: source_worker.Nats,
    sources: fn(live_config) { config.nats_sources(live_config) },
    broker_of: fn(source) {
      source_worker.broker_of(source_worker.Nats, source)
    },
    spawn_worker: fn(run_config, source, manager_pid) {
      process.spawn_unlinked(fn() {
        nats_source.run(run_config, source, manager_pid)
      })
    },
    stop_worker: fn(pid) { nats_ffi.notify_worker(pid, "stop") },
  )
}
