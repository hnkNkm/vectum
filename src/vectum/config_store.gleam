//// 設定の live スナップショットとホットリロード (#40)。
////
//// - live スナップショットは immutable な Config 値全体を persistent_term に
////   置き、`publish` で atomic に差し替える。Ingress はリクエスト開始時に
////   1 回、Dispatcher は tick 開始時に 1 回読み、その処理内では同じ
////   スナップショットを使う。
//// - reload は起動時に解決した設定パスから読み直し、新しい TOML を完全に
////   parse / validate してから変更不可設定の差分を確認する。すべて成功した
////   ときだけ snapshot を差し替える。失敗時は旧設定を維持し、構造化 JSON の
////   `config_reload_failed` を出す。
//// - reloader は RootSupervisor 配下の supervised actor で、起動時に自身の
////   subject/pid を persistent_term に登録する。SIGHUP は `request_reload_live`
////   で生存確認してから Reload メッセージを送り、reload を直列化する。
////   reloader が死亡しても Supervisor が再起動し、登録を更新する。

import gleam/erlang/process.{type Pid, type Subject}
import gleam/int
import gleam/list
import gleam/otp/actor
import gleam/string
import vectum/config.{type Config, ConfigError}
import vectum/log
import vectum/metrics
import vectum/registry

pub type ReloadMessage {
  Reload
  ReloadWithAck(reply: Subject(Nil))
}

pub type ReloadError {
  ConfigInvalid(messages: List(String))
  ImmutableChange(messages: List(String))
}

/// SIGHUP など外部トリガーからの reload 要求が受け付けられなかった。
pub type ReloadRequestError {
  ReloaderUnavailable
}

type ReloaderState {
  ReloaderState(path: String)
}

/// live スナップショットを atomic に差し替える。
@external(erlang, "vectum_ffi", "config_put")
pub fn publish(config: Config) -> Nil

/// 現在の live スナップショット。未 publish なら Error(Nil)。
@external(erlang, "vectum_ffi", "config_get")
pub fn current() -> Result(Config, Nil)

/// live スナップショットを消す(テストの隔離用)。
@external(erlang, "vectum_ffi", "config_clear")
pub fn clear() -> Nil

@external(erlang, "vectum_ffi", "reloader_put")
fn reloader_put(reloader: Subject(ReloadMessage), pid: Pid) -> Nil

@external(erlang, "vectum_ffi", "reloader_get")
fn reloader_get() -> Result(#(Subject(ReloadMessage), Pid), Nil)

/// 登録済み reloader を消す(テストの隔離用)。
@external(erlang, "vectum_ffi", "reloader_clear")
pub fn clear_reloader() -> Nil

/// Supervisor 配下で reloader actor を起動する。起動時に自身の subject と pid を
/// 登録し、以降 Reload メッセージを直列処理して `reload_with` 相当の reload を行う。
pub fn start_supervised(
  path: String,
) -> Result(actor.Started(Subject(ReloadMessage)), actor.StartError) {
  actor.new_with_initialiser(2000, fn(subject) {
    reloader_put(subject, process.self())
    actor.initialised(ReloaderState(path:))
    |> actor.returning(subject)
    |> Ok
  })
  |> actor.on_message(handle_reloader)
  |> actor.start
}

fn handle_reloader(
  state: ReloaderState,
  message: ReloadMessage,
) -> actor.Next(ReloaderState, ReloadMessage) {
  case message {
    Reload -> {
      let _ = reload(state.path)
      actor.continue(state)
    }
    ReloadWithAck(reply) -> {
      let _ = reload(state.path)
      process.send(reply, Nil)
      actor.continue(state)
    }
  }
}

/// 登録済み reloader の PID。未登録なら Error(Nil)。
pub fn reloader_pid() -> Result(Pid, Nil) {
  case reloader_get() {
    Ok(#(_reloader, pid)) -> Ok(pid)
    Error(_) -> Error(Nil)
  }
}

/// reloader への ack 待ち上限。SIGHUP ハンドラを長時間ブロックしない。
const reload_ack_timeout_ms = 1000

/// reloader が ack 前に落ちたとき、Supervisor による再登録を待つ短い猶予。
const reload_retry_delay_ms = 50

type ReloadAttemptOutcome {
  ReloadAcknowledged
  ReloaderExited
  ReloadAckTimedOut
  ReloaderMissing
}

/// SIGHUP handler などから、登録済み reloader へ reload を依頼する。
/// reloader が未登録または死亡している場合は `config_reload_failed`
/// (`reason = "reloader_unavailable"`) を記録して Error を返し、旧設定を維持する。
/// reloader は Supervisor によって再起動され、再登録後に再び利用可能になる。
///
/// 依頼は reloader の処理完了 ack を監視付きで待つ。生存確認後に reloader が
/// 落ちても、送信が黙って失われることはなく DOWN として検出できる。
/// ack 前に落ちた場合や、登録が死亡済み reloader を指している再起動ギャップ中は
/// 一度だけ現在登録されている reloader へ再試行し、それでも完了しなければ
/// `reloader_unavailable` として記録する。
pub fn request_reload_live() -> Result(Nil, ReloadRequestError) {
  case send_reload_request() {
    ReloadAcknowledged -> Ok(Nil)
    ReloaderExited | ReloaderMissing -> {
      process.sleep(reload_retry_delay_ms)
      case send_reload_request() {
        ReloadAcknowledged -> Ok(Nil)
        _ -> reloader_unavailable()
      }
    }
    ReloadAckTimedOut -> reloader_unavailable()
  }
}

fn send_reload_request() -> ReloadAttemptOutcome {
  case reloader_get() {
    Error(_) -> ReloaderMissing
    Ok(#(reloader, pid)) ->
      case process.subject_owner(reloader) {
        Ok(owner) ->
          case owner == pid && process.is_alive(pid) {
            True -> await_reload_ack(reloader, pid)
            False -> ReloaderMissing
          }
        Error(_) -> ReloaderMissing
      }
  }
}

fn await_reload_ack(
  reloader: Subject(ReloadMessage),
  pid: Pid,
) -> ReloadAttemptOutcome {
  let reply = process.new_subject()
  // 生存確認と送信の間に reloader が死んでも、monitor の DOWN で検出する。
  let monitor = process.monitor(pid)
  process.send(reloader, ReloadWithAck(reply))
  let selector =
    process.new_selector()
    |> process.select_map(reply, fn(_) { ReloadAcknowledged })
    |> process.select_specific_monitor(monitor, fn(_) { ReloaderExited })
  let outcome = process.selector_receive(selector, reload_ack_timeout_ms)
  process.demonitor_process(monitor)
  case outcome {
    Ok(outcome) -> outcome
    Error(_) -> ReloadAckTimedOut
  }
}

fn reloader_unavailable() -> Result(Nil, ReloadRequestError) {
  record_reload_failure()
  log.error([
    #("msg", "config_reload_failed"),
    #("reason", "reloader_unavailable"),
    #("error", "config reloader is not running"),
  ])
  Error(ReloaderUnavailable)
}

/// 直接 subject へ Reload を送る(テスト・内部用)。生存確認は行わない。
pub fn request_reload(reloader: Subject(ReloadMessage)) -> Nil {
  process.send(reloader, Reload)
}

/// 起動時に解決済みの設定パスから reload する。
/// `*_secret_env` / `*_bearer_env` は reload 時点の環境変数で解決する。
pub fn reload(path: String) -> Result(Config, ReloadError) {
  reload_with(path, config.default_getenv)
}

/// 環境変数解決を注入できる reload。成功時のみ live snapshot を差し替える。
pub fn reload_with(
  path: String,
  getenv: fn(String) -> Result(String, Nil),
) -> Result(Config, ReloadError) {
  case config.load_with(path, getenv) {
    Error(ConfigError(messages)) -> {
      log_reload_failed(path, "invalid_config", messages)
      Error(ConfigInvalid(messages))
    }
    Ok(next) ->
      case current() {
        Error(_) -> complete_reload(path, next)
        Ok(previous) ->
          case config.immutable_changes(previous, next) {
            [] -> complete_reload(path, next)
            changes -> {
              log_reload_failed(path, "immutable_change", changes)
              Error(ImmutableChange(changes))
            }
          }
      }
  }
}

/// live snapshot を差し替え、新しい `[log]` 設定を適用してから
/// レベル非依存の lifecycle info 経路で `config_reloaded` を記録する。
/// これにより旧/新の level が warn/error でも成功ログが必ず 1 回出て、
/// 戻り時点で新 `[log]` 設定が適用済みになる。sync/async・queue_limit・
/// worker fallback・ドロップ会計は新設定に従う。
fn complete_reload(path: String, next: Config) -> Result(Config, ReloadError) {
  publish(next)
  log.configure(next.log)
  log_reloaded(path, next)
  Ok(next)
}

fn log_reloaded(path: String, config: Config) -> Nil {
  log.lifecycle_info([
    #("msg", "config_reloaded"),
    #("config", path),
    #("sources", int.to_string(list.length(config.sources))),
    #("destinations", int.to_string(list.length(config.destinations))),
    #("routes", int.to_string(list.length(config.routes))),
    #("warnings", int.to_string(list.length(config.warnings))),
  ])
}

fn log_reload_failed(
  path: String,
  reason: String,
  messages: List(String),
) -> Nil {
  record_reload_failure()
  log.error([
    #("msg", "config_reload_failed"),
    #("config", path),
    #("reason", reason),
    #("error", string.join(messages, "; ")),
  ])
}

/// 失敗した reload 要求を 1 回だけ計上する。CLI / テストなど Metrics actor が
/// 無い環境では何もしない(ログは従来どおり呼出側が出す)。
fn record_reload_failure() -> Nil {
  case registry.get_metrics_alive() {
    Ok(metrics) -> metrics.record_config_reload_failure(metrics)
    Error(_) -> Nil
  }
}
