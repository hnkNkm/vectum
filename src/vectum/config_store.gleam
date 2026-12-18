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
//// - SIGHUP は専用 reloader プロセスへメッセージを送り、reload を直列化する。

import gleam/erlang/process.{type Pid, type Subject}
import gleam/int
import gleam/list
import gleam/string
import vectum/config.{type Config, ConfigError}
import vectum/log

pub type ReloadMessage {
  Reload
}

pub type ReloadError {
  ConfigInvalid(messages: List(String))
  ImmutableChange(messages: List(String))
}

/// reloader プロセスの起動準備待ちがタイムアウトした。
pub type ReloaderStartError {
  ReloaderStartTimeout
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

/// SIGHUP handler からメッセージを受け、reload を直列実行するプロセスを起動する。
/// ready 通知がタイムアウトした場合は起動したプロセスを kill して Error を返す。
pub fn start_reloader(
  path: String,
) -> Result(#(Subject(ReloadMessage), Pid), ReloaderStartError) {
  let ready = process.new_subject()
  let pid =
    process.spawn_unlinked(fn() {
      let inbox = process.new_subject()
      process.send(ready, inbox)
      reload_loop(path, inbox)
    })
  await_reloader(ready, pid, 5000)
}

/// reloader の ready 通知を待つ。タイムアウト時はプロセスを kill して
/// `ReloaderStartTimeout` を返す。start_reloader とテストで共有する。
pub fn await_reloader(
  ready: Subject(Subject(ReloadMessage)),
  pid: Pid,
  timeout_ms: Int,
) -> Result(#(Subject(ReloadMessage), Pid), ReloaderStartError) {
  case process.receive(ready, timeout_ms) {
    Ok(inbox) -> Ok(#(inbox, pid))
    Error(_) -> {
      process.kill(pid)
      Error(ReloaderStartTimeout)
    }
  }
}

pub fn request_reload(reloader: Subject(ReloadMessage)) -> Nil {
  process.send(reloader, Reload)
}

fn reload_loop(path: String, inbox: Subject(ReloadMessage)) -> Nil {
  let Reload = process.receive_forever(inbox)
  let _ = reload(path)
  reload_loop(path, inbox)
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
        Error(_) -> {
          publish(next)
          log_reloaded(path, next)
          Ok(next)
        }
        Ok(previous) ->
          case config.immutable_changes(previous, next) {
            [] -> {
              publish(next)
              log_reloaded(path, next)
              Ok(next)
            }
            changes -> {
              log_reload_failed(path, "immutable_change", changes)
              Error(ImmutableChange(changes))
            }
          }
      }
  }
}

fn log_reloaded(path: String, config: Config) -> Nil {
  log.info([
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
  log.error([
    #("msg", "config_reload_failed"),
    #("config", path),
    #("reason", reason),
    #("error", string.join(messages, "; ")),
  ])
}
