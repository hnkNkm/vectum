//// 永続 NATS / MQTT destination session の manager。
////
//// RootSupervisor 配下で Dispatcher より先に起動する supervised actor。
//// live config snapshot から NATS/MQTT destination の接続 identity ごとの
//// desired spec を計算し、200ms ごとに照合する:
//// - 新規 identity: unlinked session を起動し、不変の key -> Pid map を
////   persistent_term へ公開する(起動時の初期照合は返る前に完了)。
//// - 削除・identity 変更: active map から即除外し、旧 session へ retire を送る。
////   受付済み/in-flight は deadline まで完了させ、retire grace 経過後は kill する。
//// - subject/topic/QoS/retain/timeout 変更は connection key に含まれず再接続しない。
//// - session 死亡: active map から外し、250..5000ms の capped backoff で再起動する。
////   再起動待ちの間、送信側は即 retryable で失敗する。
//// - shutdown_started では session を閉じず、drain 完了後の post-drain hook が
////   残り猶予内で停止する。manager / root supervisor 死亡時は session が owner
////   監視で自ら socket を閉じて終了する。

import gleam/dict.{type Dict}
import gleam/erlang/process.{type Pid, type Subject}
import gleam/int
import gleam/list
import gleam/option.{type Option, None, Some}
import gleam/otp/actor
import vectum/clock
import vectum/config.{type Config}
import vectum/config_store
import vectum/destination_connections
import vectum/log
import vectum/mqtt_ffi
import vectum/nats_ffi
import vectum/shutdown

const reconcile_interval_ms = 200

const max_retire_grace_ms = 30_000

pub type SessionSpec {
  NatsSession(
    key: String,
    broker: String,
    token: String,
    username: String,
    password: String,
  )
  MqttSession(
    key: String,
    broker: String,
    username: String,
    password: String,
    client_id: Option(String),
    keepalive: Int,
  )
}

type Session {
  Session(spec: SessionSpec, pid: Pid, failures: Int, started_at: Int)
}

type Retiring {
  Retiring(pid: Pid, at: Int)
}

type Backoff {
  Backoff(spec: SessionSpec, failures: Int, next_at: Int)
}

type State {
  State(
    config: Config,
    max_timeout_ms: Int,
    subject: Subject(Msg),
    sessions: Dict(String, Session),
    retiring: List(Retiring),
    backoffs: Dict(String, Backoff),
    published: Dict(String, Pid),
  )
}

pub opaque type Manager {
  Manager(subject: Subject(Msg))
}

pub type Msg {
  Tick
  GetSessions(reply: Subject(List(#(String, Pid))))
  ShutdownSessions(remaining_ms: Int, reply: Subject(Nil))
  Stop
}

/// Supervisor 配下で manager actor を起動する。起動時に現在の live config
/// (無ければ渡された config)から初期 session を起動し、map を公開して返る。
pub fn start_supervised(
  config: Config,
) -> Result(actor.Started(Manager), actor.StartError) {
  actor.new_with_initialiser(2000, fn(subject) {
    let initial = current_config(config)
    destination_connections.publish_manager_pid(process.self())
    // 旧 manager の残骸 map を先に消し、起動時の照合結果だけを公開する。
    destination_connections.publish_session_map(dict.new())
    // drain 後の停止は manager へ通知し、active + retiring の全 session を
    // 残り猶予内で閉じる(manager が死んでいれば active map から直接閉じる)。
    let hook_subject = subject
    shutdown.install_post_drain_hook(fn(remaining_ms) {
      run_shutdown_hook(hook_subject, remaining_ms)
    })
    let state =
      State(
        config: initial,
        max_timeout_ms: max_effective_timeout(initial),
        subject:,
        sessions: dict.new(),
        retiring: [],
        backoffs: dict.new(),
        published: dict.new(),
      )
    let state = reconcile(state, True)
    let _ = process.send_after(subject, reconcile_interval_ms, Tick)
    actor.initialised(state)
    |> actor.returning(Manager(subject))
    |> Ok
  })
  |> actor.on_message(handle)
  |> actor.start
}

/// manager を停止し、管理下の session に stop を送る。
pub fn stop(manager: Manager) -> Nil {
  process.send(manager.subject, Stop)
}

pub fn manager_pid(manager: Manager) -> Result(Pid, Nil) {
  process.subject_owner(manager.subject)
}

/// 現在の active session 一覧 (hashed identity key -> session pid)。テスト・観測用。
pub fn session_pids(manager: Manager) -> List(#(String, Pid)) {
  let reply = process.new_subject()
  process.send(manager.subject, GetSessions(reply))
  case process.receive(reply, 1000) {
    Ok(entries) -> entries
    Error(_) -> []
  }
}

/// session 再起動の delay を failures 回数から計算する(capped backoff)。
pub fn restart_delay_ms(failures: Int) -> Int {
  restart_delay_loop(failures, 250)
}

fn restart_delay_loop(failures: Int, delay: Int) -> Int {
  case failures <= 1 || delay >= 5000 {
    True -> int.min(delay, 5000)
    False -> restart_delay_loop(failures - 1, delay * 2)
  }
}

fn handle(state: State, message: Msg) -> actor.Next(State, Msg) {
  case message {
    Tick -> {
      let state = reconcile(state, False)
      let _ = process.send_after(state.subject, reconcile_interval_ms, Tick)
      actor.continue(state)
    }
    GetSessions(reply) -> {
      let entries =
        dict.fold(state.sessions, [], fn(acc, key, session) {
          [#(key, session.pid), ..acc]
        })
      process.send(reply, entries)
      actor.continue(state)
    }
    ShutdownSessions(remaining_ms, reply) -> {
      let active_pids =
        dict.fold(state.sessions, [], fn(acc, _key, session) {
          [session.pid, ..acc]
        })
      let retiring_pids = list.map(state.retiring, fn(item) { item.pid })
      destination_connections.clear_session_map()
      destination_connections.shutdown_session_pids(
        list.append(active_pids, retiring_pids),
        remaining_ms,
      )
      process.send(reply, Nil)
      actor.continue(
        State(
          ..state,
          sessions: dict.new(),
          retiring: [],
          backoffs: dict.new(),
          published: dict.new(),
        ),
      )
    }
    Stop -> {
      stop_all(state)
      actor.stop()
    }
  }
}

fn run_shutdown_hook(subject: Subject(Msg), remaining_ms: Int) -> Nil {
  case process.subject_owner(subject) {
    Ok(pid) ->
      case process.is_alive(pid) {
        True -> {
          let reply = process.new_subject()
          process.send(subject, ShutdownSessions(remaining_ms:, reply:))
          case process.receive(reply, int.max(remaining_ms, 10)) {
            Ok(Nil) -> Nil
            Error(_) -> destination_connections.shutdown_sessions(0)
          }
        }
        False -> destination_connections.shutdown_sessions(remaining_ms)
      }
    Error(_) -> destination_connections.shutdown_sessions(remaining_ms)
  }
}

fn stop_all(state: State) -> Nil {
  let active_pids =
    dict.fold(state.sessions, [], fn(acc, _key, session) {
      [session.pid, ..acc]
    })
  let retiring_pids = list.map(state.retiring, fn(item) { item.pid })
  list.each(list.append(active_pids, retiring_pids), fn(pid) {
    destination_connections.stop_session(pid)
  })
  destination_connections.clear_session_map_if(state.published)
  case destination_connections.current_manager_pid() {
    Ok(pid) ->
      case pid == process.self() {
        True -> destination_connections.clear_manager_pid()
        False -> Nil
      }
    Error(_) -> Nil
  }
  Nil
}

fn reconcile(state: State, force: Bool) -> State {
  case !force && shutdown.is_shutting_down() {
    // shutdown_started 後も drain 中の配送ワーカーは session を使うため、
    // ここでは session を閉じたり再起動したりしない。停止は post-drain hook。
    True -> state
    False -> {
      let now = clock.now_ms()
      let config = current_config(state.config)
      let desired = desired_specs(config)
      let new_max_timeout = max_effective_timeout(config)
      let grace =
        int.min(
          int.max(int.max(state.max_timeout_ms, new_max_timeout), 1),
          max_retire_grace_ms,
        )
      let state = cleanup_retiring(state, now)
      let state = State(..state, config:, max_timeout_ms: new_max_timeout)
      // 1. 不要・identity 変更・死亡した active session を処理する。
      let state =
        dict.fold(state.sessions, state, fn(acc, key, session) {
          case dict.get(desired, key) {
            Error(_) -> retire_session(acc, key, session, now, grace, "removed")
            Ok(spec) ->
              case spec == session.spec {
                False ->
                  retire_session(
                    acc,
                    key,
                    session,
                    now,
                    grace,
                    "config_changed",
                  )
                True ->
                  case process.is_alive(session.pid) {
                    True -> {
                      let session = case
                        session.failures > 0
                        && now - session.started_at >= 10_000
                      {
                        True -> Session(..session, failures: 0)
                        False -> session
                      }
                      State(
                        ..acc,
                        sessions: dict.insert(acc.sessions, key, session),
                      )
                    }
                    False -> session_died(acc, key, session, now)
                  }
              }
          }
        })
      // 2. desired に無い・spec が変わった backoff を破棄する。
      let state =
        dict.fold(state.backoffs, state, fn(acc, key, backoff) {
          case dict.get(desired, key) {
            Ok(spec) if spec == backoff.spec -> acc
            _ -> State(..acc, backoffs: dict.delete(acc.backoffs, key))
          }
        })
      // 3. 未起動の desired session を起動する(backoff 待ちなら待つ)。
      let state =
        list.fold(dict.to_list(desired), state, fn(acc, entry) {
          let #(key, spec) = entry
          case dict.has_key(acc.sessions, key) {
            True -> acc
            False ->
              case dict.get(acc.backoffs, key) {
                Ok(backoff) ->
                  case backoff.spec == spec && now < backoff.next_at {
                    True -> acc
                    False ->
                      start_session(
                        State(..acc, backoffs: dict.delete(acc.backoffs, key)),
                        key,
                        spec,
                        backoff.failures,
                        now,
                      )
                  }
                Error(_) -> start_session(acc, key, spec, 0, now)
              }
          }
        })
      sync_registry(state)
    }
  }
}

fn cleanup_retiring(state: State, now: Int) -> State {
  let retiring =
    list.filter(state.retiring, fn(item) {
      case process.is_alive(item.pid) {
        False -> False
        True ->
          case now >= item.at {
            True -> {
              process.kill(item.pid)
              False
            }
            False -> True
          }
      }
    })
  State(..state, retiring:)
}

fn retire_session(
  state: State,
  key: String,
  session: Session,
  now: Int,
  grace: Int,
  reason: String,
) -> State {
  let state = State(..state, sessions: dict.delete(state.sessions, key))
  case process.is_alive(session.pid) {
    False -> state
    True -> {
      destination_connections.retire_session(session.pid)
      log.info([
        #("msg", "destination_session_stopped"),
        #("protocol", spec_protocol(session.spec)),
        #("broker", spec_broker(session.spec)),
        #("key", key),
        #("reason", reason),
      ])
      State(..state, retiring: [
        Retiring(pid: session.pid, at: now + grace),
        ..state.retiring
      ])
    }
  }
}

fn session_died(
  state: State,
  key: String,
  session: Session,
  now: Int,
) -> State {
  let failures = session.failures + 1
  let delay = restart_delay_ms(failures)
  log.error([
    #("msg", "destination_session_exited"),
    #("protocol", spec_protocol(session.spec)),
    #("broker", spec_broker(session.spec)),
    #("key", key),
    #("failures", int.to_string(failures)),
  ])
  log.error([
    #("msg", "destination_session_restarting"),
    #("protocol", spec_protocol(session.spec)),
    #("broker", spec_broker(session.spec)),
    #("key", key),
    #("failures", int.to_string(failures)),
    #("delay_ms", int.to_string(delay)),
  ])
  State(
    ..state,
    sessions: dict.delete(state.sessions, key),
    backoffs: dict.insert(
      state.backoffs,
      key,
      Backoff(spec: session.spec, failures:, next_at: now + delay),
    ),
  )
}

fn start_session(
  state: State,
  key: String,
  spec: SessionSpec,
  failures: Int,
  now: Int,
) -> State {
  case start_spec(spec, process.self()) {
    Ok(pid) -> {
      log.info([
        #("msg", "destination_session_started"),
        #("protocol", spec_protocol(spec)),
        #("broker", spec_broker(spec)),
        #("key", key),
      ])
      let session = Session(spec:, pid:, failures:, started_at: now)
      State(..state, sessions: dict.insert(state.sessions, key, session))
    }
    Error(reason) -> {
      let failures = failures + 1
      let delay = restart_delay_ms(failures)
      log.error([
        #("msg", "destination_session_start_failed"),
        #("protocol", spec_protocol(spec)),
        #("broker", spec_broker(spec)),
        #("key", key),
        #("reason", reason),
      ])
      log.error([
        #("msg", "destination_session_restarting"),
        #("protocol", spec_protocol(spec)),
        #("broker", spec_broker(spec)),
        #("key", key),
        #("failures", int.to_string(failures)),
        #("delay_ms", int.to_string(delay)),
      ])
      State(
        ..state,
        backoffs: dict.insert(
          state.backoffs,
          key,
          Backoff(spec:, failures:, next_at: now + delay),
        ),
      )
    }
  }
}

fn start_spec(spec: SessionSpec, manager: Pid) -> Result(Pid, String) {
  case spec {
    NatsSession(broker:, token:, username:, password:, ..) ->
      nats_ffi.session_start(broker, token, username, password, manager)
    MqttSession(broker:, username:, password:, client_id:, keepalive:, ..) -> {
      let client_id = case client_id {
        None -> ""
        Some(id) -> id
      }
      mqtt_ffi.session_start(
        broker,
        username,
        password,
        client_id,
        keepalive,
        manager,
      )
    }
  }
}

fn sync_registry(state: State) -> State {
  let next =
    dict.fold(state.sessions, dict.new(), fn(acc, key, session) {
      dict.insert(acc, key, session.pid)
    })
  case next == state.published {
    True -> state
    False -> {
      destination_connections.publish_session_map(next)
      State(..state, published: next)
    }
  }
}

fn desired_specs(config: Config) -> Dict(String, SessionSpec) {
  list.fold(config.destinations, dict.new(), fn(acc, destination) {
    case destination {
      config.NatsDestination(broker:, auth:, ..) -> {
        let key = destination_connections.nats_connection_key(broker, auth)
        let #(token, username, password) = nats_ffi.auth_parts(auth)
        dict.insert(
          acc,
          key,
          NatsSession(key:, broker:, token:, username:, password:),
        )
      }
      config.MqttDestination(broker:, auth:, client_id:, keepalive:, ..) -> {
        let key =
          destination_connections.mqtt_connection_key(
            broker,
            auth,
            client_id,
            keepalive,
          )
        let #(username, password) = mqtt_ffi.auth_parts(auth)
        dict.insert(
          acc,
          key,
          MqttSession(
            key:,
            broker:,
            username:,
            password:,
            client_id:,
            keepalive:,
          ),
        )
      }
      config.HttpDestination(..) -> acc
    }
  })
}

fn max_effective_timeout(config: Config) -> Int {
  list.fold(config.destinations, 0, fn(acc, dest) {
    int.max(
      acc,
      config.destination_timeout_ms(dest, config.delivery.timeout_ms),
    )
  })
}

fn spec_protocol(spec: SessionSpec) -> String {
  case spec {
    NatsSession(..) -> "nats"
    MqttSession(..) -> "mqtt"
  }
}

fn spec_broker(spec: SessionSpec) -> String {
  case spec {
    NatsSession(broker:, ..) -> broker
    MqttSession(broker:, ..) -> broker
  }
}

fn current_config(fallback: Config) -> Config {
  case config_store.current() {
    Ok(config) -> config
    Error(_) -> fallback
  }
}
