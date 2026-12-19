-module(vectum_ffi).
-export([get_env/1, set_env/2, unset_env/1, halt/1, monotonic_ms/0]).
-export([
    shutdown_flag_get/0,
    shutdown_flag_set/1,
    worker_started/0,
    worker_finished/0,
    active_worker_count/0,
    spawn_pending_worker/1,
    spawn_pending_started/0,
    spawn_pending_finished/0,
    pending_spawn_count/0,
    accept_started/0,
    accept_finished/0,
    active_accept_count/0,
    with_accept_guard/1,
    task_started/0,
    task_finished/0,
    active_task_count/0,
    register_prune_worker/0,
    unregister_prune_worker/0,
    install_signal_handlers/2,
    run_guarded/2,
    run_guarded_value/2,
    config_put/1,
    config_get/0,
    config_clear/0,
    reloader_put/2,
    reloader_get/0,
    reloader_clear/0,
    registry_put_store/1,
    registry_get_store/0,
    registry_put_metrics/1,
    registry_get_metrics/0
]).

get_env(Name) when is_binary(Name) ->
    case os:getenv(binary_to_list(Name)) of
        false -> {error, nil};
        Value -> {ok, unicode:characters_to_binary(Value)}
    end.

set_env(Name, Value) when is_binary(Name), is_binary(Value) ->
    true = os:putenv(binary_to_list(Name), binary_to_list(Value)),
    nil.

unset_env(Name) when is_binary(Name) ->
    os:unsetenv(binary_to_list(Name)),
    nil.

halt(Code) when is_integer(Code) ->
    erlang:halt(Code).
monotonic_ms() ->
    erlang:monotonic_time(millisecond).

%% ------------------------------------------------------------------
%% Graceful shutdown (vectum/shutdown.gleam)
%% ------------------------------------------------------------------

shutdown_flag_get() ->
    persistent_term:get(vectum_shutting_down, false).

shutdown_flag_set(Value) ->
    _ = persistent_term:put(vectum_shutting_down, Value),
    nil.

worker_started() ->
    atomics:add(vectum_worker_counter(), 1, 1),
    nil.

worker_finished() ->
    atomics:add(vectum_worker_counter(), 1, -1),
    nil.

active_worker_count() ->
    atomics:get(vectum_worker_counter(), 1).

%% F5: worker_started() までの間を shutdown が 0 worker と誤認しないための
%% 予約カウンタ。spawn_pending_worker/1 が加算し、ワーカー自身が
%% worker_started() 後に spawn_pending_finished() で減算する。
spawn_pending_worker(Fun) when is_function(Fun, 0) ->
    spawn_pending_started(),
    try
        _ = erlang:spawn(Fun),
        nil
    catch
        Class:Reason:Stack ->
            spawn_pending_finished(),
            erlang:raise(Class, Reason, Stack)
    end.

spawn_pending_started() ->
    atomics:add(vectum_pending_spawns_counter(), 1, 1),
    nil.

spawn_pending_finished() ->
    atomics:add(vectum_pending_spawns_counter(), 1, -1),
    nil.

pending_spawn_count() ->
    atomics:get(vectum_pending_spawns_counter(), 1).

vectum_pending_spawns_counter() ->
    case persistent_term:get(vectum_pending_spawns, undefined) of
        undefined ->
            Ref = atomics:new(1, [{signed, true}]),
            _ = persistent_term:put(vectum_pending_spawns, Ref),
            Ref;
        Ref ->
            Ref
    end.

active_accept_count() ->
    atomics:get(vectum_accept_counter(), 1).

accept_started() ->
    atomics:add(vectum_accept_counter(), 1, 1),
    nil.

accept_finished() ->
    atomics:add(vectum_accept_counter(), 1, -1),
    nil.

vectum_accept_counter() ->
    case persistent_term:get(vectum_active_accepts, undefined) of
        undefined ->
            Ref = atomics:new(1, [{signed, true}]),
            _ = persistent_term:put(vectum_active_accepts, Ref),
            Ref;
        Ref ->
            Ref
    end.

%% In-flight POST の完了を待つためのガード(shutdown/with_accept_guard 経由)。
%% accept_finished() を必ず呼んでから返す。例外は再送出して振る舞いを変えない。
with_accept_guard(Fun) ->
    accept_started(),
    try Fun() of
        Result -> accept_finished(), Result
    catch Class:Reason:Stack ->
        accept_finished(), erlang:raise(Class, Reason, Stack)
    end.

vectum_worker_counter() ->
    case persistent_term:get(vectum_active_workers, undefined) of
        undefined ->
            Ref = atomics:new(1, [{signed, true}]),
            _ = persistent_term:put(vectum_active_workers, Ref),
            Ref;
        Ref ->
            Ref
    end.

%% 非同期バックグラウンドタスク(自動 prune ワーカー等)の実行数。
%% shutdown の drain は配送ワーカーと同様にこのカウンタも待つ。
task_started() ->
    atomics:add(vectum_active_tasks_counter(), 1, 1),
    nil.

task_finished() ->
    atomics:add(vectum_active_tasks_counter(), 1, -1),
    nil.

active_task_count() ->
    atomics:get(vectum_active_tasks_counter(), 1).

vectum_active_tasks_counter() ->
    case persistent_term:get(vectum_active_tasks, undefined) of
        undefined ->
            Ref = atomics:new(1, [{signed, true}]),
            _ = persistent_term:put(vectum_active_tasks, Ref),
            Ref;
        Ref ->
            Ref
    end.

%% 自動 prune ワーカーの単一実行ガード。登録名はプロセス終了時に自動解放される。
%% 既に実行中なら false を返し、呼出側は重複起動をスキップする。
register_prune_worker() ->
    try
        register(vectum_prune_worker, self()),
        true
    catch
        error:badarg -> false
    end.

unregister_prune_worker() ->
    _ = catch unregister(vectum_prune_worker),
    nil.

%% 既定の erl_signal_handler を外し、
%% SIGTERM / SIGINT は graceful shutdown シーケンスへ、SIGHUP は設定 reload へ
%% 委譲するハンドラに差し替える。SIGQUIT(halt) / SIGUSR1(crash dump 付き halt)の
%% 標準挙動は vectum_signal_handler 側で erl_signal_handler と同等に実装する。
%% sigint は handle にできない環境があるため失敗を無視する。
install_signal_handlers(ShutdownFun, ReloadFun) ->
    _ = gen_event:delete_handler(erl_signal_server, erl_signal_handler, []),
    _ = gen_event:delete_handler(
        erl_signal_server,
        vectum_signal_handler,
        []
    ),
    ok = gen_event:add_handler(
        erl_signal_server,
        vectum_signal_handler,
        [ShutdownFun, ReloadFun]
    ),
    _ = os:set_signal(sigterm, handle),
    _ = catch os:set_signal(sigint, handle),
    _ = os:set_signal(sighup, handle),
    nil.

%% ------------------------------------------------------------------
%% Live config (vectum/config_store.gleam)
%% ------------------------------------------------------------------

config_put(Value) ->
    _ = persistent_term:put(vectum_live_config, Value),
    nil.

config_get() ->
    case persistent_term:get(vectum_live_config, undefined) of
        undefined -> {error, nil};
        Value -> {ok, Value}
    end.

config_clear() ->
    _ = persistent_term:erase(vectum_live_config),
    nil.

%% Supervisor 配下の reloader actor の subject と pid を保持する。
%% SIGHUP ハンドラはここから取得し、生存確認してから reload を依頼する。
reloader_put(Subject, Pid) ->
    _ = persistent_term:put(vectum_reloader, {Subject, Pid}),
    nil.

reloader_get() ->
    case persistent_term:get(vectum_reloader, undefined) of
        undefined -> {error, nil};
        {Subject, Pid} -> {ok, {Subject, Pid}}
    end.

reloader_clear() ->
    _ = persistent_term:erase(vectum_reloader),
    nil.

%% ワーカー枠の解放を panic でも保証するためのガード(vectum/dispatcher.gleam)。
%% Fun() を実行し、例外の有無に関わらず必ず After() を呼ぶ。
%% 戻り値は Fun() が完走したかどうか。panic 時は false。
run_guarded(Fun, After) ->
    Result = try Fun(), true
    catch _:_ -> false
    end,
    After(),
    Result.

%% Fun() の戻り値を保持しつつ、panic でも After() を呼ぶ版。
%% 完走時は {ok, Value}、panic 時は {error, nil}(Gleam Result(a, Nil))。
run_guarded_value(Fun, After) ->
    Result = try {ok, Fun()}
    catch _:_ -> {error, nil}
    end,
    After(),
    Result.

%% ------------------------------------------------------------------
%% Registry (vectum/registry.gleam)
%% ------------------------------------------------------------------

registry_put_store(Value) ->
    _ = persistent_term:put(vectum_registry_store, Value),
    nil.

registry_get_store() ->
    case persistent_term:get(vectum_registry_store, undefined) of
        undefined -> {error, nil};
        Value -> {ok, Value}
    end.

registry_put_metrics(Value) ->
    _ = persistent_term:put(vectum_registry_metrics, Value),
    nil.

registry_get_metrics() ->
    case persistent_term:get(vectum_registry_metrics, undefined) of
        undefined -> {error, nil};
        Value -> {ok, Value}
    end.
