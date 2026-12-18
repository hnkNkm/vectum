-module(vectum_log_ffi).
-export([
    configure/3,
    config_get/0,
    try_reserve/1,
    release/0,
    record_drop/0,
    take_dropped/0,
    dropped_count/0,
    queue_count/0,
    queue_reset/0,
    dropped_reset/0,
    worker_put/2,
    worker_get/0,
    worker_alive/1,
    worker_clear/0
]).

%% ログ設定と非同期ログのキュー/ワーカー登録を管理する FFI。
%%
%% - 設定 (level rank, async, queue_limit) は persistent_term に置き、
%%   呼出側 (log.gleam) が毎回読む。既定は info(1) / 同期 / 1024。
%% - 非同期キューの予約数とドロップ数は atomics で持つ。producer は
%%   CAS で queue_limit までの枠を確保し、満杯なら即座にドロップ数を
%%   加算して戻る(ブロックしない)。
%% - logger actor は起動時に自分の Subject と Pid を登録し、再起動で
%%   上書きする。producer は登録と Pid の生存を確認し、死んでいれば
%%   同期出力へフォールバックする。

-define(DEFAULT_CONFIG, {1, false, 1024}).
-define(CONFIG_KEY, vectum_log_config).
-define(QUEUE_KEY, vectum_log_queue_count).
-define(DROP_KEY, vectum_log_drop_count).
-define(WORKER_KEY, vectum_log_worker).

configure(LevelRank, Async, QueueLimit) ->
    _ = queue_counter(),
    _ = drop_counter(),
    %% 稼働中の logger が無いときは残った予約/ドロップを持ち越さない
    %% (テスト隔離・再起動直後の初期化)。logger が生きていれば処理中の
    %% レコードがあるためカウンタを維持する。
    case worker_alive_registered() of
        true ->
            ok;
        false ->
            queue_reset(),
            dropped_reset()
    end,
    _ = persistent_term:put(?CONFIG_KEY, {LevelRank, Async, QueueLimit}),
    nil.

config_get() ->
    persistent_term:get(?CONFIG_KEY, ?DEFAULT_CONFIG).

%% 満杯なら false。成功時のみカウンタが +1 される。
try_reserve(Limit) when is_integer(Limit) ->
    Ref = queue_counter(),
    try_reserve_loop(Ref, Limit).

try_reserve_loop(Ref, Limit) ->
    Current = atomics:get(Ref, 1),
    case Current >= Limit of
        true ->
            false;
        false ->
            case atomics:compare_exchange(Ref, 1, Current, Current + 1) of
                ok ->
                    true;
                _Actual ->
                    try_reserve_loop(Ref, Limit)
            end
    end.

%% logger がメッセージを処理したら枠を返す。0 未満にはしない。
release() ->
    Ref = queue_counter(),
    release_loop(Ref).

release_loop(Ref) ->
    Current = atomics:get(Ref, 1),
    case Current =< 0 of
        true ->
            nil;
        false ->
            case atomics:compare_exchange(Ref, 1, Current, Current - 1) of
                ok ->
                    nil;
                _Actual ->
                    release_loop(Ref)
            end
    end.

record_drop() ->
    atomics:add(drop_counter(), 1, 1),
    nil.

take_dropped() ->
    atomics:exchange(drop_counter(), 1, 0).

dropped_count() ->
    atomics:get(drop_counter(), 1).

queue_count() ->
    atomics:get(queue_counter(), 1).

queue_reset() ->
    atomics:put(queue_counter(), 1, 0),
    nil.

dropped_reset() ->
    atomics:put(drop_counter(), 1, 0),
    nil.

worker_put(Subject, Pid) when is_pid(Pid) ->
    _ = persistent_term:put(?WORKER_KEY, {Subject, Pid}),
    nil.

worker_get() ->
    case persistent_term:get(?WORKER_KEY, undefined) of
        undefined -> {error, nil};
        {Subject, Pid} -> {ok, {Subject, Pid}}
    end.

worker_alive(Pid) when is_pid(Pid) ->
    erlang:is_process_alive(Pid);
worker_alive(_) ->
    false.

worker_alive_registered() ->
    case persistent_term:get(?WORKER_KEY, undefined) of
        {_Subject, Pid} when is_pid(Pid) -> erlang:is_process_alive(Pid);
        _ -> false
    end.

worker_clear() ->
    _ = persistent_term:erase(?WORKER_KEY),
    queue_reset(),
    dropped_reset(),
    nil.

queue_counter() ->
    counter(?QUEUE_KEY).

drop_counter() ->
    counter(?DROP_KEY).

counter(Key) ->
    case persistent_term:get(Key, undefined) of
        undefined ->
            Ref = atomics:new(1, [{signed, true}]),
            _ = persistent_term:put(Key, Ref),
            Ref;
        Ref ->
            Ref
    end.
