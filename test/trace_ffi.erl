-module(trace_ffi).
-export([
    start_exec_trace/1,
    stop_exec_trace/2,
    exec_counts/1,
    wait_exec_count/4
]).

%% Test-only tracing of sqlight_ffi:exec/2 calls from a specific process,
%% used to observe how many SQLite transactions the storage actor opens.

start_exec_trace(Target) when is_pid(Target) ->
    Collector = spawn(fun() ->
        loop(#{<<"begin">> => 0, <<"commit">> => 0, <<"rollback">> => 0, <<"other">> => 0})
    end),
    _ = code:ensure_loaded(sqlight_ffi),
    _ = erlang:trace_pattern({sqlight_ffi, exec, 2}, true, [local]),
    _ = erlang:trace(Target, true, [call, {tracer, Collector}]),
    Collector;
start_exec_trace(_) ->
    undefined.

stop_exec_trace(Target, Collector) ->
    case is_pid(Target) of
        true -> _ = erlang:trace(Target, false, [call]);
        false -> ok
    end,
    _ = erlang:trace_pattern({sqlight_ffi, exec, 2}, false, [local]),
    case is_pid(Collector) of
        true -> Collector ! stop;
        false -> ok
    end,
    nil.

exec_counts(Collector) when is_pid(Collector) ->
    Ref = make_ref(),
    Collector ! {get, self(), Ref},
    receive
        {Ref, Counts} -> Counts
    after 2000 ->
            {-1, -1, -1, -1}
    end;
exec_counts(_) ->
    {-1, -1, -1, -1}.

wait_exec_count(Collector, Which, Min, TimeoutMs)
  when is_pid(Collector), is_binary(Which), is_integer(Min), is_integer(TimeoutMs) ->
    Deadline = erlang:monotonic_time(millisecond) + TimeoutMs,
    wait_loop(Collector, Which, Min, Deadline);
wait_exec_count(_, _, _, _) ->
    false.

wait_loop(Collector, Which, Min, Deadline) ->
    {B, C, R, O} = exec_counts(Collector),
    Value = case Which of
        <<"begin">> -> B;
        <<"commit">> -> C;
        <<"rollback">> -> R;
        _ -> O
    end,
    case Value >= Min of
        true -> true;
        false ->
            case erlang:monotonic_time(millisecond) >= Deadline of
                true -> false;
                false ->
                    timer:sleep(5),
                    wait_loop(Collector, Which, Min, Deadline)
            end
    end.

loop(Counts) ->
    receive
        {trace, _Pid, call, {sqlight_ffi, exec, [Sql, _Conn]}} ->
            Key = classify(Sql),
            loop(Counts#{Key => maps:get(Key, Counts) + 1});
        {get, From, Ref} ->
            From ! {Ref, {
                maps:get(<<"begin">>, Counts),
                maps:get(<<"commit">>, Counts),
                maps:get(<<"rollback">>, Counts),
                maps:get(<<"other">>, Counts)
            }},
            loop(Counts);
        stop ->
            ok
    end.

classify(<<"begin immediate">>) -> <<"begin">>;
classify(<<"commit">>) -> <<"commit">>;
classify(<<"rollback">>) -> <<"rollback">>;
classify(_) -> <<"other">>.
