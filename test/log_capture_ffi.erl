-module(log_capture_ffi).
-export([capture/1, await_log/2]).

%% Run Fun with this process (and any processes it spawns) writing stdout
%% to an in-memory IO server instead of the terminal. Returns the captured
%% bytes. Used by tests to assert that secrets never appear in logs.
%%
%% io:put_chars/1 resolves the caller's group_leader, so temporarily
%% replacing the group leader captures structured log lines from both the
%% calling process and child processes spawned while capture is active.
capture(Fun) when is_function(Fun, 0) ->
    Self = self(),
    Collector = spawn(fun() -> io_loop(<<>>) end),
    OldLeader = group_leader(),
    put(log_capture_collector, Collector),
    group_leader(Collector, Self),
    try
        _ = Fun(),
        Collector ! {get, Self},
        receive
            {captured, Bin} -> Bin
        after 5000 ->
                <<>>
        end
    after
        erase(log_capture_collector),
        group_leader(OldLeader, Self),
        exit(Collector, kill)
    end.

%% While capture/1 is active, wait until Pattern has appeared in the
%% captured output (bounded poll, 10ms interval). Lets tests synchronize on
%% an asynchronous worker log line instead of sleeping.
await_log(Pattern, TimeoutMs) when is_binary(Pattern), is_integer(TimeoutMs) ->
    case get(log_capture_collector) of
        undefined ->
            false;
        Collector ->
            Deadline = erlang:monotonic_time(millisecond) + TimeoutMs,
            await_log_loop(Collector, Pattern, Deadline)
    end;
await_log(_, _) ->
    false.

await_log_loop(Collector, Pattern, Deadline) ->
    Ref = make_ref(),
    Collector ! {has, Pattern, self(), Ref},
    receive
        {Ref, true} ->
            true;
        {Ref, false} ->
            case erlang:monotonic_time(millisecond) >= Deadline of
                true ->
                    false;
                false ->
                    timer:sleep(10),
                    await_log_loop(Collector, Pattern, Deadline)
            end
    after 2000 ->
            false
    end.

io_loop(Acc) ->
    receive
        {io_request, From, ReplyAs, {put_chars, _Encoding, Chars}} ->
            Bin = to_binary(Chars),
            From ! {io_reply, ReplyAs, ok},
            io_loop(<<Acc/binary, Bin/binary>>);
        {io_request, From, ReplyAs, {put_chars, Chars}} ->
            Bin = to_binary(Chars),
            From ! {io_reply, ReplyAs, ok},
            io_loop(<<Acc/binary, Bin/binary>>);
        {io_request, From, ReplyAs, _Other} ->
            From ! {io_reply, ReplyAs, ok},
            io_loop(Acc);
        {has, Pattern, From, Ref} ->
            Found = binary:match(Acc, Pattern) =/= nomatch,
            From ! {Ref, Found},
            io_loop(Acc);
        {get, Pid} ->
            Pid ! {captured, Acc},
            io_loop(Acc)
    end.

to_binary(Chars) ->
    case unicode:characters_to_binary(Chars) of
        Bin when is_binary(Bin) -> Bin;
        _ -> iolist_to_binary(Chars)
    end.
