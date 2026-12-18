-module(process_ffi).
-export([links/1, message_queue_len/1, suspend/1, resume/1]).

%% Test-only helper for finding the supervisor linked to a supervised child
%% so tests can clean up root supervision trees they started.
links(Pid) when is_pid(Pid) ->
    case erlang:process_info(Pid, links) of
        {links, Links} -> [Link || Link <- Links, is_pid(Link)];
        _ -> []
    end;
links(_) ->
    [].


message_queue_len(Pid) when is_pid(Pid) ->
    case erlang:process_info(Pid, message_queue_len) of
        {message_queue_len, Len} -> Len;
        _ -> -1
    end;
message_queue_len(_) ->
    -1.

%% Test-only helpers to pause a worker (e.g. logger) without killing it so
%% queue/drop behavior can be observed deterministically.
suspend(Pid) when is_pid(Pid) ->
    _ = erlang:suspend_process(Pid),
    wait_suspended(Pid, 200),
    nil;
suspend(_) ->
    nil.

wait_suspended(_Pid, 0) ->
    ok;
wait_suspended(Pid, Retries) ->
    case erlang:process_info(Pid, status) of
        {status, suspended} ->
            ok;
        _ ->
            timer:sleep(1),
            wait_suspended(Pid, Retries - 1)
    end.

resume(Pid) when is_pid(Pid) ->
    _ = erlang:resume_process(Pid),
    nil;
resume(_) ->
    nil.
