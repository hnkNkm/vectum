-module(process_ffi).
-export([links/1, message_queue_len/1]).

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
