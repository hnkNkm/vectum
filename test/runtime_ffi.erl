-module(runtime_ffi).
-export([send_raw/2]).

%% Test-only helper: send an arbitrary term through a Gleam process Subject,
%% bypassing the type system, to simulate a malformed reply from a fake actor.
send_raw(Subject, Message) ->
    case Subject of
        {subject, Pid, Tag} ->
            Pid ! {Tag, Message},
            nil;
        {named_subject, Name} ->
            Name ! {Name, Message},
            nil;
        _ ->
            erlang:error(badarg)
    end.
