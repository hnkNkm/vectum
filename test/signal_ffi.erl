-module(signal_ffi).
-export([
    send_sighup/0,
    notify_sigterm/0,
    notify_sighup/0,
    restore_default_handler/0,
    probe_signal/1
]).

%% SIGHUP を自分自身の OS プロセスへ送る。シグナルハンドラ導入後の
%% 実シグナル経路をテストするためのヘルパー。
send_sighup() ->
    OsPid = os:getpid(),
    _ = os:cmd("kill -HUP " ++ OsPid),
    nil.

%% OS シグナルを送らず erl_signal_server へ直接イベントを届ける。
%% sync_notify なのでハンドラの処理完了後に戻る。
notify_sigterm() ->
    ok = gen_event:sync_notify(erl_signal_server, sigterm),
    nil.

notify_sighup() ->
    ok = gen_event:sync_notify(erl_signal_server, sighup),
    nil.

%% テストで差し替えたシグナルハンドラを OTP 既定へ戻す。
restore_default_handler() ->
    _ = gen_event:delete_handler(erl_signal_server, vectum_signal_handler, []),
    _ = gen_event:delete_handler(erl_signal_server, erl_signal_handler, []),
    _ = gen_event:add_handler(erl_signal_server, erl_signal_handler, []),
    _ = catch os:set_signal(sighup, ignore),
    nil.

%% Spawn a separate BEAM that installs vectum_signal_handler, send SIGQUIT or
%% SIGUSR1 to it, and report {ExitStatus, CrashDumpExists, SloganFound}.
%% The child runs in a fresh temporary directory so crash dumps are removed and
%% never left in the repository.
probe_signal(Signal)
  when Signal =:= <<"sigquit">>; Signal =:= <<"sigusr1">> ->
    Ebin = filename:dirname(code:which(?MODULE)),
    Erl = os:find_executable("erl"),
    TmpBase = case os:getenv("TMPDIR") of
        false -> "/tmp";
        "" -> "/tmp";
        Dir -> Dir
    end,
    Unique = integer_to_list(erlang:unique_integer([positive])),
    WorkDir = filename:join(
        TmpBase,
        "vectum-signal-test-" ++ os:getpid() ++ "-" ++ Unique
    ),
    _ = file:make_dir(WorkDir),
    try
        run_probe_signal(Signal, Ebin, Erl, WorkDir)
    after
        _ = file:delete(filename:join(WorkDir, "erl_crash.dump")),
        _ = file:del_dir(WorkDir)
    end;
probe_signal(_) ->
    {error, <<"unsupported signal">>}.

run_probe_signal(Signal, Ebin, Erl, WorkDir) ->
    Eval = "_ = vectum_ffi:install_signal_handlers(fun() -> ok end, fun() -> ok end), "
           "io:format(\"READY ~s~n\", [os:getpid()]), "
           "receive after 15000 -> ok end.",
    Args = ["-noshell", "-pa", Ebin, "-eval", Eval],
    Port = open_port(
        {spawn_executable, Erl},
        [binary, exit_status, stderr_to_stdout, {args, Args}, {cd, WorkDir}]
    ),
    case wait_ready(Port, <<>>, now_ms() + 5000) of
        {ok, OsPid} ->
            SignalArg = case Signal of
                <<"sigquit">> -> "QUIT";
                <<"sigusr1">> -> "USR1"
            end,
            _ = os:cmd("kill -" ++ SignalArg ++ " " ++ OsPid),
            wait_exit(Port, OsPid, WorkDir, now_ms() + 5000);
        {error, Reason, Output} ->
            catch port_close(Port),
            {error, format_error(Reason, Output)}
    end.

wait_ready(Port, Buf, Deadline) ->
    Rem = Deadline - now_ms(),
    case Rem =< 0 of
        true ->
            {error, <<"timeout waiting for child READY">>, Buf};
        false ->
            receive
                {Port, {data, Chunk}} ->
                    Buf2 = <<Buf/binary, Chunk/binary>>,
                    case binary:split(Buf2, <<"\n">>) of
                        [Line, _Rest] ->
                            case Line of
                                <<"READY ", PidBin/binary>> ->
                                    PidStr = string:trim(binary_to_list(PidBin)),
                                    case is_digits(PidStr) of
                                        true -> {ok, PidStr};
                                        false -> {error, <<"invalid child pid">>, Buf2}
                                    end;
                                _ ->
                                    {error, <<"unexpected child output">>, Buf2}
                            end;
                        [_] ->
                            wait_ready(Port, Buf2, Deadline)
                    end;
                {Port, {exit_status, Status}} ->
                    {error, iolist_to_binary(io_lib:format("child exited ~p before READY", [Status])), Buf}
            after Rem ->
                {error, <<"timeout waiting for child READY">>, Buf}
            end
    end.

wait_exit(Port, OsPid, WorkDir, Deadline) ->
    Rem = Deadline - now_ms(),
    case Rem =< 0 of
        true ->
            timeout_exit(Port, OsPid);
        false ->
            receive
                {Port, {exit_status, Status}} ->
                    {DumpExists, SloganFound} = inspect_dump(WorkDir),
                    {ok, {Status, DumpExists, SloganFound}};
                {Port, {data, _Chunk}} ->
                    wait_exit(Port, OsPid, WorkDir, Deadline)
            after Rem ->
                timeout_exit(Port, OsPid)
            end
    end.

timeout_exit(Port, OsPid) ->
    _ = os:cmd("kill -KILL " ++ OsPid),
    catch port_close(Port),
    {error, <<"timeout waiting for child exit">>}.

inspect_dump(WorkDir) ->
    DumpPath = filename:join(WorkDir, "erl_crash.dump"),
    case file:read_file(DumpPath) of
        {ok, Bin} ->
            SloganFound = binary:match(Bin, <<"Slogan: Received SIGUSR1">>) =/= nomatch,
            {true, SloganFound};
        {error, _} ->
            {false, false}
    end.

format_error(Reason, Output) ->
    iolist_to_binary(io_lib:format("~s: ~s", [Reason, Output])).

is_digits([]) ->
    false;
is_digits(Str) when is_list(Str) ->
    lists:all(fun(C) -> C >= $0 andalso C =< $9 end, Str).

now_ms() ->
    erlang:monotonic_time(millisecond).
