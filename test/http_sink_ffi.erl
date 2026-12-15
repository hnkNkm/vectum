-module(http_sink_ffi).
-export([start/0, stop/1, requests/1, clear_requests/1, request_count/1]).

%% Minimal local HTTP sink for end-to-end tests. Binds 127.0.0.1:0, records
%% {Path, Body} for each POST and answers 200 with Connection: close.

-define(TAB, http_sink_ffi_servers).

start() ->
    ensure_table(),
    Self = self(),
    Pid = spawn(fun() -> server_init(Self) end),
    receive
        {http_sink_ready, Pid, Port} ->
            true = ets:insert(?TAB, {Port, Pid}),
            Port
    after 5000 ->
            exit(http_sink_start_timeout)
    end.

stop(Port) when is_integer(Port) ->
    case ets:lookup(?TAB, Port) of
        [{Port, Pid}] ->
            ets:delete(?TAB, Port),
            _ = call_pid(Pid, stop),
            ok;
        [] ->
            ok
    end.

requests(Port) ->
    call(Port, requests).

clear_requests(Port) ->
    call(Port, clear_requests).

request_count(Port) ->
    call(Port, request_count).

ensure_table() ->
    case ets:info(?TAB) of
        undefined ->
            _ = ets:new(?TAB, [named_table, public, set]),
            ok;
        _ ->
            ok
    end.

call(Port, Query) ->
    case ets:lookup(?TAB, Port) of
        [{Port, Pid}] ->
            call_pid(Pid, Query);
        [] ->
            not_running
    end.

call_pid(Pid, Query) ->
    Ref = make_ref(),
    Pid ! {call, self(), Ref, Query},
    receive
        {Ref, Reply} -> Reply
    after 2000 ->
            timeout
    end.

server_init(Starter) ->
    process_flag(trap_exit, true),
    {ok, Listen} = gen_tcp:listen(
        0,
        [binary, {active, false}, {reuseaddr, true}, {ip, {127, 0, 0, 1}}]
    ),
    {ok, Port} = inet:port(Listen),
    Main = self(),
    Acceptor = spawn_link(fun() -> accept_loop(Listen, Main) end),
    Starter ! {http_sink_ready, Main, Port},
    loop(#{
        listen => Listen,
        acceptor => Acceptor,
        conns => #{},
        requests => []
    }).

accept_loop(Listen, Main) ->
    case gen_tcp:accept(Listen) of
        {ok, Sock} ->
            ConnPid = spawn(fun() ->
                receive
                    {go, OwnedSock} -> conn_loop(OwnedSock, Main)
                end
            end),
            case gen_tcp:controlling_process(Sock, ConnPid) of
                ok ->
                    ConnPid ! {go, Sock},
                    Main ! {new_conn, ConnPid};
                {error, _} ->
                    exit(ConnPid, kill),
                    _ = gen_tcp:close(Sock)
            end,
            accept_loop(Listen, Main);
        {error, _} ->
            ok
    end.

loop(State) ->
    receive
        {new_conn, ConnPid} ->
            _ = erlang:monitor(process, ConnPid),
            loop(State#{
                conns => maps:put(ConnPid, true, maps:get(conns, State))
            });
        {request, Path, Body} ->
            loop(State#{
                requests => [{Path, Body} | maps:get(requests, State)]
            });
        {conn_closed, ConnPid} ->
            loop(State#{
                conns => maps:remove(ConnPid, maps:get(conns, State))
            });
        {'DOWN', _Ref, process, ConnPid, _Reason} ->
            loop(State#{
                conns => maps:remove(ConnPid, maps:get(conns, State))
            });
        {'EXIT', _Pid, _Reason} ->
            loop(State);
        {call, From, Ref, Query} ->
            {Reply, Next} = handle_call(Query, State),
            From ! {Ref, Reply},
            case Next of
                stop -> ok;
                NewState -> loop(NewState)
            end;
        _Other ->
            loop(State)
    end.

handle_call(requests, State) ->
    {lists:reverse(maps:get(requests, State)), State};
handle_call(request_count, State) ->
    {length(maps:get(requests, State)), State};
handle_call(clear_requests, State) ->
    {ok, State#{requests => []}};
handle_call(stop, State) ->
    _ = gen_tcp:close(maps:get(listen, State)),
    _ = exit(maps:get(acceptor, State), kill),
    maps:foreach(fun(Pid, _) -> exit(Pid, kill) end, maps:get(conns, State)),
    {ok, stop};
handle_call(_Unknown, State) ->
    {{error, unknown}, State}.

conn_loop(Sock, Main) ->
    case read_request(Sock, <<>>) of
        {ok, Head, Body} ->
            Path = request_path(Head),
            Main ! {request, Path, Body},
            _ = gen_tcp:send(
                Sock,
                <<"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n"
                  "Connection: close\r\n\r\n">>
            ),
            _ = gen_tcp:close(Sock),
            Main ! {conn_closed, self()},
            ok;
        _ ->
            _ = gen_tcp:close(Sock),
            Main ! {conn_closed, self()},
            ok
    end.

read_request(Sock, Acc) ->
    case binary:match(Acc, <<"\r\n\r\n">>) of
        nomatch ->
            case gen_tcp:recv(Sock, 0, 3000) of
                {ok, Data} -> read_request(Sock, <<Acc/binary, Data/binary>>);
                {error, _} -> error
            end;
        {Pos, 4} ->
            Head = binary:part(Acc, 0, Pos),
            Rest = binary:part(Acc, Pos + 4, byte_size(Acc) - Pos - 4),
            Length = content_length(Head),
            read_body(Sock, Head, Rest, Length)
    end.

read_body(_Sock, Head, Body, Length) when byte_size(Body) >= Length ->
    {ok, Head, binary:part(Body, 0, Length)};
read_body(Sock, Head, Body, Length) ->
    case gen_tcp:recv(Sock, 0, 3000) of
        {ok, Data} -> read_body(Sock, Head, <<Body/binary, Data/binary>>, Length);
        {error, _} -> error
    end.

request_path(Head) ->
    case binary:split(Head, <<"\r\n">>) of
        [FirstLine | _] ->
            case binary:split(FirstLine, <<" ">>, [global]) of
                [_Method, Path | _] -> Path;
                _ -> <<>>
            end;
        _ ->
            <<>>
    end.

content_length(Head) ->
    Lines = binary:split(Head, <<"\r\n">>, [global]),
    content_length_lines(Lines, 0).

content_length_lines([], Acc) ->
    Acc;
content_length_lines([Line | Rest], Acc) ->
    case binary:split(Line, <<":">>) of
        [Name, Value] ->
            case string:lowercase(Name) of
                <<"content-length">> ->
                    case catch binary_to_integer(string:trim(Value)) of
                        Len when is_integer(Len), Len >= 0 -> Len;
                        _ -> content_length_lines(Rest, Acc)
                    end;
                _ ->
                    content_length_lines(Rest, Acc)
            end;
        _ ->
            content_length_lines(Rest, Acc)
    end.
