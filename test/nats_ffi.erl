-module(nats_ffi).
-export([
    start/0,
    start_on/1,
    start_silent/0,
    start_no_read/0,
    start_no_read_active/0,
    start_auth_error/0,
    start_max_payload/1,
    start_no_pong/0,
    start_publish_error/0,
    start_ping_reply/1,
    start_ping_reply_parts/2,
    start_ping_reply_parts/3,
    start_permission_error/2,
    stop/1,
    publish/3,
    publish_with_reply/4,
    send_raw/2,
    send_ping/1,
    drop_connections/1,
    connections/1,
    active_connections/1,
    handshakes/1,
    connects/1,
    subscribes/1,
    published/1,
    clear_published/1,
    pongs/1,
    set_mode/2
]).

%% Self-contained fake Core NATS server for deterministic tests.
%%
%% - binds 127.0.0.1:0 (ephemeral port), sends INFO on accept
%% - handles CONNECT, SUB (with optional queue group), PING/PONG, PUB
%% - records CONNECT JSON / SUB lines / received PUBs per port in ETS
%% - tests can push MSG frames (with wildcard matching), raw bytes, PING,
%%   and drop all client connections to exercise reconnect/resubscribe.

-define(TAB, nats_ffi_servers).

start() ->
    start_with(0, normal).

start_on(Port) when is_integer(Port) ->
    start_with(Port, normal).

start_silent() ->
    start_with(0, silent).

start_no_read() ->
    start_with(0, no_read).

start_no_read_active() ->
    start_with(0, no_read_active).

start_auth_error() ->
    start_with(0, auth_error).

start_max_payload(Limit) when is_integer(Limit), Limit > 0 ->
    start_with(0, {max_payload, Limit}).

start_no_pong() ->
    start_with(0, no_pong).

start_publish_error() ->
    start_with(0, protocol_error).

start_ping_reply(Bin) when is_binary(Bin) ->
    start_with(0, {ping_reply, Bin}).

start_ping_reply_parts(First, Second)
  when is_binary(First), is_binary(Second) ->
    start_with(0, {ping_reply_parts, First, Second}).

start_ping_reply_parts(First, Second, Third)
  when is_binary(First), is_binary(Second), is_binary(Third) ->
    start_with(0, {ping_reply_parts, First, Second, Third}).

%% Deny PUBLISH on Subject with a subject-scoped permissions -ERR while
%% allowing other subjects. CloseAfter=true simulates a server that closes
%% the connection after sending the error (before any PONG).
start_permission_error(Subject, CloseAfter)
  when is_binary(Subject), is_boolean(CloseAfter) ->
    start_with(0, {permission_error, Subject, CloseAfter}).

start_with(ListenPort, Mode) ->
    ensure_table(),
    Self = self(),
    Pid = spawn(fun() -> server_init(Self, ListenPort, Mode) end),
    receive
        {nats_server_ready, Pid, Port} ->
            true = ets:insert(?TAB, {Port, Pid}),
            Port
    after 5000 ->
            exit(nats_server_start_timeout)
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

publish(Port, Subject, Payload) ->
    publish_with_reply(Port, Subject, <<>>, Payload).

publish_with_reply(Port, Subject, Reply, Payload) ->
    call(Port, {publish, Subject, Reply, Payload}).

send_raw(Port, Bin) ->
    call(Port, {send_raw, Bin}).

send_ping(Port) ->
    call(Port, send_ping).

drop_connections(Port) ->
    call(Port, drop_connections).

connections(Port) ->
    call(Port, connections).

active_connections(Port) ->
    call(Port, active_connections).

handshakes(Port) ->
    call(Port, handshakes).

connects(Port) ->
    call(Port, connects).

subscribes(Port) ->
    call(Port, subscribes).

published(Port) ->
    call(Port, published).

clear_published(Port) ->
    call(Port, clear_published).

pongs(Port) ->
    call(Port, pongs).

%% Test-only: switch the mode of already-connected client connections
%% (e.g. normal -> no_pong after the handshake PONG so the next publish
%% barrier PING is ignored).
set_mode(Port, Mode) when is_binary(Mode) ->
    call(Port, {set_mode, binary_to_existing_atom(Mode, utf8)});
set_mode(Port, Mode) when is_atom(Mode) ->
    call(Port, {set_mode, Mode}).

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

server_init(Starter, ListenPort, Mode) ->
    process_flag(trap_exit, true),
    {ok, Listen} = gen_tcp:listen(
        ListenPort,
        [binary, {active, false}, {reuseaddr, true}, {ip, {127, 0, 0, 1}}]
    ),
    {ok, Port} = inet:port(Listen),
    Main = self(),
    Acceptor = spawn_link(fun() -> accept_loop(Listen, Main, Mode) end),
    Starter ! {nats_server_ready, Main, Port},
    server_loop(#{
        listen => Listen,
        acceptor => Acceptor,
        conns => #{},
        accepted => 0,
        handshakes => 0,
        connects => [],
        subscribes => [],
        published => [],
        pongs => 0,
        mode => Mode
    }).

accept_loop(Listen, Main, Mode) ->
    case gen_tcp:accept(Listen) of
        {ok, Sock} ->
            ConnPid = spawn(fun() ->
                receive
                    {go, OwnedSock} -> conn_entry(Mode, OwnedSock, Main)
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
            accept_loop(Listen, Main, Mode);
        {error, _} ->
            ok
    end.

conn_entry(silent, Sock, Main) ->
    conn_silent(Sock, Main);
conn_entry(no_read, Sock, Main) ->
    _ = gen_tcp:send(Sock, info_frame({max_payload, 104_857_600})),
    conn_no_read_loop(Sock, Main);
conn_entry(no_read_active, Sock, Main) ->
    _ = gen_tcp:send(Sock, info_frame({max_payload, 104_857_600})),
    _ = inet:setopts(Sock, [{active, once}]),
    conn_no_read_handshake(Sock, Main, <<>>);
conn_entry(auth_error, Sock, Main) ->
    conn_auth_error(Sock, Main);
conn_entry(Mode, Sock, Main) ->
    conn_init(Sock, Main, Mode).

server_loop(State) ->
    receive
        {new_conn, ConnPid} ->
            _ = erlang:monitor(process, ConnPid),
            Conns = maps:put(ConnPid, true, maps:get(conns, State)),
            server_loop(State#{
                conns => Conns,
                accepted => maps:get(accepted, State) + 1
            });
        {handshake_done, _ConnPid} ->
            server_loop(State#{
                handshakes => maps:get(handshakes, State) + 1
            });
        {connect_json, _ConnPid, Json} ->
            server_loop(State#{
                connects => [Json | maps:get(connects, State)]
            });
        {subscribe_line, _ConnPid, Line} ->
            server_loop(State#{
                subscribes => [Line | maps:get(subscribes, State)]
            });
        {published, _ConnPid, Subject, Payload} ->
            server_loop(State#{
                published => [{Subject, Payload} | maps:get(published, State)]
            });
        {pong, _ConnPid} ->
            server_loop(State#{pongs => maps:get(pongs, State) + 1});
        {conn_closed, ConnPid} ->
            Conns = maps:remove(ConnPid, maps:get(conns, State)),
            server_loop(State#{conns => Conns});
        {'DOWN', _Ref, process, ConnPid, _Reason} ->
            Conns = maps:remove(ConnPid, maps:get(conns, State)),
            server_loop(State#{conns => Conns});
        {'EXIT', _Pid, _Reason} ->
            server_loop(State);
        {call, From, Ref, Query} ->
            {Reply, Next} = handle_call(Query, State),
            From ! {Ref, Reply},
            case Next of
                stop -> ok;
                NewState -> server_loop(NewState)
            end;
        _Other ->
            server_loop(State)
    end.

handle_call(connections, State) ->
    {maps:get(accepted, State), State};
handle_call(active_connections, State) ->
    {maps:size(maps:get(conns, State)), State};
handle_call(handshakes, State) ->
    {maps:get(handshakes, State), State};
handle_call(connects, State) ->
    {lists:reverse(maps:get(connects, State)), State};
handle_call(subscribes, State) ->
    {lists:reverse(maps:get(subscribes, State)), State};
handle_call(published, State) ->
    {lists:reverse(maps:get(published, State)), State};
handle_call(clear_published, State) ->
    {ok, State#{published => []}};
handle_call(pongs, State) ->
    {maps:get(pongs, State), State};
handle_call({set_mode, Mode}, State) ->
    broadcast(State, {set_mode, Mode}),
    {ok, State#{mode => Mode}};
handle_call({publish, Subject, Reply, Payload}, State) ->
    broadcast(State, {deliver, Subject, Reply, Payload}),
    {ok, State};
handle_call({send_raw, Bin}, State) ->
    broadcast(State, {raw, Bin}),
    {ok, State};
handle_call(send_ping, State) ->
    broadcast(State, {ping}),
    {ok, State};
handle_call(drop_connections, State) ->
    broadcast(State, drop),
    {ok, State};
handle_call(stop, State) ->
    _ = gen_tcp:close(maps:get(listen, State)),
    _ = exit(maps:get(acceptor, State), kill),
    maps:foreach(fun(Pid, _) -> exit(Pid, kill) end, maps:get(conns, State)),
    {ok, stop};
handle_call(_Unknown, State) ->
    {{error, unknown}, State}.

broadcast(State, Message) ->
    maps:foreach(fun(Pid, _) -> Pid ! Message end, maps:get(conns, State)).

info_frame({max_payload, Limit}) ->
    iolist_to_binary([
        <<"INFO {\"server_id\":\"fake\",\"version\":\"0.1.0\","
          "\"proto\":1,\"max_payload\":">>,
        integer_to_binary(Limit),
        <<"}\r\n">>
    ]);
info_frame(_Mode) ->
    <<"INFO {\"server_id\":\"fake\",\"version\":\"0.1.0\","
      "\"proto\":1,\"max_payload\":1048576}\r\n">>.

conn_init(Sock, Main, Mode) ->
    _ = gen_tcp:send(Sock, info_frame(Mode)),
    _ = inet:setopts(Sock, [{active, once}]),
    conn_loop(Sock, Main, <<>>, undefined, [], Mode).

conn_no_read_loop(Sock, Main) ->
    receive
        drop ->
            _ = gen_tcp:close(Sock),
            Main ! {conn_closed, self()},
            ok;
        {tcp_closed, Sock} ->
            Main ! {conn_closed, self()},
            ok;
        {tcp_error, Sock, _} ->
            Main ! {conn_closed, self()},
            ok;
        _ ->
            conn_no_read_loop(Sock, Main)
    after 30_000 ->
        _ = gen_tcp:close(Sock),
        Main ! {conn_closed, self()},
        ok
    end.

%% Complete the NATS CONNECT+PING handshake (reply PONG), then stop reading
%% so a later large publish blocks the client's send path.
conn_no_read_handshake(Sock, Main, Buf) ->
    receive
        {tcp, Sock, Data} ->
            Buf2 = <<Buf/binary, Data/binary>>,
            case binary:match(Buf2, <<"\r\nPING\r\n">>) of
                nomatch ->
                    case Buf2 of
                        <<"PING\r\n", _/binary>> ->
                            conn_no_read_active_ready(Sock, Main);
                        _ ->
                            _ = inet:setopts(Sock, [{active, once}]),
                            conn_no_read_handshake(Sock, Main, Buf2)
                    end;
                _ ->
                    conn_no_read_active_ready(Sock, Main)
            end;
        {tcp_closed, Sock} ->
            Main ! {conn_closed, self()},
            ok;
        {tcp_error, Sock, _} ->
            Main ! {conn_closed, self()},
            ok
    end.

conn_no_read_active_ready(Sock, Main) ->
    _ = gen_tcp:send(Sock, <<"PONG\r\n">>),
    Main ! {handshake_done, self()},
    conn_no_read_loop(Sock, Main).

conn_silent(Sock, Main) ->
    receive
        {tcp_closed, Sock} ->
            Main ! {conn_closed, self()},
            ok;
        {tcp_error, Sock, _} ->
            Main ! {conn_closed, self()},
            ok;
        _ ->
            conn_silent(Sock, Main)
    end.

conn_auth_error(Sock, Main) ->
    _ = gen_tcp:send(Sock, info_frame(auth_error)),
    _ = gen_tcp:recv(Sock, 0, 3000),
    _ = gen_tcp:send(Sock, <<"-ERR 'Authorization Violation'\r\n">>),
    timer:sleep(100),
    _ = gen_tcp:close(Sock),
    Main ! {conn_closed, self()},
    ok.

conn_loop(Sock, Main, Buf, Pending, Subs, Mode) ->
    receive
        {tcp, Sock, Data} ->
            {Buf2, Pending2, Subs2} = parse_client(
                Sock, Main, <<Buf/binary, Data/binary>>, Pending, Subs, Mode
            ),
            _ = inet:setopts(Sock, [{active, once}]),
            conn_loop(Sock, Main, Buf2, Pending2, Subs2, Mode);
        {deliver, Subject, Reply, Payload} ->
            send_msgs(Sock, Subs, Subject, Reply, Payload),
            conn_loop(Sock, Main, Buf, Pending, Subs, Mode);
        {raw, Bin} ->
            _ = gen_tcp:send(Sock, Bin),
            conn_loop(Sock, Main, Buf, Pending, Subs, Mode);
        {ping} ->
            _ = gen_tcp:send(Sock, <<"PING\r\n">>),
            conn_loop(Sock, Main, Buf, Pending, Subs, Mode);
        drop ->
            _ = gen_tcp:close(Sock),
            Main ! {conn_closed, self()},
            ok;
        {set_mode, NewMode} ->
            conn_loop(Sock, Main, Buf, Pending, Subs, NewMode);
        {tcp_closed, Sock} ->
            Main ! {conn_closed, self()},
            ok;
        {tcp_error, Sock, _} ->
            Main ! {conn_closed, self()},
            ok
    end.

parse_client(Sock, Main, Buf, {Subject, Size} = Pending, Subs, Mode) ->
    case byte_size(Buf) >= Size + 2 of
        true ->
            <<Payload:Size/binary, _CRLF:2/binary, Rest/binary>> = Buf,
            Main ! {published, self(), Subject, Payload},
            parse_client(Sock, Main, Rest, undefined, Subs, Mode);
        false ->
            {Buf, Pending, Subs}
    end;
parse_client(Sock, Main, Buf, undefined, Subs, Mode) ->
    case binary:match(Buf, <<"\r\n">>) of
        nomatch ->
            {Buf, undefined, Subs};
        {Pos, 2} ->
            Line = binary:part(Buf, 0, Pos),
            Rest = binary:part(Buf, Pos + 2, byte_size(Buf) - Pos - 2),
            case Line of
                <<"CONNECT ", Json/binary>> ->
                    Main ! {connect_json, self(), Json},
                    parse_client(Sock, Main, Rest, undefined, Subs, Mode);
                <<"SUB ", SubRest/binary>> ->
                    Main ! {subscribe_line, self(), Line},
                    parse_client(
                        Sock, Main, Rest, undefined, add_sub(SubRest, Subs),
                        Mode
                    );
                <<"UNSUB ", _/binary>> ->
                    parse_client(Sock, Main, Rest, undefined, Subs, Mode);
                <<"PING">> ->
                    handle_client_ping(Sock, Mode),
                    parse_client(Sock, Main, Rest, undefined, Subs, Mode);
                <<"PONG">> ->
                    Main ! {pong, self()},
                    parse_client(Sock, Main, Rest, undefined, Subs, Mode);
                <<"PUB ", PubRest/binary>> ->
                    case binary:split(PubRest, <<" ">>, [global]) of
                        [Subject, SizeBin] ->
                            start_pub(
                                Sock, Main, Subject, SizeBin, Rest, Subs, Mode
                            );
                        [Subject, _Reply, SizeBin] ->
                            start_pub(
                                Sock, Main, Subject, SizeBin, Rest, Subs, Mode
                            );
                        _ ->
                            parse_client(
                                Sock, Main, Rest, undefined, Subs, Mode
                            )
                    end;
                <<>> ->
                    parse_client(Sock, Main, Rest, undefined, Subs, Mode);
                _ ->
                    parse_client(Sock, Main, Rest, undefined, Subs, Mode)
            end
    end.

handle_client_ping(Sock, no_pong) ->
    _ = Sock,
    ok;
handle_client_ping(Sock, protocol_error) ->
    _ = gen_tcp:send(
        Sock, <<"-ERR 'Unknown Protocol Operation'\r\n">>
    ),
    ok;
handle_client_ping(Sock, {ping_reply, Bin}) ->
    _ = gen_tcp:send(Sock, Bin),
    ok;
handle_client_ping(Sock, {ping_reply_parts, First, Second}) ->
    _ = gen_tcp:send(Sock, First),
    timer:sleep(60),
    _ = gen_tcp:send(Sock, Second),
    ok;
handle_client_ping(Sock, {ping_reply_parts, First, Second, Third}) ->
    _ = gen_tcp:send(Sock, First),
    timer:sleep(60),
    _ = gen_tcp:send(Sock, Second),
    timer:sleep(60),
    _ = gen_tcp:send(Sock, Third),
    ok;
handle_client_ping(Sock, _Mode) ->
    _ = gen_tcp:send(Sock, <<"PONG\r\n">>),
    ok.

start_pub(Sock, Main, Subject, SizeBin, Rest, Subs, Mode) ->
    case catch binary_to_integer(SizeBin) of
        Size when is_integer(Size), Size >= 0 ->
            case byte_size(Rest) >= Size + 2 of
                true ->
                    <<Payload:Size/binary, _CRLF:2/binary, Tail/binary>> = Rest,
                    case Mode of
                        {permission_error, Denied, CloseAfter}
                            when Subject =:= Denied ->
                            ErrLine = iolist_to_binary([
                                <<"-ERR 'Permissions Violation for Publish to \"">>,
                                Subject,
                                <<"\"'\r\n">>
                            ]),
                            _ = gen_tcp:send(Sock, ErrLine),
                            case CloseAfter of
                                true ->
                                    Main ! {conn_closed, self()},
                                    _ = gen_tcp:close(Sock),
                                    exit(normal);
                                false ->
                                    parse_client(Sock, Main, Tail, undefined,
                                                 Subs, Mode)
                            end;
                        _ ->
                            Main ! {published, self(), Subject, Payload},
                            parse_client(Sock, Main, Tail, undefined, Subs, Mode)
                    end;
                false ->
                    {Rest, {Subject, Size}, Subs}
            end;
        _ ->
            parse_client(Sock, Main, Rest, undefined, Subs, Mode)
    end.

add_sub(RestLine, Subs) ->
    case binary:split(RestLine, <<" ">>, [global]) of
        [Subject, Sid] ->
            [{Subject, <<>>, Sid} | Subs];
        [Subject, Queue, Sid] ->
            [{Subject, Queue, Sid} | Subs];
        _ ->
            Subs
    end.

send_msgs(Sock, Subs, Subject, Reply, Payload) ->
    lists:foreach(
        fun({Pattern, _Queue, Sid}) ->
            case subject_matches(Pattern, Subject) of
                true ->
                    SizeBin = integer_to_binary(byte_size(Payload)),
                    Frame = case Reply of
                        <<>> ->
                            [<<"MSG ">>, Subject, <<" ">>, Sid, <<" ">>,
                             SizeBin, <<"\r\n">>, Payload, <<"\r\n">>];
                        _ ->
                            [<<"MSG ">>, Subject, <<" ">>, Sid, <<" ">>,
                             Reply, <<" ">>, SizeBin, <<"\r\n">>,
                             Payload, <<"\r\n">>]
                    end,
                    _ = gen_tcp:send(Sock, iolist_to_binary(Frame)),
                    ok;
                false ->
                    ok
            end
        end,
        Subs
    ).

subject_matches(Pattern, Subject) ->
    P = binary:split(Pattern, <<".">>, [global]),
    S = binary:split(Subject, <<".">>, [global]),
    match_tokens(P, S).

match_tokens([], []) ->
    true;
match_tokens([<<"*">> | Ps], [_ | Ss]) ->
    match_tokens(Ps, Ss);
match_tokens([<<">">>], [_ | _]) ->
    true;
match_tokens([Token | Ps], [Token | Ss]) ->
    match_tokens(Ps, Ss);
match_tokens(_, _) ->
    false.
