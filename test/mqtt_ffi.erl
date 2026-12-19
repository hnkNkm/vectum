-module(mqtt_ffi).
-export([
    start/0,
    start_on/1,
    start_auth_error/0,
    start_silent/0,
    start_no_read/0,
    start_no_puback/0,
    start_connack_code/1,
    start_publish_before_suback/3,
    start_publish_before_suback_frames/1,
    stop/1,
    publish_qos/5,
    publish_fragmented/6,
    publish_coalesced/7,
    send_raw/2,
    drop_connections/1,
    connections/1,
    active_connections/1,
    handshakes/1,
    connects/1,
    subscribes/1,
    published/1,
    clear_published/1,
    pubacks/1,
    clear_pubacks/1,
    pingreqs/1,
    send_puback/2
]).

%% Self-contained fake MQTT 3.1.1 broker for deterministic tests.
%%
%% - binds 127.0.0.1:0 (ephemeral port) or a requested port
%% - modes: normal, auth_error (CONNACK code 5), silent (no CONNACK),
%%   no_puback (CONNACK/SUBACK ok, ignores PUBACK/PINGRESP)
%% - parses CONNECT / SUBSCRIBE / PUBLISH / PUBACK / PINGREQ / DISCONNECT
%% - records connect credentials/fields, subscriptions, client publishes,
%%   client PUBACKs and PINGREQ count
%% - tests can push QoS 0/1 PUBLISH frames (with MQTT wildcard matching),
%%   fragmented/coalesced frames, raw bytes, and drop connections.

-define(TAB, mqtt_ffi_servers).
-define(MAX_TOPIC, 65535).

start() ->
    start_with(0, normal).

start_on(Port) when is_integer(Port) ->
    start_with(Port, normal).

start_auth_error() ->
    start_with(0, auth_error).

start_silent() ->
    start_with(0, silent).

start_no_read() ->
    start_with(0, no_read).

start_no_puback() ->
    start_with(0, no_puback).

start_connack_code(Code) when is_integer(Code), Code >= 0, Code =< 255 ->
    start_with(0, {connack_code, Code}).

start_publish_before_suback(Topic, Payload, Qos)
  when is_binary(Topic), is_binary(Payload), is_integer(Qos) ->
    start_publish_before_suback_frames([{Topic, Payload, Qos}]).

start_publish_before_suback_frames(Frames) when is_list(Frames) ->
    start_with(0, {pre_suback_publishes, Frames}).

pre_suback_frames(Frames) ->
    {_, Reversed} = lists:foldl(
        fun({Topic, Payload, Qos}, {Id, Acc}) ->
            PacketId = case Qos > 0 of
                true -> Id;
                false -> 0
            end,
            Frame = encode_publish(Topic, Payload, Qos, false, PacketId),
            {next_pre_suback_id(Id), [Frame | Acc]}
        end,
        {1, []},
        Frames
    ),
    lists:reverse(Reversed).

next_pre_suback_id(65535) -> 1;
next_pre_suback_id(Id) -> Id + 1.

start_with(ListenPort, Mode) ->
    ensure_table(),
    Self = self(),
    Pid = spawn(fun() -> server_init(Self, ListenPort, Mode) end),
    receive
        {mqtt_server_ready, Pid, Port} ->
            true = ets:insert(?TAB, {Port, Pid}),
            Port
    after 5000 ->
            exit(mqtt_server_start_timeout)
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

publish_qos(Port, Topic, Payload, Qos, Retain) ->
    call(Port, {publish_qos, Topic, Payload, Qos, Retain}).

publish_fragmented(Port, Topic, Payload, Qos, Retain, SplitAt) ->
    call(Port, {publish_fragmented, Topic, Payload, Qos, Retain, SplitAt}).

publish_coalesced(Port, Topic1, Payload1, Topic2, Payload2, Qos, Retain) ->
    call(Port, {publish_coalesced, Topic1, Payload1, Topic2, Payload2,
                Qos, Retain}).

send_raw(Port, Bin) ->
    call(Port, {send_raw, Bin}).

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

pubacks(Port) ->
    call(Port, pubacks).

clear_pubacks(Port) ->
    call(Port, clear_pubacks).

pingreqs(Port) ->
    call(Port, pingreqs).

%% Test-only: inject a raw PUBACK for a client QoS1 packet id (used with
%% no_puback mode to control ack ordering deterministically).
send_puback(Port, PacketId) when is_integer(PacketId), PacketId >= 0, PacketId =< 65535 ->
    call(Port, {send_raw, <<16#40, 2, PacketId:16/big>>}).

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
    Starter ! {mqtt_server_ready, Main, Port},
    server_loop(#{
        listen => Listen,
        acceptor => Acceptor,
        conns => #{},
        accepted => 0,
        handshakes => 0,
        connects => [],
        subscribes => [],
        published => [],
        pubacks => [],
        pingreqs => 0,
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
        {connect, _ConnPid, Info} ->
            server_loop(State#{
                connects => [Info | maps:get(connects, State)]
            });
        {subscribe, _ConnPid, Info} ->
            server_loop(State#{
                subscribes => [Info | maps:get(subscribes, State)]
            });
        {publish, _ConnPid, Info} ->
            server_loop(State#{
                published => [Info | maps:get(published, State)]
            });
        {puback, _ConnPid, PacketId} ->
            server_loop(State#{
                pubacks => [PacketId | maps:get(pubacks, State)]
            });
        {pingreq, _ConnPid} ->
            server_loop(State#{
                pingreqs => maps:get(pingreqs, State) + 1
            });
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
handle_call(pubacks, State) ->
    {lists:reverse(maps:get(pubacks, State)), State};
handle_call(clear_pubacks, State) ->
    {ok, State#{pubacks => []}};
handle_call(pingreqs, State) ->
    {maps:get(pingreqs, State), State};
handle_call({publish_qos, Topic, Payload, Qos, Retain}, State) ->
    broadcast(State, {deliver, Topic, Payload, Qos, Retain}),
    {ok, State};
handle_call({publish_fragmented, Topic, Payload, Qos, Retain, SplitAt}, State) ->
    broadcast(State, {deliver_fragmented, Topic, Payload, Qos, Retain, SplitAt}),
    {ok, State};
handle_call({publish_coalesced, Topic1, Payload1, Topic2, Payload2, Qos, Retain},
            State) ->
    broadcast(State, {deliver_coalesced, Topic1, Payload1, Topic2, Payload2,
                      Qos, Retain}),
    {ok, State};
handle_call({send_raw, Bin}, State) ->
    broadcast(State, {raw, Bin}),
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

%% ------------------------------------------------------------------
%% Per-connection process
%% ------------------------------------------------------------------

conn_entry(no_read, Sock, Main) ->
    %% Complete CONNECT/CONNACK, then stop reading so a large PUBLISH
    %% eventually blocks the client's socket send buffer.
    _ = inet:setopts(Sock, [{active, once}]),
    conn_no_read_connect(Sock, Main, <<>>);
conn_entry(Mode, Sock, Main) ->
    conn_init(Sock, Main, Mode).

conn_no_read_connect(Sock, Main, Buf) ->
    receive
        {tcp, Sock, Data} ->
            Buf2 = <<Buf/binary, Data/binary>>,
            case parse_frame(Buf2) of
                more ->
                    _ = inet:setopts(Sock, [{active, once}]),
                    conn_no_read_connect(Sock, Main, Buf2);
                {ok, First, Body, _Rest} ->
                    case First bsr 4 of
                        1 ->
                            handle_connect(
                                Body, First band 15, Sock, Main, normal, #{}
                            ),
                            Main ! {handshake_done, self()},
                            conn_no_read_stall(Sock, Main);
                        _ ->
                            _ = inet:setopts(Sock, [{active, once}]),
                            conn_no_read_connect(Sock, Main, <<>>)
                    end;
                {error, _} ->
                    conn_no_read_stall(Sock, Main)
            end;
        {tcp_closed, Sock} ->
            Main ! {conn_closed, self()},
            ok;
        {tcp_error, Sock, _} ->
            Main ! {conn_closed, self()},
            ok
    end.

conn_no_read_stall(Sock, Main) ->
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
            conn_no_read_stall(Sock, Main)
    after 30_000 ->
        _ = gen_tcp:close(Sock),
        Main ! {conn_closed, self()},
        ok
    end.

conn_init(Sock, Main, Mode) ->
    _ = inet:setopts(Sock, [{active, once}]),
    conn_loop(#{
        sock => Sock,
        main => Main,
        mode => Mode,
        buf => <<>>,
        subs => [],
        next_id => 1
    }).

conn_loop(St) ->
    Sock = maps:get(sock, St),
    Main = maps:get(main, St),
    receive
        {tcp, Sock, Data} ->
            St2 = handle_client_data(St#{buf => <<(maps:get(buf, St))/binary,
                                                 Data/binary>>}),
            _ = inet:setopts(Sock, [{active, once}]),
            conn_loop(St2);
        {deliver, Topic, Payload, Qos, Retain} ->
            St2 = deliver(St, Topic, Payload, Qos, Retain),
            conn_loop(St2);
        {deliver_fragmented, Topic, Payload, Qos, Retain, SplitAt} ->
            St2 = deliver_fragmented(St, Topic, Payload, Qos, Retain, SplitAt),
            conn_loop(St2);
        {deliver_coalesced, Topic1, Payload1, Topic2, Payload2, Qos, Retain} ->
            St2 = deliver_coalesced(St, Topic1, Payload1, Topic2, Payload2,
                                    Qos, Retain),
            conn_loop(St2);
        {raw, Bin} ->
            _ = gen_tcp:send(Sock, Bin),
            conn_loop(St);
        drop ->
            _ = gen_tcp:close(Sock),
            Main ! {conn_closed, self()},
            ok;
        {tcp_closed, Sock} ->
            Main ! {conn_closed, self()},
            ok;
        {tcp_error, Sock, _} ->
            Main ! {conn_closed, self()},
            ok
    end.

handle_client_data(St) ->
    case parse_frame(maps:get(buf, St)) of
        more ->
            St;
        {ok, First, Body, Rest} ->
            St2 = handle_client_packet(First, Body, St#{buf => Rest}),
            handle_client_data(St2);
        {error, _} ->
            St
    end.

parse_frame(<<First:8, Rest/binary>>) ->
    case decode_len(Rest, 1, 0, 0) of
        {ok, Len, AfterLen} ->
            case byte_size(AfterLen) >= Len of
                true ->
                    <<Body:Len/binary, Tail/binary>> = AfterLen,
                    {ok, First, Body, Tail};
                false ->
                    more
            end;
        more ->
            more;
        error ->
            {error, malformed}
    end;
parse_frame(_) ->
    more.

decode_len(_, _, _, 4) ->
    error;
decode_len(<<Byte, Rest/binary>>, Mult, Value, Count) ->
    Value2 = Value + (Byte band 127) * Mult,
    case Byte band 128 of
        0 -> {ok, Value2, Rest};
        _ -> decode_len(Rest, Mult * 128, Value2, Count + 1)
    end;
decode_len(<<>>, _, _, _) ->
    more.

handle_client_packet(First, Body, St) ->
    Type = First bsr 4,
    Flags = First band 15,
    Sock = maps:get(sock, St),
    Main = maps:get(main, St),
    Mode = maps:get(mode, St),
    case Type of
        1 -> % CONNECT
            handle_connect(Body, Flags, Sock, Main, Mode, St);
        8 -> % SUBSCRIBE
            handle_subscribe(Body, Flags, Sock, Main, Mode, St);
        3 -> % PUBLISH from client
            handle_client_publish(Flags, Body, Sock, Main, Mode, St);
        4 -> % PUBACK from client
            case Body of
                <<PacketId:16/big, _/binary>> ->
                    Main ! {puback, self(), PacketId};
                _ ->
                    ok
            end,
            St;
        12 -> % PINGREQ
            Main ! {pingreq, self()},
            case Mode of
                normal -> _ = gen_tcp:send(Sock, <<16#D0, 0>>);
                {pre_suback_publish, _, _, _} ->
                    _ = gen_tcp:send(Sock, <<16#D0, 0>>);
                _ -> ok
            end,
            St;
        14 -> % DISCONNECT
            St;
        _ ->
            St
    end.

handle_connect(Body, _Flags, Sock, Main, Mode, St) ->
    case Body of
        <<4:16/big, "MQTT", Level:8, Flags:8, Keepalive:16/big, Rest/binary>> ->
            CleanSession = (Flags band 2) =/= 0,
            UsernameFlag = (Flags band 16#80) =/= 0,
            PasswordFlag = (Flags band 16#40) =/= 0,
            case parse_utf8(Rest) of
                {ok, ClientId, Rest1} ->
                    {Username, Rest2} = case UsernameFlag of
                        true ->
                            case parse_utf8(Rest1) of
                                {ok, U, R} -> {U, R};
                                _ -> {<<>>, Rest1}
                            end;
                        false ->
                            {<<>>, Rest1}
                    end,
                    {Password, _Rest3} = case PasswordFlag of
                        true ->
                            case parse_utf8(Rest2) of
                                {ok, P, R2} -> {P, R2};
                                _ -> {<<>>, Rest2}
                            end;
                        false ->
                            {<<>>, Rest2}
                    end,
                    case Level of
                        4 ->
                            Main ! {connect, self(),
                                    {ClientId, Username, Password, Keepalive,
                                     CleanSession}},
                            case Mode of
                                normal ->
                                    _ = gen_tcp:send(Sock, <<16#20, 2, 0, 0>>);
                                no_puback ->
                                    _ = gen_tcp:send(Sock, <<16#20, 2, 0, 0>>);
                                auth_error ->
                                    _ = gen_tcp:send(Sock, <<16#20, 2, 0, 5>>);
                                {connack_code, ConnackCode} ->
                                    _ = gen_tcp:send(
                                        Sock,
                                        <<16#20, 2, 0, ConnackCode:8>>
                                    );
                                {pre_suback_publishes, PreFrames} ->
                                    _ = gen_tcp:send(Sock, <<16#20, 2, 0, 0>>),
                                    _ = gen_tcp:send(
                                        Sock,
                                        pre_suback_frames(PreFrames)
                                    );
                                silent ->
                                    ok
                            end;
                        _ ->
                            _ = gen_tcp:send(Sock, <<16#20, 2, 0, 1>>)
                    end;
                error ->
                    ok
            end;
        _ ->
            ok
    end,
    St.

handle_subscribe(Body, _Flags, Sock, Main, Mode, St) ->
    case Body of
        <<PacketId:16/big, Rest/binary>> ->
            case parse_utf8(Rest) of
                {ok, Topic, <<ReqQos:8, _/binary>>} ->
                    Main ! {subscribe, self(), {PacketId, Topic, ReqQos}},
                    Subs = [{Topic, ReqQos} | maps:get(subs, St)],
                    case Mode of
                        normal ->
                            _ = gen_tcp:send(Sock, <<16#90, 3, PacketId:16/big,
                                                    ReqQos:8>>);
                        no_puback ->
                            _ = gen_tcp:send(Sock, <<16#90, 3, PacketId:16/big,
                                                    ReqQos:8>>);
                        {pre_suback_publishes, _} ->
                            _ = gen_tcp:send(Sock, <<16#90, 3, PacketId:16/big,
                                                    ReqQos:8>>);
                        _ ->
                            ok
                    end,
                    St#{subs => Subs};
                _ ->
                    St
            end;
        _ ->
            St
    end.

handle_client_publish(Flags, Body, Sock, Main, Mode, St) ->
    Qos = (Flags bsr 1) band 3,
    Retain = (Flags band 1) =/= 0,
    case parse_utf8(Body) of
        {ok, Topic, Rest} ->
            {PacketId, Payload} = case Qos > 0 of
                true ->
                    case Rest of
                        <<Pid:16/big, Pay/binary>> -> {Pid, Pay};
                        _ -> {0, <<>>}
                    end;
                false ->
                    {0, Rest}
            end,
            Main ! {publish, self(),
                    {Topic, Payload, Qos, Retain, PacketId}},
            case {Qos, Mode} of
                {1, normal} ->
                    _ = gen_tcp:send(Sock, <<16#40, 2, PacketId:16/big>>);
                _ ->
                    ok
            end,
            _ = ?MAX_TOPIC,
            St;
        error ->
            St
    end.

%% ------------------------------------------------------------------
%% Broker -> client delivery helpers
%% ------------------------------------------------------------------

deliver(St, Topic, Payload, Qos, Retain) ->
    case make_delivery_frame(Topic, Payload, Qos, Retain, St) of
        none ->
            St;
        {Frame, St2} ->
            _ = gen_tcp:send(maps:get(sock, St2), Frame),
            St2
    end.

deliver_fragmented(St, Topic, Payload, Qos, Retain, SplitAt) ->
    case make_delivery_frame(Topic, Payload, Qos, Retain, St) of
        none ->
            St;
        {Frame, St2} ->
            Size = byte_size(Frame),
            Cut = min(max(SplitAt, 0), Size),
            <<First:Cut/binary, Second/binary>> = Frame,
            _ = gen_tcp:send(maps:get(sock, St2), First),
            timer:sleep(60),
            _ = gen_tcp:send(maps:get(sock, St2), Second),
            St2
    end.

deliver_coalesced(St, Topic1, Payload1, Topic2, Payload2, Qos, Retain) ->
    {Frame1, St1} = case make_delivery_frame(Topic1, Payload1, Qos, Retain, St) of
        none -> {<<>>, St};
        {F1, S1} -> {F1, S1}
    end,
    {Frame2, St2} = case make_delivery_frame(Topic2, Payload2, Qos, Retain, St1) of
        none -> {<<>>, St1};
        {F2, S2} -> {F2, S2}
    end,
    _ = gen_tcp:send(maps:get(sock, St2), <<Frame1/binary, Frame2/binary>>),
    St2.

make_delivery_frame(Topic, Payload, Qos, Retain, St) ->
    Subs = maps:get(subs, St),
    case find_matching_sub(Subs, Topic) of
        none ->
            none;
        {SubQos, _Filter} ->
            DeliveryQos = min(SubQos, Qos),
            NextId = maps:get(next_id, St),
            {PacketId, NextId2} = case DeliveryQos > 0 of
                true -> {NextId, wrap_id(NextId + 1)};
                false -> {0, NextId}
            end,
            Frame = encode_publish(Topic, Payload, DeliveryQos, Retain,
                                   PacketId),
            {Frame, St#{next_id => NextId2}}
    end.

find_matching_sub([], _Topic) ->
    none;
find_matching_sub([{Filter, ReqQos} | Rest], Topic) ->
    case topic_matches(Filter, Topic) of
        true -> {ReqQos, Filter};
        false -> find_matching_sub(Rest, Topic)
    end.

wrap_id(Id) when Id > 65535 -> 1;
wrap_id(Id) -> Id.

topic_matches(Filter, Topic) ->
    F = binary:split(Filter, <<"/">>, [global]),
    T = binary:split(Topic, <<"/">>, [global]),
    match_levels(F, T).

match_levels([<<"#">>], _) ->
    true;
match_levels([], []) ->
    true;
match_levels([<<"+">> | Fs], [_ | Ts]) ->
    match_levels(Fs, Ts);
match_levels([Level | Fs], [Level | Ts]) ->
    match_levels(Fs, Ts);
match_levels(_, _) ->
    false.

%% ------------------------------------------------------------------
%% Encoding / decoding helpers (fixture-local)
%% ------------------------------------------------------------------

parse_utf8(<<Len:16/big, Rest/binary>>) when byte_size(Rest) >= Len ->
    <<Value:Len/binary, Tail/binary>> = Rest,
    {ok, Value, Tail};
parse_utf8(_) ->
    error.

encode_publish(Topic, Payload, Qos, Retain, PacketId) ->
    RetainInt = case Retain of true -> 1; false -> 0 end,
    Flags = ((Qos band 3) bsl 1) bor RetainInt,
    Body = case Qos > 0 of
        true ->
            <<(byte_size(Topic)):16/big, Topic/binary,
              PacketId:16/big, Payload/binary>>;
        false ->
            <<(byte_size(Topic)):16/big, Topic/binary, Payload/binary>>
    end,
    First = (3 bsl 4) bor Flags,
    <<First:8, (encode_len(byte_size(Body)))/binary, Body/binary>>.

encode_len(N) ->
    encode_len_loop(N, <<>>).

encode_len_loop(N, Acc) ->
    Digit = N rem 128,
    Rest = N div 128,
    case Rest > 0 of
        true -> encode_len_loop(Rest, <<Acc/binary, (Digit bor 128)>>);
        false -> <<Acc/binary, Digit>>
    end.
