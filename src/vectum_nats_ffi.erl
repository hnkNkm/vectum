-module(vectum_nats_ffi).
-export([
    source_start/8,
    source_close/1,
    source_set_max_bytes/2,
    source_is_alive/1,
    notify_worker/2,
    publish/7
]).

%% Minimal Core NATS client used by vectum/nats_source.gleam and
%% vectum/delivery.gleam. No external dependencies: gen_tcp/ssl + stdlib json.
%%
%% Source connection process:
%%   - connects, reads INFO, sends CONNECT + SUB + PING, waits for PONG
%%   - streams MSG frames, handles partial/coalesced TCP frames, PING/PONG
%%   - reconnects with capped exponential backoff (500..5000ms) and resubscribes
%%   - emits raw events to the owner process as:
%%       {nats_event, Type, A, B, C, D}
%%     (see nats_source.gleam for decoding)
%%   - watches the owner process and closes the socket when the owner dies.
%%
%% Publish:
%%   - one-shot connect, read INFO, CONNECT + PUB + PING, wait for PONG, close.
%%   - returns {ok, nil} | {error, timeout} | {error, {permanent, Reason}} |
%%       {error, {retryable, Reason}}.
%%     Reasons never include credentials.

-define(CONNECT_TIMEOUT_MS, 2000).
-define(HANDSHAKE_TIMEOUT_MS, 3000).
-define(RECONNECT_MIN_MS, 500).
-define(RECONNECT_MAX_MS, 5000).
-define(KEEPALIVE_PING_MS, 15000).
-define(KEEPALIVE_PONG_TIMEOUT_MS, 10000).
-define(MAX_LINE_BYTES, 1048576).

%% ------------------------------------------------------------------
%% Worker / source connection API
%% ------------------------------------------------------------------

source_start(Broker, Token, Username, Password, Subject, QueueGroup, MaxBytes, Owner)
    when is_binary(Broker), is_binary(Token), is_binary(Username),
         is_binary(Password), is_binary(Subject), is_binary(QueueGroup),
         is_integer(MaxBytes), is_pid(Owner) ->
    case parse_broker(Broker) of
        {error, Reason} ->
            {error, Reason};
        {ok, Transport, Host, Port} ->
            Pid = spawn(fun() ->
                MonRef = erlang:monitor(process, Owner),
                Cfg = #{
                    broker => Broker,
                    transport => Transport,
                    host => Host,
                    port => Port,
                    token => Token,
                    username => Username,
                    password => Password,
                    subject => Subject,
                    queue_group => QueueGroup,
                    max_bytes => MaxBytes,
                    owner => Owner,
                    owner_mon => MonRef
                },
                connection_loop(Cfg, ?RECONNECT_MIN_MS)
            end),
            {ok, Pid}
    end;
source_start(_, _, _, _, _, _, _, _) ->
    {error, <<"invalid arguments">>}.

source_close(Pid) when is_pid(Pid) ->
    Pid ! stop,
    nil;
source_close(_) ->
    nil.

source_set_max_bytes(Pid, MaxBytes) when is_pid(Pid), is_integer(MaxBytes) ->
    Pid ! {set_max_bytes, MaxBytes},
    nil;
source_set_max_bytes(_, _) ->
    nil.

source_is_alive(Pid) when is_pid(Pid) ->
    erlang:is_process_alive(Pid);
source_is_alive(_) ->
    false.

notify_worker(Pid, Command) when is_pid(Pid), is_binary(Command) ->
    Pid ! {vectum_worker_cmd, Command},
    nil;
notify_worker(_, _) ->
    nil.

%% ------------------------------------------------------------------
%% Source connection loop
%% ------------------------------------------------------------------

connection_loop(Cfg, Backoff) ->
    Owner = maps:get(owner, Cfg),
    case erlang:is_process_alive(Owner) of
        false ->
            exit(normal);
        true ->
            case connect_broker(Cfg, ?CONNECT_TIMEOUT_MS) of
                {ok, Transport, Sock} ->
                    case source_handshake(Cfg, Transport, Sock) of
                        {ok, St} ->
                            send_event(Owner, <<"connected">>, maps:get(broker, Cfg),
                                       <<>>, <<>>, 0),
                            Result = active_loop(St, Cfg),
                            close_sock(Transport, Sock),
                            case Result of
                                {stop, _Reason} ->
                                    exit(normal);
                                {disconnected, Reason} ->
                                    send_event(Owner, <<"disconnected">>, Reason,
                                               <<>>, <<>>, 0),
                                    reconnect_wait(Cfg, ?RECONNECT_MIN_MS, Reason)
                            end;
                        {error, Reason} ->
                            close_sock(Transport, Sock),
                            send_event(Owner, <<"error">>, Reason, <<>>, <<>>, 0),
                            send_event(Owner, <<"disconnected">>, Reason,
                                       <<>>, <<>>, 0),
                            reconnect_wait(Cfg, increase_backoff(Backoff), Reason)
                    end;
                {error, Reason} ->
                    send_event(Owner, <<"disconnected">>, Reason, <<>>, <<>>, 0),
                    reconnect_wait(Cfg, increase_backoff(Backoff), Reason)
            end
    end.

increase_backoff(Backoff) when Backoff >= ?RECONNECT_MAX_MS ->
    ?RECONNECT_MAX_MS;
increase_backoff(Backoff) ->
    min(Backoff * 2, ?RECONNECT_MAX_MS).

reconnect_wait(Cfg, Backoff, Reason) ->
    Owner = maps:get(owner, Cfg),
    OwnerMon = maps:get(owner_mon, Cfg),
    send_event(Owner, <<"reconnecting">>, Reason, <<>>, <<>>, Backoff),
    receive
        stop ->
            exit(normal);
        {'DOWN', OwnerMon, process, _, _} ->
            exit(normal);
        {set_max_bytes, NewMax} ->
            reconnect_wait(Cfg#{max_bytes => NewMax}, Backoff, Reason)
    after Backoff ->
        connection_loop(Cfg, Backoff)
    end.

%% ------------------------------------------------------------------
%% Connection / handshake
%% ------------------------------------------------------------------

connect_broker(Cfg, TimeoutMs) ->
    Host = maps:get(host, Cfg),
    Port = maps:get(port, Cfg),
    case maps:get(transport, Cfg) of
        tcp ->
            Opts = [binary, {active, false}, {packet, raw}, {nodelay, true}],
            case gen_tcp:connect(Host, Port, Opts, TimeoutMs) of
                {ok, Sock} ->
                    {ok, tcp, Sock};
                {error, timeout} ->
                    {error, <<"timeout">>};
                {error, Reason} ->
                    {error, iolist_to_binary([<<"connect: ">>, format_reason(Reason)])}
            end;
        ssl ->
            connect_tls(Host, Port, TimeoutMs)
    end.

connect_tls(Host, Port, TimeoutMs) ->
    case application:ensure_all_started(ssl) of
        {ok, _} ->
            HostList = unicode:characters_to_list(Host),
            Cas = try public_key:cacerts_get() of
                Certs when is_list(Certs) -> Certs;
                _ -> []
            catch _:_ -> []
            end,
            SniOpts = case inet:parse_address(HostList) of
                {ok, _} -> [];
                _ ->
                    [{server_name_indication, HostList},
                     {customize_hostname_check,
                      [{match_fun, public_key:pkix_verify_hostname_match_fun(https)}]}]
            end,
            Opts = [binary, {active, false}, {packet, raw},
                    {verify, verify_peer}, {cacerts, Cas}] ++ SniOpts,
            case ssl:connect(HostList, Port, Opts, TimeoutMs) of
                {ok, Sock} ->
                    {ok, ssl, Sock};
                {error, timeout} ->
                    {error, <<"timeout">>};
                {error, Reason} ->
                    {error, iolist_to_binary([<<"connect: ">>, format_reason(Reason)])}
            end;
        {error, Reason} ->
            {error, iolist_to_binary([<<"connect: ">>, format_reason(Reason)])}
    end.

source_handshake(Cfg, Transport, Sock) ->
    Deadline = now_ms() + ?HANDSHAKE_TIMEOUT_MS,
    St0 = #{
        transport => Transport,
        sock => Sock,
        owner => maps:get(owner, Cfg),
        max_bytes => maps:get(max_bytes, Cfg),
        server_max => 0,
        buf => <<>>,
        discard => 0,
        info_seen => false,
        pong_seen => false,
        awaiting_pong => false,
        last_ping_at => now_ms(),
        ping_sent_at => 0
    },
    case recv_until(St0, Deadline, info_seen) of
        {ok, St1} ->
            ConnectFrame = iolist_to_binary([
                <<"CONNECT ">>, connect_json(Cfg), <<"\r\nSUB ">>, sub_line(Cfg),
                <<"\r\nPING\r\n">>
            ]),
            case sock_send_state(St1, ConnectFrame) of
                ok ->
                    case recv_until(St1, Deadline, pong) of
                        {ok, St2} ->
                            {ok, St2};
                        {error, Reason} ->
                            {error, Reason}
                    end;
                {error, Reason} ->
                    {error, iolist_to_binary([<<"protocol: ">>, format_reason(Reason)])}
            end;
        {error, Reason} ->
            {error, Reason}
    end.

recv_until(St, Deadline, Condition) ->
    case condition_met(St, Condition) of
        true ->
            {ok, St};
        false ->
            Rem = Deadline - now_ms(),
            case Rem =< 0 of
                true ->
                    {error, <<"timeout">>};
                false ->
                    case sock_recv_state(St, 0, Rem) of
                        {ok, Data} ->
                            case handle_data(St, Data) of
                                {ok, St2} -> recv_until(St2, Deadline, Condition);
                                {error, Reason} -> {error, Reason}
                            end;
                        {error, timeout} ->
                            {error, <<"timeout">>};
                        {error, closed} ->
                            {error, <<"connect: connection closed">>};
                        {error, Reason} ->
                            {error, iolist_to_binary([<<"protocol: ">>, format_reason(Reason)])}
                    end
            end
    end.

condition_met(St, info_seen) ->
    maps:get(info_seen, St);
condition_met(St, pong) ->
    maps:get(pong_seen, St).

sub_line(Cfg) ->
    Subject = maps:get(subject, Cfg),
    case maps:get(queue_group, Cfg) of
        <<>> ->
            <<Subject/binary, " 1">>;
        Queue ->
            <<Subject/binary, " ", Queue/binary, " 1">>
    end.

connect_json(Cfg) ->
    connect_json_parts(maps:get(token, Cfg), maps:get(username, Cfg),
                       maps:get(password, Cfg)).

connect_json_parts(Token, Username, Password) ->
    Base = #{
        <<"verbose">> => false,
        <<"pedantic">> => false,
        <<"protocol">> => 1,
        <<"lang">> => <<"gleam-vectum">>,
        <<"version">> => <<"0.1.0">>
    },
    M1 = case Token of
        <<>> -> Base;
        _ -> Base#{<<"auth_token">> => Token}
    end,
    M2 = case Username of
        <<>> -> M1;
        _ -> M1#{<<"user">> => Username, <<"pass">> => Password}
    end,
    iolist_to_binary(json:encode(M2)).

%% ------------------------------------------------------------------
%% Active connection loop (after handshake)
%% ------------------------------------------------------------------

active_loop(St, Cfg) ->
    case sock_setopts_state(St, [{active, once}]) of
        ok ->
            active_receive(St, Cfg);
        {error, Reason} ->
            {disconnected, format_reason(Reason)}
    end.

active_receive(St, Cfg) ->
    Sock = maps:get(sock, St),
    Transport = maps:get(transport, St),
    Owner = maps:get(owner, Cfg),
    OwnerMon = maps:get(owner_mon, Cfg),
    receive
        {tcp, Sock, Data} when Transport =:= tcp ->
            active_data(St, Cfg, Data);
        {ssl, Sock, Data} when Transport =:= ssl ->
            active_data(St, Cfg, Data);
        {tcp_closed, Sock} when Transport =:= tcp ->
            {disconnected, <<"connection closed">>};
        {ssl_closed, Sock} when Transport =:= ssl ->
            {disconnected, <<"connection closed">>};
        {tcp_error, Sock, Reason} when Transport =:= tcp ->
            {disconnected, format_reason(Reason)};
        {ssl_error, Sock, Reason} when Transport =:= ssl ->
            {disconnected, format_reason(Reason)};
        stop ->
            {stop, stop};
        {'DOWN', OwnerMon, process, Owner, _} ->
            {stop, owner_down};
        {set_max_bytes, NewMax} ->
            active_receive(St#{max_bytes => NewMax}, Cfg);
        _Other ->
            active_receive(St, Cfg)
    after 1000 ->
        keepalive(St, Cfg)
    end.

active_data(St, Cfg, Data) ->
    Owner = maps:get(owner, Cfg),
    case handle_data(St, Data) of
        {ok, St2} ->
            case sock_setopts_state(St2, [{active, once}]) of
                ok ->
                    active_receive(St2, Cfg);
                {error, Reason} ->
                    {disconnected, format_reason(Reason)}
            end;
        {error, Reason} ->
            send_event(Owner, <<"error">>, Reason, <<>>, <<>>, 0),
            {disconnected, Reason}
    end.

keepalive(St, Cfg) ->
    Now = now_ms(),
    Awaiting = maps:get(awaiting_pong, St),
    PingSentAt = maps:get(ping_sent_at, St),
    LastPingAt = maps:get(last_ping_at, St),
    case Awaiting andalso (Now - PingSentAt) >= ?KEEPALIVE_PONG_TIMEOUT_MS of
        true ->
            {disconnected, <<"ping timeout">>};
        false ->
            ShouldPing = (not Awaiting) andalso (Now - LastPingAt) >= ?KEEPALIVE_PING_MS,
            case ShouldPing of
                true ->
                    case sock_send_state(St, <<"PING\r\n">>) of
                        ok ->
                            St2 = St#{awaiting_pong => true,
                                      ping_sent_at => Now,
                                      last_ping_at => Now},
                            active_receive(St2, Cfg);
                        {error, Reason} ->
                            {disconnected, format_reason(Reason)}
                    end;
                false ->
                    active_receive(St, Cfg)
            end
    end.

%% ------------------------------------------------------------------
%% Stream parser (partial / coalesced frames)
%% ------------------------------------------------------------------

handle_data(St, Data) ->
    case maps:get(discard, St) of
        0 ->
            Buf = <<(maps:get(buf, St))/binary, Data/binary>>,
            parse_frames(St#{buf => Buf});
        N when byte_size(Data) >= N ->
            <<_:N/binary, Tail/binary>> = Data,
            parse_frames(St#{discard => 0, buf => Tail});
        N ->
            {ok, St#{discard => N - byte_size(Data)}}
    end.

parse_frames(St) ->
    case parse_one(St) of
        {continue, St2} -> parse_frames(St2);
        {more, St2} -> {ok, St2};
        {error, Reason} -> {error, Reason}
    end.

parse_one(St) ->
    Buf = maps:get(buf, St),
    case binary:match(Buf, <<"\r\n">>) of
        nomatch ->
            case byte_size(Buf) > ?MAX_LINE_BYTES of
                true -> {error, <<"protocol: control line too long">>};
                false -> {more, St}
            end;
        {Pos, 2} ->
            Line = binary:part(Buf, 0, Pos),
            Rest = binary:part(Buf, Pos + 2, byte_size(Buf) - Pos - 2),
            process_line(Line, Rest, St)
    end.

process_line(<<"INFO ", Json/binary>>, Rest, St) ->
    St1 = case catch json:decode(Json) of
        #{<<"max_payload">> := Max} when is_integer(Max), Max > 0 ->
            St#{server_max => Max};
        _ ->
            St
    end,
    {continue, St1#{buf => Rest, info_seen => true}};
process_line(<<"INFO">>, Rest, St) ->
    {continue, St#{buf => Rest, info_seen => true}};
process_line(<<"PING">>, Rest, St) ->
    case sock_send_state(St, <<"PONG\r\n">>) of
        ok -> {continue, St#{buf => Rest}};
        {error, Reason} -> {error, iolist_to_binary([<<"protocol: ">>, format_reason(Reason)])}
    end;
process_line(<<"PONG">>, Rest, St) ->
    {continue, St#{buf => Rest, pong_seen => true, awaiting_pong => false}};
process_line(<<"+OK">>, Rest, St) ->
    {continue, St#{buf => Rest}};
process_line(<<"-ERR ", Err/binary>>, _Rest, _St) ->
    {error, classify_server_error(Err)};
process_line(<<"-ERR">>, _Rest, _St) ->
    {error, <<"protocol: server error">>};
process_line(<<"MSG ", MsgRest/binary>>, Rest, St) ->
    case binary:split(MsgRest, <<" ">>, [global]) of
        [Subject, _Sid, SizeBin] ->
            handle_msg(Subject, <<>>, SizeBin, Rest, St);
        [Subject, _Sid, Reply, SizeBin] ->
            handle_msg(Subject, Reply, SizeBin, Rest, St);
        _ ->
            {error, <<"protocol: malformed MSG">>}
    end;
process_line(<<>>, Rest, St) ->
    {continue, St#{buf => Rest}};
process_line(_, _Rest, _St) ->
    {error, <<"protocol: unexpected server line">>}.

handle_msg(Subject, Reply, SizeBin, Rest, St) ->
    case parse_non_negative_int(SizeBin) of
        error ->
            {error, <<"protocol: invalid MSG size">>};
        {ok, Size} ->
            case Size > effective_limit(St) of
                true ->
                    send_event(maps:get(owner, St), <<"message_too_large">>,
                               Subject, Reply, <<>>, Size),
                    St1 = St#{buf => Rest, discard => Size + 2},
                    discard_buffered(St1);
                false ->
                    MinBytes = Size + 2,
                    case byte_size(Rest) >= MinBytes of
                        false ->
                            {more, St};
                        true ->
                            <<Payload:Size/binary, Tail/binary>> = Rest,
                            case Tail of
                                <<"\r\n", Tail2/binary>> ->
                                    St1 = St#{buf => Tail2},
                                    Owner = maps:get(owner, St),
                                    case unicode:characters_to_binary(Payload, utf8, utf8) of
                                        Payload ->
                                            send_event(Owner, <<"message">>, Subject,
                                                       Reply, Payload, Size);
                                        _ ->
                                            send_event(Owner, <<"message_invalid">>,
                                                       Subject, Reply,
                                                       <<"invalid utf8">>, Size)
                                    end,
                                    {continue, St1};
                                _ ->
                                    {error, <<"protocol: malformed MSG payload">>}
                            end
                    end
            end
    end.

discard_buffered(St) ->
    Buf = maps:get(buf, St),
    Discard = maps:get(discard, St),
    case byte_size(Buf) of
        0 ->
            {more, St};
        N when N >= Discard ->
            <<_:Discard/binary, Tail/binary>> = Buf,
            {continue, St#{buf => Tail, discard => 0}};
        N ->
            {more, St#{buf => <<>>, discard => Discard - N}}
    end.

effective_limit(St) ->
    Max = maps:get(max_bytes, St),
    ServerMax = maps:get(server_max, St),
    case ServerMax > 0 of
        true -> min(Max, ServerMax);
        false -> Max
    end.

%% ------------------------------------------------------------------
%% Publish (one-shot)
%% ------------------------------------------------------------------

publish(Broker, Token, Username, Password, Subject, Payload, TimeoutMs)
    when is_binary(Broker), is_binary(Token), is_binary(Username),
         is_binary(Password), is_binary(Subject), is_binary(Payload),
         is_integer(TimeoutMs) ->
    case parse_broker(Broker) of
        {error, Reason} ->
            {error, {retryable, Reason}};
        {ok, Transport, Host, Port} ->
            Timeout = max(TimeoutMs, 1),
            Deadline = now_ms() + Timeout,
            Cfg = #{transport => Transport, host => Host, port => Port},
            case connect_broker(Cfg, Timeout) of
                {error, Reason} ->
                    {error, publish_connect_error(Reason)};
                {ok, Tr, Sock} ->
                    try publish_inner(Tr, Sock, Token, Username, Password,
                                      Subject, Payload, Deadline) of
                        ok -> {ok, nil};
                        {error, Error} -> {error, Error}
                    after
                        close_sock(Tr, Sock)
                    end
            end
    end;
publish(_, _, _, _, _, _, _) ->
    {error, {retryable, <<"invalid arguments">>}}.

publish_connect_error(<<"timeout">>) -> timeout;
publish_connect_error(Reason) -> {retryable, Reason}.

publish_sock_error(timeout) ->
    timeout;
publish_sock_error(Reason) ->
    {retryable, iolist_to_binary([<<"connect: ">>, format_reason(Reason)])}.

publish_inner(Tr, Sock, Token, Username, Password, Subject, Payload, Deadline) ->
    case publish_read_info(Tr, Sock, <<>>, Deadline) of
        {error, Error} ->
            {error, Error};
        {ok, RestBuf, MaxPayload} ->
            Size = byte_size(Payload),
            case MaxPayload > 0 andalso Size > MaxPayload of
                true ->
                    {error, {permanent,
                             <<"payload exceeds server max_payload">>}};
                false ->
                    ConnectJson = connect_json_parts(Token, Username, Password),
                    SizeBin = integer_to_binary(Size),
                    Frame = iolist_to_binary([
                        <<"CONNECT ">>, ConnectJson,
                        <<"\r\nPUB ">>, Subject, <<" ">>, SizeBin,
                        <<"\r\n">>, Payload, <<"\r\nPING\r\n">>
                    ]),
                    case sock_send(Tr, Sock, Frame) of
                        ok ->
                            publish_await_pong(Tr, Sock, RestBuf, Deadline);
                        {error, Reason} ->
                            {error, publish_sock_error(Reason)}
                    end
            end
    end.

publish_read_info(Tr, Sock, Buf, Deadline) ->
    case recv_line(Tr, Sock, Buf, Deadline) of
        {error, Error} ->
            {error, Error};
        {ok, <<"INFO ", Json/binary>>, Rest} ->
            Max = case catch json:decode(Json) of
                #{<<"max_payload">> := I} when is_integer(I), I > 0 -> I;
                _ -> 0
            end,
            {ok, Rest, Max};
        {ok, <<"INFO">>, Rest} ->
            {ok, Rest, 0};
        {ok, <<"PING">>, Rest} ->
            case sock_send(Tr, Sock, <<"PONG\r\n">>) of
                ok -> publish_read_info(Tr, Sock, Rest, Deadline);
                {error, Reason} ->
                    {error, publish_sock_error(Reason)}
            end;
        {ok, <<"PONG">>, Rest} ->
            publish_read_info(Tr, Sock, Rest, Deadline);
        {ok, <<"+OK">>, Rest} ->
            publish_read_info(Tr, Sock, Rest, Deadline);
        {ok, <<"-ERR ", Err/binary>>, _Rest} ->
            {error, classify_server_error_typed(Err)};
        {ok, <<"-ERR">>, _Rest} ->
            {error, {retryable, <<"protocol: server error">>}};
        {ok, _Other, _Rest} ->
            {error, {retryable, <<"protocol: unexpected server line">>}}
    end.

publish_await_pong(Tr, Sock, Buf, Deadline) ->
    case recv_line(Tr, Sock, Buf, Deadline) of
        {error, Error} ->
            {error, Error};
        {ok, <<"PONG">>, _Rest} ->
            ok;
        {ok, <<"PING">>, Rest} ->
            case sock_send(Tr, Sock, <<"PONG\r\n">>) of
                ok -> publish_await_pong(Tr, Sock, Rest, Deadline);
                {error, Reason} ->
                    {error, publish_sock_error(Reason)}
            end;
        {ok, <<"+OK">>, Rest} ->
            publish_await_pong(Tr, Sock, Rest, Deadline);
        {ok, <<"INFO ", _/binary>>, Rest} ->
            publish_await_pong(Tr, Sock, Rest, Deadline);
        {ok, <<"INFO">>, Rest} ->
            publish_await_pong(Tr, Sock, Rest, Deadline);
        {ok, <<"-ERR ", Err/binary>>, _Rest} ->
            {error, classify_server_error_typed(Err)};
        {ok, <<"-ERR">>, _Rest} ->
            {error, {retryable, <<"protocol: server error">>}};
        {ok, _Other, _Rest} ->
            {error, {retryable, <<"protocol: unexpected server line">>}}
    end.

recv_line(Tr, Sock, Buf, Deadline) ->
    case binary:match(Buf, <<"\r\n">>) of
        {Pos, 2} ->
            Line = binary:part(Buf, 0, Pos),
            Rest = binary:part(Buf, Pos + 2, byte_size(Buf) - Pos - 2),
            {ok, Line, Rest};
        nomatch ->
            case byte_size(Buf) > ?MAX_LINE_BYTES of
                true ->
                    {error, {retryable, <<"protocol: control line too long">>}};
                false ->
                    Rem = Deadline - now_ms(),
                    case Rem =< 0 of
                        true ->
                            {error, timeout};
                        false ->
                            case sock_recv(Tr, Sock, 0, Rem) of
                                {ok, Data} ->
                                    recv_line(Tr, Sock, <<Buf/binary, Data/binary>>, Deadline);
                                {error, timeout} ->
                                    {error, timeout};
                                {error, closed} ->
                                    {error, {retryable, <<"connect: connection closed">>}};
                                {error, Reason} ->
                                    {error, {retryable,
                                             iolist_to_binary([<<"connect: ">>,
                                                               format_reason(Reason)])}}
                            end
                    end
            end
    end.

%% ------------------------------------------------------------------
%% Broker parsing / socket helpers
%% ------------------------------------------------------------------

parse_broker(Broker) ->
    try uri_string:parse(Broker) of
        #{scheme := Scheme, host := Host} = Map when is_binary(Host), Host =/= <<>> ->
            case maps:is_key(userinfo, Map) of
                true ->
                    {error, <<"invalid broker url">>};
                false ->
                    SchemeLower = unicode:characters_to_binary(string:lowercase(Scheme)),
                    Port = case maps:get(port, Map, 4222) of
                        P when is_integer(P), P >= 1, P =< 65535 -> P;
                        _ -> invalid
                    end,
                    case {SchemeLower, Port} of
                        {_, invalid} ->
                            {error, <<"invalid broker port">>};
                        {<<"nats">>, P1} ->
                            {ok, tcp, unicode:characters_to_list(Host), P1};
                        {<<"tls">>, P1} ->
                            {ok, ssl, unicode:characters_to_list(Host), P1};
                        _ ->
                            {error, <<"unsupported broker scheme">>}
                    end
            end;
        _ ->
            {error, <<"invalid broker url">>}
    catch _:_ ->
        {error, <<"invalid broker url">>}
    end.

sock_send(Tr, Sock, Data) ->
    case Tr of
        tcp -> gen_tcp:send(Sock, Data);
        ssl -> ssl:send(Sock, Data)
    end.

sock_recv(Tr, Sock, Length, Timeout) ->
    case Tr of
        tcp -> gen_tcp:recv(Sock, Length, Timeout);
        ssl -> ssl:recv(Sock, Length, Timeout)
    end.

sock_setopts(Tr, Sock, Opts) ->
    case Tr of
        tcp -> inet:setopts(Sock, Opts);
        ssl -> ssl:setopts(Sock, Opts)
    end.

sock_close(Tr, Sock) ->
    _ = case Tr of
        tcp -> gen_tcp:close(Sock);
        ssl -> ssl:close(Sock)
    end,
    ok.

close_sock(Tr, Sock) ->
    _ = sock_close(Tr, Sock),
    ok.

sock_send_state(St, Data) ->
    sock_send(maps:get(transport, St), maps:get(sock, St), Data).

sock_recv_state(St, Length, Timeout) ->
    sock_recv(maps:get(transport, St), maps:get(sock, St), Length, Timeout).

sock_setopts_state(St, Opts) ->
    sock_setopts(maps:get(transport, St), maps:get(sock, St), Opts).

%% ------------------------------------------------------------------
%% Utilities
%% ------------------------------------------------------------------

send_event(Owner, Type, A, B, C, D) ->
    Owner ! {nats_event, Type, A, B, C, D},
    ok.

format_reason(Reason) when is_atom(Reason) ->
    atom_to_binary(Reason, utf8);
format_reason(Reason) when is_binary(Reason) ->
    Reason;
format_reason(Reason) ->
    iolist_to_binary(io_lib:format("~0p", [Reason])).

classify_server_error(ErrRaw) ->
    case classify_server_error_typed(ErrRaw) of
        {permanent, Clean} -> <<"permanent: ", Clean/binary>>;
        {retryable, Reason} -> Reason
    end.

classify_server_error_typed(ErrRaw) ->
    Clean = clean_text(ErrRaw),
    Lower = unicode:characters_to_binary(string:lowercase(Clean)),
    IsAuth = binary:match(Lower, <<"authorization">>) =/= nomatch
        orelse binary:match(Lower, <<"authentication">>) =/= nomatch
        orelse binary:match(Lower, <<"permission">>) =/= nomatch
        orelse binary:match(Lower, <<"auth">>) =/= nomatch,
    case IsAuth of
        true -> {permanent, Clean};
        false -> {retryable, <<"protocol: ", Clean/binary>>}
    end.

clean_text(Bin) when is_binary(Bin) ->
    S0 = unicode:characters_to_list(Bin),
    S1 = string:trim(S0),
    S2 = string:trim(S1, both, "'"),
    S3 = string:trim(S2),
    unicode:characters_to_binary(S3);
clean_text(_) ->
    <<>>.

parse_non_negative_int(Bin) ->
    try binary_to_integer(Bin) of
        N when N >= 0 -> {ok, N};
        _ -> error
    catch _:_ ->
        error
    end.

now_ms() ->
    erlang:monotonic_time(millisecond).
