-module(vectum_nats_ffi).
-export([
    source_start/8,
    source_close/1,
    source_set_max_bytes/2,
    source_resume/1,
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
    case vectum_transport_ffi:parse_broker(
             Broker,
             [{<<"nats">>, tcp, 4222}, {<<"tls">>, ssl, 4222}],
             4222) of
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

source_close(Pid) ->
    vectum_transport_ffi:source_close(Pid).

source_set_max_bytes(Pid, MaxBytes) ->
    vectum_transport_ffi:source_set_max_bytes(Pid, MaxBytes).

source_resume(Pid) ->
    vectum_transport_ffi:source_resume(Pid).

source_is_alive(Pid) ->
    vectum_transport_ffi:source_is_alive(Pid).

notify_worker(Pid, Command) ->
    vectum_transport_ffi:notify_worker(Pid, Command).

%% ------------------------------------------------------------------
%% Source connection loop
%% ------------------------------------------------------------------

connection_loop(Cfg, Backoff) ->
    Owner = maps:get(owner, Cfg),
    case erlang:is_process_alive(Owner) of
        false ->
            exit(normal);
        true ->
            case vectum_transport_ffi:connect_broker(Cfg, ?CONNECT_TIMEOUT_MS) of
                {ok, Transport, Sock} ->
                    case source_handshake(Cfg, Transport, Sock) of
                        {ok, St} ->
                            send_event(Owner, <<"connected">>, maps:get(broker, Cfg),
                                       <<>>, <<>>, 0),
                            Result = active_loop(St, Cfg),
                            vectum_transport_ffi:close_sock(Transport, Sock),
                            case Result of
                                {stop, _Reason} ->
                                    exit(normal);
                                {disconnected, Reason} ->
                                    send_event(Owner, <<"disconnected">>, Reason,
                                               <<>>, <<>>, 0),
                                    reconnect_wait(Cfg, ?RECONNECT_MIN_MS, Reason)
                            end;
                        {error, Reason} ->
                            vectum_transport_ffi:close_sock(Transport, Sock),
                            send_event(Owner, <<"error">>, Reason, <<>>, <<>>, 0),
                            send_event(Owner, <<"disconnected">>, Reason,
                                       <<>>, <<>>, 0),
                            reconnect_wait(Cfg, vectum_transport_ffi:increase_backoff(Backoff, ?RECONNECT_MAX_MS), Reason)
                    end;
                {error, Reason} ->
                    send_event(Owner, <<"disconnected">>, Reason, <<>>, <<>>, 0),
                    reconnect_wait(Cfg, vectum_transport_ffi:increase_backoff(Backoff, ?RECONNECT_MAX_MS), Reason)
            end
    end.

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

source_handshake(Cfg, Transport, Sock) ->
    Deadline = vectum_transport_ffi:now_ms() + ?HANDSHAKE_TIMEOUT_MS,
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
        last_ping_at => vectum_transport_ffi:now_ms(),
        ping_sent_at => 0,
        paused_check => false
    },
    case recv_until(St0, Deadline, info_seen) of
        {ok, St1} ->
            ConnectFrame = iolist_to_binary([
                <<"CONNECT ">>, connect_json(Cfg), <<"\r\nSUB ">>, sub_line(Cfg),
                <<"\r\nPING\r\n">>
            ]),
            case vectum_transport_ffi:sock_send_state(St1, ConnectFrame) of
                ok ->
                    case recv_until(St1, Deadline, pong) of
                        {ok, St2} ->
                            {ok, St2};
                        {error, Reason} ->
                            {error, Reason}
                    end;
                {error, Reason} ->
                    {error, iolist_to_binary([<<"protocol: ">>, vectum_transport_ffi:format_reason(Reason)])}
            end;
        {error, Reason} ->
            {error, Reason}
    end.

recv_until(St, Deadline, Condition) ->
    case condition_met(St, Condition) of
        true ->
            {ok, St};
        false ->
            Rem = Deadline - vectum_transport_ffi:now_ms(),
            case Rem =< 0 of
                true ->
                    {error, <<"timeout">>};
                false ->
                    case vectum_transport_ffi:sock_recv_state(St, 0, Rem) of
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
                            {error, iolist_to_binary([<<"protocol: ">>, vectum_transport_ffi:format_reason(Reason)])}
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

active_loop(St0, Cfg) ->
    St = St0#{paused_check => true},
    arm_or_pause(St, Cfg).

%% Check owner mailbox watermark before re-arming {active, once}. Pausing
%% without re-arming leaves further TCP data in the kernel/socket buffer,
%% preserving FIFO order and losing no messages.
arm_or_pause(St, Cfg) ->
    Owner = maps:get(owner, St),
    case vectum_transport_ffi:source_should_pause(Owner) of
        true ->
            paused_receive(St, Cfg);
        false ->
            case vectum_transport_ffi:sock_setopts_state(St, [{active, once}]) of
                ok ->
                    active_receive(St, Cfg);
                {error, Reason} ->
                    {disconnected, vectum_transport_ffi:format_reason(Reason)}
            end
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
            {disconnected, vectum_transport_ffi:format_reason(Reason)};
        {ssl_error, Sock, Reason} when Transport =:= ssl ->
            {disconnected, vectum_transport_ffi:format_reason(Reason)};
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

%% Paused loop: socket is not armed for active delivery. Stop / owner death /
%% config updates are handled immediately; queued worker completions resume
%% the socket once the mailbox drains below the low watermark (or a timer
%% check observes that). Keepalive keeps sending PINGs but does not enforce a
%% PONG timeout while we are intentionally not reading socket data.
paused_receive(St, Cfg) ->
    Sock = maps:get(sock, St),
    Transport = maps:get(transport, St),
    Owner = maps:get(owner, Cfg),
    OwnerMon = maps:get(owner_mon, Cfg),
    receive
        resume ->
            case vectum_transport_ffi:source_should_resume(Owner) of
                true ->
                    resume_from_pause(St, Cfg);
                false ->
                    paused_receive(St, Cfg)
            end;
        {tcp, Sock, Data} when Transport =:= tcp ->
            active_data(St, Cfg, Data);
        {ssl, Sock, Data} when Transport =:= ssl ->
            active_data(St, Cfg, Data);
        {tcp_closed, Sock} when Transport =:= tcp ->
            {disconnected, <<"connection closed">>};
        {ssl_closed, Sock} when Transport =:= ssl ->
            {disconnected, <<"connection closed">>};
        {tcp_error, Sock, Reason} when Transport =:= tcp ->
            {disconnected, vectum_transport_ffi:format_reason(Reason)};
        {ssl_error, Sock, Reason} when Transport =:= ssl ->
            {disconnected, vectum_transport_ffi:format_reason(Reason)};
        stop ->
            {stop, stop};
        {'DOWN', OwnerMon, process, Owner, _} ->
            {stop, owner_down};
        {set_max_bytes, NewMax} ->
            paused_receive(St#{max_bytes => NewMax}, Cfg);
        _Other ->
            paused_receive(St, Cfg)
    after 1000 ->
        case vectum_transport_ffi:source_should_resume(Owner) of
            true ->
                resume_from_pause(St, Cfg);
            false ->
                paused_keepalive(St, Cfg)
        end
    end.

active_data(St, Cfg, Data) ->
    Owner = maps:get(owner, Cfg),
    case handle_data(St, Data) of
        {ok, St2} ->
            arm_or_pause(St2, Cfg);
        {paused, St2} ->
            paused_receive(St2, Cfg);
        {error, Reason} ->
            send_event(Owner, <<"error">>, Reason, <<>>, <<>>, 0),
            {disconnected, Reason}
    end.

resume_from_pause(St, Cfg) ->
    Owner = maps:get(owner, Cfg),
    case handle_data(St, <<>>) of
        {ok, St2} ->
            arm_or_pause(St2, Cfg);
        {paused, St2} ->
            paused_receive(St2, Cfg);
        {error, Reason} ->
            send_event(Owner, <<"error">>, Reason, <<>>, <<>>, 0),
            {disconnected, Reason}
    end.

keepalive(St, Cfg) ->
    Now = vectum_transport_ffi:now_ms(),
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
                    case vectum_transport_ffi:sock_send_state(St, <<"PING\r\n">>) of
                        ok ->
                            St2 = St#{awaiting_pong => true,
                                      ping_sent_at => Now,
                                      last_ping_at => Now},
                            active_receive(St2, Cfg);
                        {error, Reason} ->
                            {disconnected, vectum_transport_ffi:format_reason(Reason)}
                    end;
                false ->
                    active_receive(St, Cfg)
            end
    end.

paused_keepalive(St, Cfg) ->
    Now = vectum_transport_ffi:now_ms(),
    LastPingAt = maps:get(last_ping_at, St),
    case (Now - LastPingAt) >= ?KEEPALIVE_PING_MS of
        true ->
            case vectum_transport_ffi:sock_send_state(St, <<"PING\r\n">>) of
                ok ->
                    paused_receive(St#{awaiting_pong => true,
                                       ping_sent_at => Now,
                                       last_ping_at => Now}, Cfg);
                {error, Reason} ->
                    {disconnected, vectum_transport_ffi:format_reason(Reason)}
            end;
        false ->
            paused_receive(St, Cfg)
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
    case should_pause_parse(St) of
        true ->
            {paused, St};
        false ->
            case parse_one(St) of
                {continue, St2} -> parse_frames(St2);
                {more, St2} -> {ok, St2};
                {error, Reason} -> {error, Reason}
            end
    end.

should_pause_parse(St) ->
    maps:get(paused_check, St, false)
        andalso vectum_transport_ffi:source_should_pause(maps:get(owner, St)).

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
    case vectum_transport_ffi:sock_send_state(St, <<"PONG\r\n">>) of
        ok -> {continue, St#{buf => Rest}};
        {error, Reason} -> {error, iolist_to_binary([<<"protocol: ">>, vectum_transport_ffi:format_reason(Reason)])}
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
    case vectum_transport_ffi:parse_broker(
             Broker,
             [{<<"nats">>, tcp, 4222}, {<<"tls">>, ssl, 4222}],
             4222) of
        {error, Reason} ->
            {error, {retryable, Reason}};
        {ok, Transport, Host, Port} ->
            Timeout = max(TimeoutMs, 1),
            Deadline = vectum_transport_ffi:now_ms() + Timeout,
            Cfg = #{transport => Transport, host => Host, port => Port},
            case vectum_transport_ffi:connect_broker(Cfg, Timeout, Timeout) of
                {error, Reason} ->
                    {error, vectum_transport_ffi:publish_connect_error(Reason)};
                {ok, Tr, Sock} ->
                    try publish_inner(Tr, Sock, Token, Username, Password,
                                      Subject, Payload, Deadline) of
                        ok ->
                            vectum_transport_ffi:close_sock(Tr, Sock),
                            {ok, nil};
                        {error, Error} ->
                            vectum_transport_ffi:close_sock_abortive(Tr, Sock),
                            {error, Error}
                    catch
                        Class:Reason:Stack ->
                            vectum_transport_ffi:close_sock_abortive(Tr, Sock),
                            erlang:raise(Class, Reason, Stack)
                    end
            end
    end;
publish(_, _, _, _, _, _, _) ->
    {error, {retryable, <<"invalid arguments">>}}.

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
                    case vectum_transport_ffi:sock_send_deadline(Tr, Sock, Frame, Deadline) of
                        ok ->
                            publish_await_pong(Tr, Sock, RestBuf, Deadline);
                        {error, Reason} ->
                            {error, vectum_transport_ffi:publish_sock_error(Reason)}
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
            case vectum_transport_ffi:sock_send_deadline(Tr, Sock, <<"PONG\r\n">>, Deadline) of
                ok -> publish_read_info(Tr, Sock, Rest, Deadline);
                {error, Reason} ->
                    {error, vectum_transport_ffi:publish_sock_error(Reason)}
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
            case vectum_transport_ffi:sock_send_deadline(Tr, Sock, <<"PONG\r\n">>, Deadline) of
                ok -> publish_await_pong(Tr, Sock, Rest, Deadline);
                {error, Reason} ->
                    {error, vectum_transport_ffi:publish_sock_error(Reason)}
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
                    Rem = Deadline - vectum_transport_ffi:now_ms(),
                    case Rem =< 0 of
                        true ->
                            {error, timeout};
                        false ->
                            case vectum_transport_ffi:sock_recv(Tr, Sock, 0, Rem) of
                                {ok, Data} ->
                                    recv_line(Tr, Sock, <<Buf/binary, Data/binary>>, Deadline);
                                {error, timeout} ->
                                    {error, timeout};
                                {error, closed} ->
                                    {error, {retryable, <<"connect: connection closed">>}};
                                {error, Reason} ->
                                    {error, {retryable,
                                             iolist_to_binary([<<"connect: ">>,
                                                               vectum_transport_ffi:format_reason(Reason)])}}
                            end
                    end
            end
    end.

%% ------------------------------------------------------------------
%% Utilities
%% ------------------------------------------------------------------

send_event(Owner, Type, A, B, C, D) ->
    Owner ! {nats_event, Type, A, B, C, D},
    ok.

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
