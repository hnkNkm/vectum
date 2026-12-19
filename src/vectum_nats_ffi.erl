-module(vectum_nats_ffi).
-export([
    source_start/8,
    source_close/1,
    source_set_max_bytes/2,
    source_resume/1,
    source_is_alive/1,
    notify_worker/2,
    publish/7,
    session_start/5,
    session_publish/4,
    session_retire/1,
    session_stop/1,
    session_max_pending/0,
    session_pending/1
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
    St1 = resume_keepalive(St),
    case handle_data(St1, <<>>) of
        {ok, St2} ->
            arm_or_pause(St2, Cfg);
        {paused, St2} ->
            paused_receive(St2, Cfg);
        {error, Reason} ->
            send_event(Owner, <<"error">>, Reason, <<>>, <<>>, 0),
            {disconnected, Reason}
    end.

%% Paused mode suppresses PONG timeouts because socket reads are stopped.
%% On resume, give the outstanding PING a fresh timeout window from now so an
%% old paused ping cannot trigger an immediate spurious timeout before queued
%% PONG frames are read (mirrors MQTT source resume_keepalive).
resume_keepalive(St) ->
    case maps:get(awaiting_pong, St) of
        true -> St#{ping_sent_at => vectum_transport_ffi:now_ms()};
        false -> St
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

%% A complete control line may be at most ?MAX_LINE_BYTES before CRLF.
%% While CRLF is incomplete, allow an exact-max line whose CR is trailing
%% and waiting for its LF (buffer size MAX+1 ending in \r). Any other buffer
%% beyond the limit is an oversized line.
control_line_too_long(Buf) ->
    Size = byte_size(Buf),
    case Size > ?MAX_LINE_BYTES of
        false ->
            false;
        true ->
            case Size =:= ?MAX_LINE_BYTES + 1 of
                true -> binary:last(Buf) =/= $\r;
                false -> true
            end
    end.

parse_one(St) ->
    Buf = maps:get(buf, St),
    case binary:match(Buf, <<"\r\n">>) of
        nomatch ->
            case control_line_too_long(Buf) of
                true -> {error, <<"protocol: control line too long">>};
                false -> {more, St}
            end;
        {Pos, 2} when Pos > ?MAX_LINE_BYTES ->
            {error, <<"protocol: control line too long">>};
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
        {Pos, 2} when Pos > ?MAX_LINE_BYTES ->
            {error, {retryable, <<"protocol: control line too long">>}};
        {Pos, 2} ->
            Line = binary:part(Buf, 0, Pos),
            Rest = binary:part(Buf, Pos + 2, byte_size(Buf) - Pos - 2),
            {ok, Line, Rest};
        nomatch ->
            case control_line_too_long(Buf) of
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
    S0 = unicode:characters_to_list(sanitize_utf8(Bin)),
    S1 = string:trim(S0),
    S2 = string:trim(S1, both, "'"),
    S3 = string:trim(S2),
    unicode:characters_to_binary(S3);
clean_text(_) ->
    <<>>.

%% Replace invalid UTF-8 bytes with ASCII '?' so malformed server -ERR
%% lines map to normal protocol/auth errors instead of crashing the parser.
%% Scan valid runs with binary matching and emit slices; batch consecutive
%% invalid bytes into one count before building the replacement binary.
%% Total work and retained memory are linear in the input size.
sanitize_utf8(Bin) when is_binary(Bin) ->
    case sanitize_utf8_scan(Bin, Bin, 0, 0, 0, []) of
        [Only] -> Only;
        Chunks -> iolist_to_binary(Chunks)
    end.

%% Rest is the unread suffix of Original at byte offset Pos.
%% Start is the offset of the current un-emitted valid run; QCount is the
%% number of consecutive invalid bytes seen after that run (or before the
%% next valid run). Acc holds completed chunks in reverse output order.
sanitize_utf8_scan(<<>>, Original, Pos, Start, QCount, Acc) ->
    Acc1 = case Pos > Start of
        true -> [binary:part(Original, Start, Pos - Start) | Acc];
        false -> Acc
    end,
    Acc2 = case QCount > 0 of
        true -> [question_bytes(QCount) | Acc1];
        false -> Acc1
    end,
    lists:reverse(Acc2);
sanitize_utf8_scan(<<C/utf8, Rest/binary>>, Original, Pos, Start, QCount, Acc) ->
    {Start1, Acc1} = case QCount > 0 of
        true -> {Pos, [question_bytes(QCount) | Acc]};
        false -> {Start, Acc}
    end,
    NextPos = Pos + utf8_byte_size(C),
    sanitize_utf8_scan(Rest, Original, NextPos, Start1, 0, Acc1);
sanitize_utf8_scan(<<_Bad, Rest/binary>>, Original, Pos, Start, QCount, Acc) ->
    {Start1, Acc1, QCount1} = case Pos > Start of
        true ->
            {Pos + 1, [binary:part(Original, Start, Pos - Start) | Acc], 1};
        false ->
            {Pos + 1, Acc, QCount + 1}
    end,
    sanitize_utf8_scan(Rest, Original, Pos + 1, Start1, QCount1, Acc1).

utf8_byte_size(C) when C =< 16#7F -> 1;
utf8_byte_size(C) when C =< 16#7FF -> 2;
utf8_byte_size(C) when C =< 16#FFFF -> 3;
utf8_byte_size(_) -> 4.

question_bytes(1) -> <<"?">>;
question_bytes(Count) -> binary:copy(<<"?">>, Count).

parse_non_negative_int(Bin) ->
    try binary_to_integer(Bin) of
        N when N >= 0 -> {ok, N};
        _ -> error
    catch _:_ ->
        error
    end.

%% ------------------------------------------------------------------
%% Persistent publish session (multiplexed per connection identity)
%% ------------------------------------------------------------------
%%
%% One session process owns a persistent TCP/TLS connection to one broker
%% identity. Callers submit publish requests concurrently; each request is
%% confirmed by a FIFO PING/PONG barrier sent right after its PUB frame.
%% Requests are bounded (?SESSION_MAX_PENDING), confirmed in order, and
%% never reported as Published after their deadline. Reconnect uses capped
%% backoff 500..5000ms. Handshake auth failures move the session into a
%% failed_permanent state that rejects future requests permanently; active
%% subject-scoped publish permission errors fail only the oldest unconfirmed
%% publish and keep the connection usable, while active connection-level auth
%% errors reconnect with backoff instead of poisoning the session.
%% The process monitors its manager owner and exits on owner DOWN.

-define(SESSION_MAX_PENDING, 256).
-define(SESSION_CONNECT_TIMEOUT_MS, 2000).
-define(SESSION_HANDSHAKE_TIMEOUT_MS, 3000).

session_start(Broker, Token, Username, Password, Owner)
    when is_binary(Broker), is_binary(Token), is_binary(Username),
         is_binary(Password), is_pid(Owner) ->
    case vectum_transport_ffi:parse_broker(
             Broker,
             [{<<"nats">>, tcp, 4222}, {<<"tls">>, ssl, 4222}],
             4222) of
        {error, Reason} ->
            {error, Reason};
        {ok, Transport, Host, Port} ->
            Pid = spawn(fun() ->
                OwnerMon = erlang:monitor(process, Owner),
                Cfg = #{
                    broker => Broker,
                    transport => Transport,
                    host => Host,
                    port => Port,
                    token => Token,
                    username => Username,
                    password => Password,
                    owner => Owner,
                    owner_mon => OwnerMon
                },
                session_init(Cfg)
            end),
            {ok, Pid}
    end;
session_start(_, _, _, _, _) ->
    {error, <<"invalid arguments">>}.

session_max_pending() ->
    ?SESSION_MAX_PENDING.

session_retire(Pid) when is_pid(Pid) ->
    Pid ! session_retire,
    nil;
session_retire(_) ->
    nil.

session_stop(Pid) when is_pid(Pid) ->
    Pid ! session_stop,
    nil;
session_stop(_) ->
    nil.

session_pending(Pid) when is_pid(Pid) ->
    Alias = erlang:alias(),
    Ref = make_ref(),
    Mon = erlang:monitor(process, Pid),
    Pid ! {session_info, Alias, Ref},
    receive
        {session_info_reply, Ref, Count} ->
            _ = erlang:demonitor(Mon, [flush]),
            _ = erlang:unalias(Alias),
            Count;
        {'DOWN', Mon, process, Pid, _} ->
            _ = erlang:unalias(Alias),
            _ = flush_alias_message(session_info_reply, Ref),
            -1
    after 1000 ->
            _ = erlang:demonitor(Mon, [flush]),
            _ = erlang:unalias(Alias),
            _ = flush_alias_message(session_info_reply, Ref),
            -1
    end;
session_pending(_) ->
    -1.

session_publish(Pid, Subject, Payload, TimeoutMs)
    when is_pid(Pid), is_binary(Subject), is_binary(Payload),
         is_integer(TimeoutMs) ->
    Deadline = now_ms() + max(TimeoutMs, 1),
    Alias = erlang:alias(),
    Mon = erlang:monitor(process, Pid),
    Ref = make_ref(),
    Pid ! {session_publish, self(), Alias, Ref, Subject, Payload, Deadline},
    session_await_reply(Pid, Mon, Alias, Ref, Deadline);
session_publish(_, _, _, _) ->
    {error, {retryable, <<"invalid arguments">>}}.

session_await_reply(Pid, Mon, Alias, Ref, Deadline) ->
    Rem = Deadline - now_ms(),
    receive
        {session_reply, Ref, Result} ->
            _ = erlang:demonitor(Mon, [flush]),
            _ = erlang:unalias(Alias),
            Result;
        {'DOWN', Mon, process, Pid, _Reason} ->
            _ = erlang:unalias(Alias),
            _ = flush_alias_message(session_reply, Ref),
            {error, {retryable, <<"connect: connection unavailable">>}}
    after clamp_timeout(Rem) ->
            _ = erlang:demonitor(Mon, [flush]),
            _ = erlang:unalias(Alias),
            _ = flush_alias_message(session_reply, Ref),
            {error, timeout}
    end.

%% A reply signal that reached the mailbox before unalias/1 was called is
%% not removed by unalias/1 (only signals received after deactivation are
%% dropped). Drain the matching stale reply after deactivation so a timed-out
%% or DOWN caller never retains a late session message in its mailbox.
flush_alias_message(Tag, Ref) ->
    receive
        {Tag, Ref, _Payload} -> ok
    after 0 ->
            ok
    end.

session_init(Cfg) ->
    Owner = maps:get(owner, Cfg),
    case erlang:is_process_alive(Owner) of
        false ->
            exit(normal);
        true ->
            Now = now_ms(),
            St0 = #{
                cfg => Cfg,
                phase => backoff,
                sock => undefined,
                transport => undefined,
                buf => <<>>,
                server_max => 0,
                pending => #{},
                pmon => #{},
                sendq => queue:new(),
                inflight => queue:new(),
                keepalive_pending => false,
                keepalive_sent_at => 0,
                last_ping_at => Now,
                backoff_ms => ?RECONNECT_MIN_MS,
                next_connect_at => Now,
                handshake_deadline => 0,
                handshake_started => 0,
                retiring => false,
                failed_reason => undefined
            },
            St1 = session_connect(St0),
            session_loop(St1)
    end.

session_loop(St) ->
    case maps:get(retiring, St) andalso maps:size(maps:get(pending, St)) =:= 0 of
        true ->
            close_session_socket(St),
            exit(normal);
        false ->
            Timeout = session_timeout(St),
            Sock = maps:get(sock, St),
            Transport = maps:get(transport, St),
            Cfg = maps:get(cfg, St),
            Owner = maps:get(owner, Cfg),
            OwnerMon = maps:get(owner_mon, Cfg),
            receive
                {session_publish, Caller, ReplyTo, Ref, Subject, Payload,
                 Deadline} ->
                    session_loop(session_handle_request(
                        St, Caller, ReplyTo, Ref, Subject, Payload, Deadline));
                session_retire ->
                    session_loop(St#{retiring => true});
                session_stop ->
                    session_handle_stop(St);
                {session_info, ReplyTo, InfoRef} ->
                    ReplyTo ! {session_info_reply, InfoRef,
                               maps:size(maps:get(pending, St))},
                    session_loop(St);
                {'DOWN', OwnerMon, process, Owner, _} ->
                    close_session_socket(St),
                    exit(normal);
                {'DOWN', Mon, process, _Pid, _Reason} ->
                    session_loop(session_caller_down(St, Mon));
                {tcp, Sock, Data} when Transport =:= tcp, Sock =/= undefined ->
                    session_loop(session_socket_data(St, Data));
                {ssl, Sock, Data} when Transport =:= ssl, Sock =/= undefined ->
                    session_loop(session_socket_data(St, Data));
                {tcp_closed, Sock}
                    when Transport =:= tcp, Sock =/= undefined ->
                    session_loop(handle_disconnect(
                        St, <<"connect: connection closed">>));
                {ssl_closed, Sock}
                    when Transport =:= ssl, Sock =/= undefined ->
                    session_loop(handle_disconnect(
                        St, <<"connect: connection closed">>));
                {tcp_error, Sock, Reason}
                    when Transport =:= tcp, Sock =/= undefined ->
                    session_loop(handle_disconnect(
                        St, sock_reason_bin(Reason)));
                {ssl_error, Sock, Reason}
                    when Transport =:= ssl, Sock =/= undefined ->
                    session_loop(handle_disconnect(
                        St, sock_reason_bin(Reason)));
                _Other ->
                    session_loop(St)
            after Timeout ->
                session_loop(session_tick(St))
            end
    end.

session_handle_stop(St) ->
    St1 = close_and_clear(St),
    _ = fail_all_pending(St1, {error, {retryable,
                                       <<"connect: connection closed">>}}),
    exit(normal).

session_handle_request(
    St, Caller, ReplyTo, Ref, Subject, Payload, Deadline) ->
    Now = now_ms(),
    case maps:get(retiring, St) of
        true ->
            reply_session(ReplyTo, Ref, {error, {retryable,
                                                  <<"connect: connection retired">>}}),
            St;
        false ->
            Phase = maps:get(phase, St),
            case Phase of
                failed_permanent ->
                    reply_session(ReplyTo, Ref,
                        {error, {permanent, maps:get(failed_reason, St)}}),
                    St;
                backoff ->
                    reply_session(ReplyTo, Ref,
                        {error, {retryable, <<"connect: reconnecting">>}}),
                    St;
                _ when Deadline =< Now ->
                    reply_session(ReplyTo, Ref, {error, timeout}),
                    St;
                _ ->
                    case maps:size(maps:get(pending, St))
                        >= ?SESSION_MAX_PENDING of
                        true ->
                            reply_session(ReplyTo, Ref,
                                {error, {retryable,
                                         <<"connection queue full">>}}),
                            St;
                        false ->
                            Mon = erlang:monitor(process, Caller),
                            Req = #{
                                from => ReplyTo,
                                mon => Mon,
                                subject => Subject,
                                payload => Payload,
                                deadline => Deadline,
                                sent => false
                            },
                            Pending2 = maps:put(
                                Ref, Req, maps:get(pending, St)),
                            Pmon2 = maps:put(Mon, Ref, maps:get(pmon, St)),
                            St1 = St#{pending => Pending2, pmon => Pmon2},
                            case Phase of
                                active ->
                                    send_nats_publish_now(St1, Ref);
                                _ ->
                                    Sendq2 = queue:in(
                                        Ref, maps:get(sendq, St1)),
                                    St1#{sendq => Sendq2}
                            end
                    end
            end
    end.

session_caller_down(St, Mon) ->
    case maps:take(Mon, maps:get(pmon, St)) of
        error ->
            St;
        {Ref, Pmon2} ->
            case maps:find(Ref, maps:get(pending, St)) of
                error ->
                    St#{pmon => Pmon2};
                {ok, Req} ->
                    case maps:get(sent, Req) of
                        false ->
                            St#{
                                pmon => Pmon2,
                                pending => maps:remove(
                                    Ref, maps:get(pending, St))
                            };
                        true ->
                            Req2 = Req#{from => undefined, mon => undefined},
                            St#{
                                pmon => Pmon2,
                                pending => maps:put(
                                    Ref, Req2, maps:get(pending, St))
                            }
                    end
            end
    end.

session_socket_data(St, Data) ->
    Buf = <<(maps:get(buf, St))/binary, Data/binary>>,
    St1 = St#{buf => Buf},
    case parse_session_lines(St1) of
        {ok, St2} ->
            case maps:get(sock, St2) of
                undefined ->
                    St2;
                Sock2 ->
                    Tr2 = maps:get(transport, St2),
                    case vectum_transport_ffi:sock_setopts(
                             Tr2, Sock2, [{active, once}]) of
                        ok ->
                            St2;
                        {error, Reason} ->
                            handle_disconnect(St2, sock_reason_bin(Reason))
                    end
            end;
        {stop, St2} ->
            St2;
        {error, Reason} ->
            handle_disconnect(St1, Reason)
    end.

parse_session_lines(St) ->
    Buf = maps:get(buf, St),
    case binary:match(Buf, <<"\r\n">>) of
        nomatch ->
            case control_line_too_long(Buf) of
                true -> {error, <<"protocol: control line too long">>};
                false -> {ok, St}
            end;
        {Pos, 2} when Pos > ?MAX_LINE_BYTES ->
            {error, <<"protocol: control line too long">>};
        {Pos, 2} ->
            Line = binary:part(Buf, 0, Pos),
            Rest = binary:part(Buf, Pos + 2, byte_size(Buf) - Pos - 2),
            St1 = St#{buf => Rest},
            case process_session_line(St1, Line) of
                {ok, St2} -> parse_session_lines(St2);
                {stop, St2} -> {stop, St2};
                {error, Reason} -> {error, Reason}
            end
    end.

process_session_line(St, <<"PING">>) ->
    session_send_pong(St);
process_session_line(St, <<"-ERR ", Err/binary>>) ->
    session_server_error(St, Err);
process_session_line(St, <<"-ERR">>) ->
    session_server_error(St, <<>>);
process_session_line(St, <<"INFO ", Json/binary>>) ->
    Max = parse_info_max(Json, maps:get(server_max, St)),
    session_info_phase(St#{server_max => Max});
process_session_line(St, <<"INFO">>) ->
    session_info_phase(St);
process_session_line(St, <<"+OK">>) ->
    {ok, St};
process_session_line(St, <<"PONG">>) ->
    session_pong(St);
process_session_line(St, <<>>) ->
    {ok, St};
process_session_line(_St, _Line) ->
    {error, <<"protocol: unexpected server line">>}.

session_send_pong(St) ->
    case maps:get(sock, St) of
        undefined ->
            {ok, St};
        _ ->
            case vectum_transport_ffi:sock_send_state(St, <<"PONG\r\n">>) of
                ok ->
                    {ok, St};
                {error, Reason} ->
                    {stop, handle_disconnect(St, sock_reason_bin(Reason))}
            end
    end.

session_info_phase(St) ->
    case maps:get(phase, St) of
        await_info ->
            Cfg = maps:get(cfg, St),
            ConnectJson = connect_json_parts(
                maps:get(token, Cfg),
                maps:get(username, Cfg),
                maps:get(password, Cfg)),
            Frame = iolist_to_binary([
                <<"CONNECT ">>, ConnectJson, <<"\r\nPING\r\n">>
            ]),
            case vectum_transport_ffi:sock_send_state(St, Frame) of
                ok ->
                    {ok, St#{phase => await_pong}};
                {error, Reason} ->
                    {stop, handle_disconnect(St, sock_reason_bin(Reason))}
            end;
        _ ->
            {ok, St}
    end.

session_pong(St) ->
    case maps:get(phase, St) of
        await_pong ->
            handshake_complete(St);
        active ->
            active_pong(St);
        _ ->
            {ok, St}
    end.

handshake_complete(St) ->
    Now = now_ms(),
    St1 = St#{
        phase => active,
        backoff_ms => ?RECONNECT_MIN_MS,
        keepalive_pending => false,
        keepalive_sent_at => 0,
        last_ping_at => Now,
        handshake_deadline => 0
    },
    St2 = flush_sendq(St1),
    case maps:get(phase, St2) of
        active -> {ok, St2};
        _ -> {stop, St2}
    end.

active_pong(St) ->
    case queue:out(maps:get(inflight, St)) of
        {empty, _} ->
            {ok, St};
        {{value, {keepalive, _SentAt}}, Q2} ->
            {ok, St#{
                inflight => Q2,
                keepalive_pending => false,
                keepalive_sent_at => 0
            }};
        {{value, {pub, Ref}}, Q2} ->
            St1 = St#{inflight => Q2},
            case maps:find(Ref, maps:get(pending, St1)) of
                error ->
                    {ok, St1};
                {ok, Req} ->
                    Now = now_ms(),
                    case Now >= maps:get(deadline, Req) of
                        true ->
                            St2 = close_and_clear(St1),
                            St3 = finish_pending(
                                St2, Ref, {error, timeout}),
                            St4 = fail_all_pending(St3, {error, {retryable,
                                <<"connect: response timeout">>}}),
                            {stop, enter_backoff(St4)};
                        false ->
                            St2 = finish_pending(St1, Ref, {ok, nil}),
                            {ok, St2}
                    end
            end
    end.

session_server_error(St, ErrRaw) ->
    Class = classify_server_error_typed(ErrRaw),
    case maps:get(phase, St) of
        await_info ->
            session_handshake_error(St, Class);
        await_pong ->
            session_handshake_error(St, Class);
        active ->
            session_active_error(St, Class);
        _ ->
            {ok, St}
    end.

session_handshake_error(St, Class) ->
    St1 = close_and_clear(St),
    case Class of
        {permanent, Clean} ->
            St2 = fail_all_pending(St1, {error, {permanent, Clean}}),
            {stop, St2#{
                phase => failed_permanent,
                failed_reason => Clean
            }};
        {retryable, Reason} ->
            St2 = fail_all_pending(St1, {error, {retryable, Reason}}),
            {stop, enter_backoff(St2)}
    end.

%% Active-phase server error handling. failed_permanent is reserved for
%% handshake authentication failures; an active connection must not be
%% poisoned for all subjects/credentials by a subject-scoped publish
%% permission error.
session_active_error(St, {permanent, Clean}) ->
    case is_publish_permission_error(Clean) of
        true ->
            %% The failed PUB may have been followed by its own PING/PONG
            %% barrier. Reply permanent to the oldest unconfirmed publish but
            %% leave its inflight placeholder in place so the PONG consumes
            %% that barrier instead of confirming a later publish. Keep the
            %% socket active: the server typically leaves it open and the
            %% session remains usable for other subjects.
            case oldest_unconfirmed_publish(St) of
                none ->
                    {ok, St};
                {ok, Ref} ->
                    St1 = finish_pending(
                        St, Ref, {error, {permanent, Clean}}),
                    {ok, St1}
            end;
        false ->
            %% Active connection-level auth errors are not a permanent session
            %% poison either: reconnect with backoff. If credentials are still
            %% rejected, the next handshake moves the session to
            %% failed_permanent through session_handshake_error/2.
            session_active_retryable(
                St, <<"protocol: ", Clean/binary>>)
    end;
session_active_error(St, {retryable, Reason}) ->
    session_active_retryable(St, Reason).

session_active_retryable(St, Reason) ->
    St1 = close_and_clear(St),
    St2 = case oldest_unconfirmed_publish(St1) of
        none ->
            fail_all_pending(St1, {error, {retryable, Reason}});
        {ok, Ref} ->
            StA = finish_pending(
                St1, Ref, {error, {retryable, Reason}}),
            fail_all_pending(StA, {error, {retryable,
                <<"connect: connection closed">>}})
    end,
    {stop, enter_backoff(St2)}.

is_publish_permission_error(Clean) ->
    Lower = unicode:characters_to_binary(string:lowercase(Clean)),
    binary:match(Lower, <<"permission">>) =/= nomatch
        andalso binary:match(Lower, <<"publish">>) =/= nomatch.

oldest_unconfirmed_publish(St) ->
    find_first_pub(
        queue:to_list(maps:get(inflight, St)),
        maps:get(pending, St)).

find_first_pub([], _Pending) ->
    none;
find_first_pub([{pub, Ref} | Rest], Pending) ->
    case maps:is_key(Ref, Pending) of
        true -> {ok, Ref};
        false -> find_first_pub(Rest, Pending)
    end;
find_first_pub([_ | Rest], Pending) ->
    find_first_pub(Rest, Pending).

send_nats_publish_now(St, Ref) ->
    case maps:find(Ref, maps:get(pending, St)) of
        error ->
            St;
        {ok, Req} ->
            Now = now_ms(),
            Deadline = maps:get(deadline, Req),
            case Deadline =< Now of
                true ->
                    finish_pending(St, Ref, {error, timeout});
                false ->
                    Payload = maps:get(payload, Req),
                    Size = byte_size(Payload),
                    Max = maps:get(server_max, St),
                    case Max > 0 andalso Size > Max of
                        true ->
                            finish_pending(St, Ref, {error, {permanent,
                                <<"payload exceeds server max_payload">>}});
                        false ->
                            Subject = maps:get(subject, Req),
                            Frame = iolist_to_binary([
                                <<"PUB ">>, Subject, <<" ">>,
                                integer_to_binary(Size), <<"\r\n">>,
                                Payload, <<"\r\nPING\r\n">>
                            ]),
                            case vectum_transport_ffi:sock_send_state_deadline(
                                     St, Frame, Deadline) of
                                ok ->
                                    Pending2 = maps:put(
                                        Ref, Req#{sent => true},
                                        maps:get(pending, St)),
                                    Inflight2 = queue:in(
                                        {pub, Ref}, maps:get(inflight, St)),
                                    St#{
                                        pending => Pending2,
                                        inflight => Inflight2
                                    };
                                {error, timeout} ->
                                    handle_publish_send_timeout(St, Ref);
                                {error, Reason} ->
                                    handle_disconnect_abortive(
                                        St, sock_reason_bin(Reason))
                            end
                    end
            end
    end.

flush_sendq(St) ->
    Refs = queue:to_list(maps:get(sendq, St)),
    St0 = St#{sendq => queue:new()},
    lists:foldl(fun(Ref, Acc) ->
        case maps:get(sock, Acc) of
            undefined ->
                Acc;
            _ ->
                case maps:get(phase, Acc) of
                    active ->
                        case maps:is_key(Ref, maps:get(pending, Acc)) of
                            true -> send_nats_publish_now(Acc, Ref);
                            false -> Acc
                        end;
                    _ ->
                        Acc
                end
        end
    end, St0, Refs).

session_tick(St) ->
    Now = now_ms(),
    case maps:get(phase, St) of
        backoff ->
            case Now >= maps:get(next_connect_at, St) of
                true -> session_connect(St);
                false -> St
            end;
        failed_permanent ->
            St;
        await_info ->
            session_tick_handshake(St, Now);
        await_pong ->
            session_tick_handshake(St, Now);
        active ->
            session_tick_active(St, Now)
    end.

session_tick_handshake(St, Now) ->
    St1 = expire_queued_pending(St, Now),
    case maps:get(phase, St1) of
        Phase when Phase =:= await_info; Phase =:= await_pong ->
            Deadline = maps:get(handshake_deadline, St1),
            case Now >= Deadline of
                false ->
                    St1;
                true ->
                    MaxPending = max_pending_deadline(St1),
                    case MaxPending > Now of
                        true ->
                            St1#{handshake_deadline => MaxPending};
                        false ->
                            handle_disconnect(St1, <<"connect: timeout">>)
                    end
            end;
        _ ->
            St1
    end.

session_tick_active(St, Now) ->
    St1 = expire_queued_pending(St, Now),
    Pending = maps:get(pending, St1),
    SentExpired = [
        Ref
        || {Ref, Req} <- maps:to_list(Pending),
           maps:get(sent, Req) =:= true,
           maps:get(deadline, Req) =< Now
    ],
    case SentExpired of
        [_ | _] ->
            St2 = lists:foldl(fun(Ref, Acc) ->
                finish_pending(Acc, Ref, {error, timeout})
            end, St1, SentExpired),
            St3 = close_and_clear(St2),
            St4 = fail_all_pending(St3, {error, {retryable,
                <<"connect: response timeout">>}}),
            enter_backoff(St4);
        [] ->
            session_tick_keepalive(St1, Now)
    end.

session_tick_keepalive(St, Now) ->
    KeepPending = maps:get(keepalive_pending, St),
    KeepSentAt = maps:get(keepalive_sent_at, St),
    case KeepPending
        andalso (Now - KeepSentAt) >= ?KEEPALIVE_PONG_TIMEOUT_MS of
        true ->
            handle_disconnect(St, <<"connect: ping timeout">>);
        false ->
            LastPing = maps:get(last_ping_at, St),
            case (not KeepPending)
                andalso (Now - LastPing) >= ?KEEPALIVE_PING_MS of
                true ->
                    case vectum_transport_ffi:sock_send_state(
                             St, <<"PING\r\n">>) of
                        ok ->
                            Inflight2 = queue:in(
                                {keepalive, Now}, maps:get(inflight, St)),
                            St#{
                                inflight => Inflight2,
                                keepalive_pending => true,
                                keepalive_sent_at => Now,
                                last_ping_at => Now
                            };
                        {error, Reason} ->
                            handle_disconnect(St, sock_reason_bin(Reason))
                    end;
                false ->
                    St
            end
    end.

expire_queued_pending(St, Now) ->
    Pending = maps:get(pending, St),
    Expired = [
        Ref
        || {Ref, Req} <- maps:to_list(Pending),
           maps:get(sent, Req) =:= false,
           maps:get(deadline, Req) =< Now
    ],
    lists:foldl(fun(Ref, Acc) ->
        finish_pending(Acc, Ref, {error, timeout})
    end, St, Expired).

max_pending_deadline(St) ->
    lists:foldl(fun({_Ref, Req}, Max) ->
        erlang:max(Max, maps:get(deadline, Req))
    end, 0, maps:to_list(maps:get(pending, St))).

session_connect(St) ->
    Cfg = maps:get(cfg, St),
    case vectum_transport_ffi:connect_broker(
             Cfg, ?SESSION_CONNECT_TIMEOUT_MS, 5000) of
        {error, Reason} ->
            Err = connect_error_result(Reason),
            St1 = fail_all_pending(St, Err),
            enter_backoff(St1);
        {ok, Tr, Sock} ->
            Now = now_ms(),
            St1 = St#{
                transport => Tr,
                sock => Sock,
                buf => <<>>,
                server_max => 0,
                phase => await_info,
                handshake_deadline => Now + ?HANDSHAKE_TIMEOUT_MS,
                handshake_started => Now,
                next_connect_at => 0
            },
            case vectum_transport_ffi:sock_setopts(
                     Tr, Sock, [{active, once}]) of
                ok ->
                    St1;
                {error, SetOptReason} ->
                    vectum_transport_ffi:close_sock(Tr, Sock),
                    St2 = close_and_clear(St1),
                    St3 = fail_all_pending(St2, {error, {retryable,
                        sock_reason_bin(SetOptReason)}}),
                    enter_backoff(St3)
            end
    end.

connect_error_result(Reason) ->
    case vectum_transport_ffi:publish_connect_error(Reason) of
        timeout -> {error, timeout};
        {retryable, Bin} -> {error, {retryable, Bin}}
    end.

handle_disconnect(St, ReasonBin) ->
    St1 = close_and_clear(St),
    St2 = fail_all_pending(St1, {error, {retryable, ReasonBin}}),
    enter_backoff(St2).

%% A send timeout may leave a partial PUB/PING frame on the socket (or the
%% kernel auto-closed it via send_timeout_close), so never reuse the stream:
%% fail the timed-out publish with Timeout, abortively close, and let the
%% remaining pending requests retry after reconnect.
handle_publish_send_timeout(St, Ref) ->
    St1 = finish_pending(St, Ref, {error, timeout}),
    St2 = close_and_clear_abortive(St1),
    St3 = fail_all_pending(St2, {error, {retryable,
        <<"connect: timeout">>}}),
    enter_backoff(St3).

handle_disconnect_abortive(St, ReasonBin) ->
    St1 = close_and_clear_abortive(St),
    St2 = fail_all_pending(St1, {error, {retryable, ReasonBin}}),
    enter_backoff(St2).

close_and_clear_abortive(St) ->
    close_session_socket_abortive(St),
    St#{sock => undefined, transport => undefined, buf => <<>>}.

close_session_socket_abortive(St) ->
    case maps:get(sock, St) of
        undefined ->
            ok;
        Sock ->
            vectum_transport_ffi:close_sock_abortive(
                maps:get(transport, St), Sock)
    end.

enter_backoff(St) ->
    Delay = maps:get(backoff_ms, St),
    Next = now_ms() + Delay,
    NewBackoff = vectum_transport_ffi:increase_backoff(
        Delay, ?RECONNECT_MAX_MS),
    St#{
        phase => backoff,
        sock => undefined,
        transport => undefined,
        buf => <<>>,
        pending => maps:get(pending, St),
        sendq => queue:new(),
        inflight => queue:new(),
        keepalive_pending => false,
        keepalive_sent_at => 0,
        next_connect_at => Next,
        backoff_ms => NewBackoff,
        handshake_deadline => 0
    }.

close_and_clear(St) ->
    close_session_socket(St),
    St#{sock => undefined, transport => undefined, buf => <<>>}.

close_session_socket(St) ->
    case maps:get(sock, St) of
        undefined ->
            ok;
        Sock ->
            vectum_transport_ffi:close_sock(maps:get(transport, St), Sock)
    end.

fail_all_pending(St, Result) ->
    Pending = maps:get(pending, St),
    St1 = maps:fold(fun(Ref, Req, Acc) ->
        Mon = maps:get(mon, Req),
        case Mon of
            undefined -> ok;
            _ -> _ = erlang:demonitor(Mon, [flush]), ok
        end,
        case maps:get(from, Req) of
            undefined -> ok;
            From -> From ! {session_reply, Ref, Result}
        end,
        Acc
    end, St, Pending),
    St1#{
        pending => #{},
        pmon => #{},
        sendq => queue:new(),
        inflight => queue:new(),
        keepalive_pending => false,
        keepalive_sent_at => 0
    }.

finish_pending(St, Ref, Result) ->
    case maps:take(Ref, maps:get(pending, St)) of
        error ->
            St;
        {Req, Pending2} ->
            Mon = maps:get(mon, Req),
            Pmon2 = case Mon of
                undefined -> maps:get(pmon, St);
                _ ->
                    _ = erlang:demonitor(Mon, [flush]),
                    maps:remove(Mon, maps:get(pmon, St))
            end,
            case maps:get(from, Req) of
                undefined -> ok;
                From -> From ! {session_reply, Ref, Result}
            end,
            St#{pending => Pending2, pmon => Pmon2}
    end.

reply_session(From, Ref, Result) ->
    From ! {session_reply, Ref, Result},
    ok.

session_timeout(St) ->
    Now = now_ms(),
    case maps:get(phase, St) of
        backoff ->
            erlang:max(maps:get(next_connect_at, St) - Now, 0);
        failed_permanent ->
            60000;
        await_info ->
            handshake_timeout(St, Now);
        await_pong ->
            handshake_timeout(St, Now);
        active ->
            active_timeout(St, Now)
    end.

handshake_timeout(St, Now) ->
    PendingTimes = [
        maps:get(deadline, Req) - Now
        || {_Ref, Req} <- maps:to_list(maps:get(pending, St))
    ],
    Candidates = [maps:get(handshake_deadline, St) - Now | PendingTimes],
    clamp_timeout(min_timeout(Candidates, 60000)).

active_timeout(St, Now) ->
    PendingTimes = [
        maps:get(deadline, Req) - Now
        || {_Ref, Req} <- maps:to_list(maps:get(pending, St))
    ],
    KeepTime = case maps:get(keepalive_pending, St) of
        true ->
            (maps:get(keepalive_sent_at, St)
                + ?KEEPALIVE_PONG_TIMEOUT_MS) - Now;
        false ->
            (maps:get(last_ping_at, St)
                + ?KEEPALIVE_PING_MS) - Now
    end,
    clamp_timeout(min_timeout([KeepTime | PendingTimes], 60000)).

min_timeout([], Default) ->
    Default;
min_timeout(List, Default) ->
    min(Default, lists:min(List)).

clamp_timeout(T) when T < 0 -> 0;
clamp_timeout(T) when T > 4294967295 -> 4294967295;
clamp_timeout(T) -> T.

parse_info_max(Json, Default) ->
    case catch json:decode(Json) of
        #{<<"max_payload">> := Max} when is_integer(Max), Max > 0 ->
            Max;
        _ ->
            Default
    end.

sock_reason_bin(Reason) ->
    iolist_to_binary([
        <<"connect: ">>, vectum_transport_ffi:format_reason(Reason)
    ]).

now_ms() ->
    vectum_transport_ffi:now_ms().
