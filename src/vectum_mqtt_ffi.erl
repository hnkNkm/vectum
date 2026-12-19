-module(vectum_mqtt_ffi).
-export([
    source_start/9,
    source_close/1,
    source_set_max_bytes/2,
    source_resume/1,
    source_is_alive/1,
    source_ack/3,
    notify_worker/2,
    publish/10,
    session_start/6,
    session_publish/6,
    session_retire/1,
    session_stop/1,
    session_max_pending/0,
    session_pending/1,
    encode_remaining_length/1,
    decode_remaining_length/1,
    encode_publish/6,
    decode_packet/1
]).

%% Minimal MQTT 3.1.1 client used by vectum/mqtt_source.gleam and
%% vectum/delivery.gleam. No external dependencies: gen_tcp/ssl only.
%%
%% Supported scope:
%%   - CONNECT (clean session, client id, optional username/password, keepalive)
%%   - CONNACK (auth/permission failures => permanent, others retryable)
%%   - SUBSCRIBE / SUBACK (single topic filter, QoS 0/1)
%%   - PUBLISH / PUBACK (QoS 0/1), PINGREQ / PINGRESP, DISCONNECT
%%   - partial/coalesced TCP frame parsing, bounded frame size
%%   - reconnect with capped exponential backoff (500..5000ms) + resubscribe
%%   - owner monitoring / clean close
%%
%% Out of scope: MQTT 5, QoS 2, persistent sessions, wills. Inbound QoS 1
%% delivery is acknowledged only when the owner calls source_ack/3, allowing
%% vectum's worker to persist the event before PUBACK.
%%
%% Owner events are sent as:
%%   {mqtt_event, Type, A, B, C, D, E, F, G}
%% Types (see mqtt_source.gleam):
%%   <<"connected">>        A=Broker
%%   <<"disconnected">>     A=Reason
%%   <<"reconnecting">>     A=Reason, F=BackoffMs
%%   <<"error">>            A=Reason
%%   <<"message">>          A=Topic, B=Payload, C=Qos, D=Retain, E=PacketId,
%%                          F=Size, G=Generation
%%   <<"message_too_large">> A=Topic, C=Qos, D=Retain, E=PacketId, F=Size,
%%                          G=Generation
%%   <<"message_invalid">>  A=Topic, B=Reason, C=Qos, D=Retain, E=PacketId,
%%                          F=Size, G=Generation
%%
%% Error binaries never include credentials.
%% publish/10 returns {ok, nil} | {error, timeout} |
%% {error, {permanent, Reason}} | {error, {retryable, Reason}}.
%% Source API errors remain binary strings for compatibility.

-define(CONNECT_TIMEOUT_MS, 2000).
-define(HANDSHAKE_TIMEOUT_MS, 3000).
-define(RECONNECT_MIN_MS, 500).
-define(RECONNECT_MAX_MS, 5000).
-define(HANDSHAKE_FRAME_LIMIT, 65536).
-define(HANDSHAKE_PRE_SUBACK_BYTES_LIMIT, ?HANDSHAKE_FRAME_LIMIT).
-define(HANDSHAKE_PRE_SUBACK_FRAMES_LIMIT, 1024).
-define(MQTT_MAX_TOPIC_BYTES, 65535).
-define(KEEPALIVE_TICK_MS, 200).

%% ------------------------------------------------------------------
%% Worker / source connection API
%% ------------------------------------------------------------------

source_start(Broker, Username, Password, ClientId, Topic, Qos, Keepalive,
             MaxBytes, Owner)
    when is_binary(Broker), is_binary(Username), is_binary(Password),
         is_binary(ClientId), is_binary(Topic), is_integer(Qos),
         is_integer(Keepalive), is_integer(MaxBytes), is_pid(Owner),
         byte_size(Username) =< 65535, byte_size(Password) =< 65535,
         byte_size(ClientId) =< 65535, byte_size(Topic) =< 65535 ->
    case vectum_transport_ffi:parse_broker(
             Broker,
             [{<<"mqtt">>, tcp, 1883}, {<<"mqtts">>, ssl, 8883}],
             invalid) of
        {error, Reason} ->
            {error, Reason};
        {ok, Transport, Host, Port} ->
            EffectiveId = ensure_client_id(<<"vectum-src-">>, ClientId),
            Pid = spawn(fun() ->
                MonRef = erlang:monitor(process, Owner),
                Cfg = #{
                    broker => Broker,
                    transport => Transport,
                    host => Host,
                    port => Port,
                    username => Username,
                    password => Password,
                    client_id => EffectiveId,
                    topic => Topic,
                    qos => Qos,
                    keepalive => Keepalive,
                    max_bytes => MaxBytes,
                    owner => Owner,
                    owner_mon => MonRef
                },
                source_loop(Cfg, ?RECONNECT_MIN_MS)
            end),
            {ok, Pid}
    end;
source_start(_, _, _, _, _, _, _, _, _) ->
    {error, <<"invalid arguments">>}.

source_close(Pid) ->
    vectum_transport_ffi:source_close(Pid).

source_set_max_bytes(Pid, MaxBytes) ->
    vectum_transport_ffi:source_set_max_bytes(Pid, MaxBytes).

source_resume(Pid) ->
    vectum_transport_ffi:source_resume(Pid).

source_is_alive(Pid) ->
    vectum_transport_ffi:source_is_alive(Pid).

source_ack(Pid, Gen, PacketId)
    when is_pid(Pid), is_integer(Gen), is_integer(PacketId) ->
    Pid ! {mqtt_ack, Gen, PacketId},
    nil;
source_ack(_, _, _) ->
    nil.

notify_worker(Pid, Command) ->
    vectum_transport_ffi:notify_worker(Pid, Command).

%% ------------------------------------------------------------------
%% Source connection loop
%% ------------------------------------------------------------------

source_loop(Cfg, Backoff) ->
    Owner = maps:get(owner, Cfg),
    case erlang:is_process_alive(Owner) of
        false ->
            exit(normal);
        true ->
            case vectum_transport_ffi:connect_broker(Cfg, ?CONNECT_TIMEOUT_MS) of
                {error, Reason} ->
                    send_event(Owner, <<"disconnected">>, Reason,
                               <<>>, 0, 0, 0, 0, 0),
                    reconnect_wait(Cfg, vectum_transport_ffi:increase_backoff(Backoff, ?RECONNECT_MAX_MS), Reason);
                {ok, Transport, Sock} ->
                    case source_handshake(Cfg, Transport, Sock) of
                        {ok, Rest} ->
                            Broker = maps:get(broker, Cfg),
                            send_event(Owner, <<"connected">>, Broker,
                                       <<>>, 0, 0, 0, 0, 0),
                            Gen = erlang:unique_integer([positive, monotonic]),
                            St0 = #{
                                transport => Transport,
                                sock => Sock,
                                owner => Owner,
                                max_bytes => maps:get(max_bytes, Cfg),
                                keepalive_ms => maps:get(keepalive, Cfg) * 1000,
                                buf => Rest,
                                discard => 0,
                                last_sent => vectum_transport_ffi:now_ms(),
                                awaiting_ping => false,
                                ping_sent_at => 0,
                                gen => Gen,
                                pending => #{},
                                paused_check => true
                            },
                            Result = case parse_frames(St0) of
                                {ok, St1} ->
                                    active_loop(St1, Cfg);
                                {paused, St1} ->
                                    paused_receive(St1, Cfg);
                                {error, Reason1} ->
                                    send_event(Owner, <<"error">>, Reason1,
                                               <<>>, 0, 0, 0, 0, 0),
                                    {disconnected, Reason1}
                            end,
                            case Result of
                                {stop, _StopReason} ->
                                    _ = send_disconnect(Transport, Sock),
                                    vectum_transport_ffi:close_sock(Transport, Sock),
                                    exit(normal);
                                {disconnected, Reason2} ->
                                    _ = send_disconnect(Transport, Sock),
                                    vectum_transport_ffi:close_sock(Transport, Sock),
                                    send_event(Owner, <<"disconnected">>, Reason2,
                                               <<>>, 0, 0, 0, 0, 0),
                                    reconnect_wait(Cfg, ?RECONNECT_MIN_MS, Reason2)
                            end;
                        {error, Reason} ->
                            vectum_transport_ffi:close_sock(Transport, Sock),
                            send_event(Owner, <<"error">>, Reason,
                                       <<>>, 0, 0, 0, 0, 0),
                            send_event(Owner, <<"disconnected">>, Reason,
                                       <<>>, 0, 0, 0, 0, 0),
                            reconnect_wait(Cfg, vectum_transport_ffi:increase_backoff(Backoff, ?RECONNECT_MAX_MS), Reason)
                    end
            end
    end.

reconnect_wait(Cfg, Backoff, Reason) ->
    Owner = maps:get(owner, Cfg),
    OwnerMon = maps:get(owner_mon, Cfg),
    send_event(Owner, <<"reconnecting">>, Reason, <<>>, 0, 0, 0, Backoff, 0),
    receive
        stop ->
            exit(normal);
        {'DOWN', OwnerMon, process, _, _} ->
            exit(normal);
        {set_max_bytes, NewMax} ->
            reconnect_wait(Cfg#{max_bytes => NewMax}, Backoff, Reason);
        {mqtt_ack, _, _} ->
            reconnect_wait(Cfg, Backoff, Reason)
    after Backoff ->
        source_loop(Cfg, Backoff)
    end.

%% ------------------------------------------------------------------
%% Connection / handshake
%% ------------------------------------------------------------------

source_handshake(Cfg, Transport, Sock) ->
    Deadline = vectum_transport_ffi:now_ms() + ?HANDSHAKE_TIMEOUT_MS,
    Connect = encode_connect(Cfg),
    case vectum_transport_ffi:sock_send(Transport, Sock, Connect) of
        ok ->
            case recv_frame(Transport, Sock, <<>>, Deadline,
                            ?HANDSHAKE_FRAME_LIMIT) of
                {ok, 2, _Flags, Body, Rest} ->
                    case parse_connack(Body) of
                        ok ->
                            PacketId = 1,
                            Topic = maps:get(topic, Cfg),
                            Qos = maps:get(qos, Cfg),
                            Sub = encode_subscribe(PacketId, Topic, Qos),
                            case vectum_transport_ffi:sock_send(Transport, Sock, Sub) of
                                ok ->
                                    recv_suback(Transport, Sock, Rest,
                                                Deadline, PacketId, Qos,
                                                [], 0, 0);
                                {error, Reason} ->
                                    {error, iolist_to_binary(
                                        [<<"connect: ">>, vectum_transport_ffi:format_reason(Reason)])}
                            end;
                        {error, Reason} ->
                            {error, Reason}
                    end;
                {ok, _, _, _, _} ->
                    {error, <<"protocol: expected CONNACK">>};
                {error, Reason} ->
                    {error, Reason}
            end;
        {error, Reason} ->
            {error, iolist_to_binary([<<"connect: ">>, vectum_transport_ffi:format_reason(Reason)])}
    end.

%% Wait for the SUBACK while retaining any valid PUBLISH frames the broker
%% sent before it (MQTT brokers may deliver matching messages concurrently
%% with SUBACK). Buffered frames are replayed in order through the normal
%% active parser after the handshake so QoS/ACK/oversize handling is shared.
%% The aggregate pre-SUBACK buffer is bounded by total PUBLISH body bytes
%% and frame count so a broken/malicious broker cannot pin unbounded memory
%% during the handshake.
recv_suback(Transport, Sock, Buf, Deadline, PacketId, Qos, Buffered,
            BufferedBytes, BufferedCount) ->
    case recv_frame(Transport, Sock, Buf, Deadline,
                    ?HANDSHAKE_FRAME_LIMIT) of
        {ok, 9, _SubFlags, SubBody, Rest2} ->
            case parse_suback(SubBody, PacketId, Qos, Rest2) of
                {ok, Rest3} ->
                    Replay = case Buffered of
                        [] -> Rest3;
                        _ -> iolist_to_binary(
                                 [lists:reverse(Buffered), Rest3])
                    end,
                    {ok, Replay};
                {error, Reason} ->
                    {error, Reason}
            end;
        {ok, 3, Flags, Body, Rest2} ->
            NextBytes = BufferedBytes + byte_size(Body),
            NextCount = BufferedCount + 1,
            case NextBytes > ?HANDSHAKE_PRE_SUBACK_BYTES_LIMIT
                orelse NextCount > ?HANDSHAKE_PRE_SUBACK_FRAMES_LIMIT of
                true ->
                    {error, <<"protocol: pre-SUBACK buffer too large">>};
                false ->
                    Publish = make_packet(3, Flags, Body),
                    recv_suback(Transport, Sock, Rest2, Deadline, PacketId,
                                Qos, [Publish | Buffered], NextBytes,
                                NextCount)
            end;
        {ok, _, _, _, _} ->
            {error, <<"protocol: expected SUBACK">>};
        {error, Reason} ->
            {error, Reason}
    end.

parse_connack(Body) ->
    case parse_connack_typed(Body) of
        ok -> ok;
        {error, {permanent, Reason}} ->
            {error, <<"permanent: ", Reason/binary>>};
        {error, {retryable, Reason}} ->
            {error, Reason}
    end.

parse_connack_typed(<<_AckFlags:8, Code:8, _/binary>>) ->
    case Code of
        0 -> ok;
        1 -> {error, {retryable, <<"connack: unacceptable protocol version">>}};
        2 -> {error, {retryable, <<"connack: identifier rejected">>}};
        3 -> {error, {retryable, <<"connack: server unavailable">>}};
        4 -> {error, {permanent, <<"connack: bad username or password">>}};
        5 -> {error, {permanent, <<"connack: not authorized">>}};
        _ ->
            {error, {retryable, iolist_to_binary([<<"connack: return code ">>,
                                                  integer_to_binary(Code)])}}
    end;
parse_connack_typed(_) ->
    {error, {retryable, <<"protocol: malformed CONNACK">>}}.

parse_suback(<<PacketId:16/big, Codes/binary>>, ExpectedId, RequestedQos, Rest) ->
    case PacketId == ExpectedId of
        false ->
            {error, <<"protocol: mismatched SUBACK packet id">>};
        true ->
            case Codes of
                <<Code, _/binary>> when Code =:= 0; Code =:= 1 ->
                    case Code =< RequestedQos of
                        true -> {ok, Rest};
                        false ->
                            {error, <<"protocol: SUBACK granted higher QoS than requested">>}
                    end;
                <<16#80, _/binary>> ->
                    {error, <<"permanent: subscribe rejected">>};
                <<Code, _/binary>> ->
                    {error, iolist_to_binary([<<"protocol: invalid SUBACK code ">>,
                                              integer_to_binary(Code)])};
                <<>> ->
                    {error, <<"protocol: malformed SUBACK">>}
            end
    end;
parse_suback(_, _, _, _) ->
    {error, <<"protocol: malformed SUBACK">>}.

recv_frame(Transport, Sock, Buf, Deadline, Limit) ->
    case parse_fixed_header(Buf) of
        {ok, _Type, _Flags, Len, _AfterRl} when Len > Limit ->
            {error, <<"protocol: frame too large">>};
        {ok, Type, Flags, Len, AfterRl} ->
            case byte_size(AfterRl) >= Len of
                true ->
                    <<Body:Len/binary, Rest/binary>> = AfterRl,
                    {ok, Type, Flags, Body, Rest};
                false ->
                    recv_more(Transport, Sock, Buf, Deadline, Limit)
            end;
        more ->
            recv_more(Transport, Sock, Buf, Deadline, Limit);
        {error, Reason} ->
            {error, Reason}
    end.

recv_more(Transport, Sock, Buf, Deadline, Limit) ->
    Rem = Deadline - vectum_transport_ffi:now_ms(),
    case Rem =< 0 of
        true ->
            {error, <<"timeout">>};
        false ->
            case vectum_transport_ffi:sock_recv(Transport, Sock, 0, Rem) of
                {ok, Data} ->
                    recv_frame(Transport, Sock, <<Buf/binary, Data/binary>>,
                               Deadline, Limit);
                {error, timeout} ->
                    {error, <<"timeout">>};
                {error, closed} ->
                    {error, <<"connect: connection closed">>};
                {error, Reason} ->
                    {error, iolist_to_binary(
                        [<<"connect: ">>, vectum_transport_ffi:format_reason(Reason)])}
            end
    end.

%% ------------------------------------------------------------------
%% Active connection loop
%% ------------------------------------------------------------------

active_loop(St0, Cfg) ->
    St = St0#{paused_check => true},
    arm_or_pause(St, Cfg).

%% Pause socket reads when the owner worker's mailbox is above the high
%% watermark. Not re-arming {active, once} keeps further frames in the
%% socket/kernel buffer, preserving FIFO order and lossless parsing.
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
    Now = vectum_transport_ffi:now_ms(),
    case keepalive_due(St, Now) of
        true ->
            keepalive(St, Cfg);
        false ->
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
                {mqtt_ack, Gen, PacketId} ->
                    case handle_ack(St, Gen, PacketId) of
                        {ok, St2} ->
                            active_receive(St2, Cfg);
                        {error, Reason} ->
                            {disconnected, vectum_transport_ffi:format_reason(Reason)}
                    end;
                _Other ->
                    active_receive(St, Cfg)
            after keepalive_timeout(St, Now) ->
                keepalive(St, Cfg)
            end
    end.

%% Paused loop: stop / owner death / max_bytes / MQTT PUBACKs and keepalive
%% ticks remain live. Resume only when the worker signals progress and the
%% mailbox is at or below the low watermark (or a bounded timer check sees
%% that). PINGRESP cannot be read while paused, so do not time out an
%% already outstanding PINGREQ; keep sending PINGREQ when idle to remain
%% alive from the broker's perspective.
paused_receive(St, Cfg) ->
    Now = vectum_transport_ffi:now_ms(),
    case paused_ping_due(St, Now) of
        true ->
            paused_keepalive(St, Cfg);
        false ->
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
                {mqtt_ack, Gen, PacketId} ->
                    case handle_ack(St, Gen, PacketId) of
                        {ok, St2} ->
                            paused_receive(St2, Cfg);
                        {error, Reason} ->
                            {disconnected, vectum_transport_ffi:format_reason(Reason)}
                    end;
                _Other ->
                    paused_receive(St, Cfg)
            after paused_timeout(St, Now) ->
                case vectum_transport_ffi:source_should_resume(Owner) of
                    true ->
                        resume_from_pause(St, Cfg);
                    false ->
                        paused_keepalive(St, Cfg)
                end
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
            send_event(Owner, <<"error">>, Reason, <<>>, 0, 0, 0, 0, 0),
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
            send_event(Owner, <<"error">>, Reason, <<>>, 0, 0, 0, 0, 0),
            {disconnected, Reason}
    end.

%% Paused mode intentionally suppresses PINGRESP timeouts because socket
%% reads are stopped. On resume, give the outstanding PINGREQ a fresh timeout
%% window from now so an old paused ping cannot trigger an immediate spurious
%% disconnect before queued PINGRESP frames are read; if no PINGRESP arrives,
%% active keepalive still enforces the PongTimeout from this point.
resume_keepalive(St) ->
    case maps:get(awaiting_ping, St) of
        true -> St#{ping_sent_at => vectum_transport_ffi:now_ms()};
        false -> St
    end.

handle_ack(St, Gen, PacketId) ->
    Pending = maps:get(pending, St),
    case maps:get(gen, St) =:= Gen andalso maps:is_key(PacketId, Pending) of
        true ->
            case vectum_transport_ffi:sock_send_state(St, puback_packet(PacketId)) of
                ok ->
                    {ok, St#{
                        pending => maps:remove(PacketId, Pending),
                        last_sent => vectum_transport_ffi:now_ms()
                    }};
                {error, Reason} ->
                    {error, Reason}
            end;
        false ->
            {ok, St}
    end.

keepalive_due(St, Now) ->
    KeepAlive = maps:get(keepalive_ms, St),
    case KeepAlive > 0 of
        false ->
            false;
        true ->
            case maps:get(awaiting_ping, St) of
                true ->
                    (Now - maps:get(ping_sent_at, St)) >= max(1000, KeepAlive);
                false ->
                    (Now - maps:get(last_sent, St)) >= KeepAlive
            end
    end.

%% Absolute time until the next keepalive PINGREQ or outstanding PONG
%% timeout; unlike a fixed relative `after 200`, continuous inbound traffic
%% cannot postpone the deadline.
keepalive_timeout(St, Now) ->
    KeepAlive = maps:get(keepalive_ms, St),
    case KeepAlive > 0 of
        false ->
            ?KEEPALIVE_TICK_MS;
        true ->
            Deadline = case maps:get(awaiting_ping, St) of
                true -> maps:get(ping_sent_at, St) + max(1000, KeepAlive);
                false -> maps:get(last_sent, St) + KeepAlive
            end,
            max(Deadline - Now, 0)
    end.

paused_ping_due(St, Now) ->
    KeepAlive = maps:get(keepalive_ms, St),
    KeepAlive > 0
        andalso (Now - maps:get(last_sent, St)) >= KeepAlive.

paused_timeout(St, Now) ->
    KeepAlive = maps:get(keepalive_ms, St),
    case KeepAlive > 0 of
        false ->
            ?KEEPALIVE_TICK_MS;
        true ->
            min(?KEEPALIVE_TICK_MS,
                max(maps:get(last_sent, St) + KeepAlive - Now, 0))
    end.

keepalive(St, Cfg) ->
    Now = vectum_transport_ffi:now_ms(),
    KeepAlive = maps:get(keepalive_ms, St),
    Awaiting = maps:get(awaiting_ping, St),
    PingSentAt = maps:get(ping_sent_at, St),
    PongTimeout = max(1000, KeepAlive),
    case Awaiting andalso (Now - PingSentAt) >= PongTimeout of
        true ->
            {disconnected, <<"ping timeout">>};
        false ->
            ShouldPing = (not Awaiting) andalso KeepAlive > 0
                andalso (Now - maps:get(last_sent, St)) >= KeepAlive,
            case ShouldPing of
                true ->
                    case vectum_transport_ffi:sock_send_state(St, <<16#C0, 0>>) of
                        ok ->
                            active_receive(St#{
                                awaiting_ping => true,
                                ping_sent_at => Now,
                                last_sent => Now
                            }, Cfg);
                        {error, Reason} ->
                            {disconnected, vectum_transport_ffi:format_reason(Reason)}
                    end;
                false ->
                    active_receive(St, Cfg)
            end
    end.

paused_keepalive(St, Cfg) ->
    Now = vectum_transport_ffi:now_ms(),
    KeepAlive = maps:get(keepalive_ms, St),
    %% Keep sending PINGREQ on every keepalive interval while paused, even
    %% if an earlier PINGRESP is still unread in the socket buffer. PONG
    %% timeout enforcement stays suppressed until resume.
    ShouldPing = KeepAlive > 0
        andalso (Now - maps:get(last_sent, St)) >= KeepAlive,
    case ShouldPing of
        true ->
            case vectum_transport_ffi:sock_send_state(St, <<16#C0, 0>>) of
                ok ->
                    paused_receive(St#{
                        awaiting_ping => true,
                        ping_sent_at => Now,
                        last_sent => Now
                    }, Cfg);
                {error, Reason} ->
                    {disconnected, vectum_transport_ffi:format_reason(Reason)}
            end;
        false ->
            paused_receive(St, Cfg)
    end.

%% ------------------------------------------------------------------
%% Stream parser (partial / coalesced frames, bounded oversize discard)
%% ------------------------------------------------------------------

handle_data(St, Data) ->
    Discard = maps:get(discard, St),
    Buf = maps:get(buf, St),
    case Discard of
        0 ->
            parse_frames(St#{buf => <<Buf/binary, Data/binary>>});
        N ->
            Size = byte_size(Data),
            case Size < N of
                true ->
                    {ok, St#{discard => N - Size}};
                false ->
                    <<_:N/binary, Tail/binary>> = Data,
                    parse_frames(St#{discard => 0,
                                     buf => <<Buf/binary, Tail/binary>>})
            end
    end.

parse_frames(St) ->
    case should_pause_parse(St) of
        true ->
            {paused, St};
        false ->
            parse_frames_step(St)
    end.

should_pause_parse(St) ->
    maps:get(paused_check, St, false)
        andalso vectum_transport_ffi:source_should_pause(maps:get(owner, St)).

parse_frames_step(St) ->
    Buf = maps:get(buf, St),
    case parse_fixed_header(Buf) of
        more ->
            {ok, St};
        {error, Reason} ->
            {error, Reason};
        {ok, Type, Flags, Len, AfterRl} ->
            Limit = frame_limit(St),
            case {Type, Len > Limit} of
                {3, true} ->
                    case handle_large_publish(St, Flags, Len, AfterRl) of
                        {ok, St2} ->
                            parse_frames(St2);
                        {more, St2} ->
                            {ok, St2};
                        {error, Reason} ->
                            {error, Reason}
                    end;
                {_, true} ->
                    {error, <<"protocol: frame too large">>};
                {_, false} ->
                    case byte_size(AfterRl) >= Len of
                        false ->
                            {ok, St};
                        true ->
                            <<Body:Len/binary, Tail/binary>> = AfterRl,
                            St2 = St#{buf => Tail},
                            case process_frame(St2, Type, Flags, Body) of
                                {ok, St3} ->
                                    parse_frames(St3);
                                {error, Reason} ->
                                    {error, Reason}
                            end
                    end
            end
    end.

frame_limit(St) ->
    maps:get(max_bytes, St) + ?MQTT_MAX_TOPIC_BYTES + 4.

handle_large_publish(St, Flags, Len, AfterRl) ->
    Qos = (Flags bsr 1) band 3,
    RetainInt = Flags band 1,
    case Qos of
        2 ->
            {error, <<"protocol: QoS 2 is not supported">>};
        3 ->
            {error, <<"protocol: invalid QoS 3">>};
        _ ->
            case AfterRl of
                <<TLen:16/big, _/binary>> when TLen > 0 ->
                    PacketIdBytes = case Qos > 0 of true -> 2; false -> 0 end,
                    VarHeaderBytes = 2 + TLen + PacketIdBytes,
                    Size = Len - VarHeaderBytes,
                    case Size >= 0 of
                        false ->
                            {error, <<"protocol: malformed PUBLISH">>};
                        true ->
                            case byte_size(AfterRl) >= VarHeaderBytes of
                                false ->
                                    {more, St};
                                true ->
                                    TopicBin = binary:part(AfterRl, 2, TLen),
                                    case valid_utf8(TopicBin) of
                                        false ->
                                            {error, <<"protocol: invalid topic">>};
                                        true ->
                                            PacketId = read_packet_id(
                                                AfterRl, 2 + TLen, Qos),
                                            case Qos > 0 andalso PacketId =:= 0 of
                                                true ->
                                                    {error, <<"protocol: invalid packet id">>};
                                                false ->
                                                    Buf = maps:get(buf, St),
                                                    FixedHeaderLen = byte_size(Buf)
                                                        - byte_size(AfterRl),
                                                    Consumed = FixedHeaderLen
                                                        + VarHeaderBytes,
                                                    <<_:Consumed/binary,
                                                      InBufPayload/binary>> = Buf,
                                                    Extra = byte_size(InBufPayload),
                                                    {Buf2, Discard2} = case
                                                        Extra >= Size of
                                                            true ->
                                                                <<_:Size/binary,
                                                                  Tail/binary>> =
                                                                    InBufPayload,
                                                                {Tail, 0};
                                                            false ->
                                                                {<<>>, Size - Extra}
                                                        end,
                                                    Pending2 = case Qos > 0 of
                                                        true ->
                                                            maps:put(PacketId, true,
                                                                maps:get(pending, St));
                                                        false ->
                                                            maps:get(pending, St)
                                                    end,
                                                    send_event(maps:get(owner, St),
                                                        <<"message_too_large">>,
                                                        TopicBin, <<>>, Qos,
                                                        RetainInt, PacketId, Size,
                                                        maps:get(gen, St)),
                                                    {ok, St#{
                                                        buf => Buf2,
                                                        discard => Discard2,
                                                        pending => Pending2
                                                    }}
                                            end
                                    end
                            end
                    end;
                <<0:16, _/binary>> ->
                    {error, <<"protocol: empty topic">>};
                _ ->
                    {more, St}
            end
    end.

read_packet_id(_AfterRl, _Offset, 0) ->
    0;
read_packet_id(AfterRl, Offset, _Qos) ->
    <<PacketId:16/big>> = binary:part(AfterRl, Offset, 2),
    PacketId.

process_frame(St, 3, Flags, Body) ->
    process_publish(St, Flags, Body);
process_frame(St, 13, _Flags, _Body) ->
    {ok, St#{awaiting_ping => false, ping_sent_at => 0}};
process_frame(St, Type, _Flags, _Body)
    when Type =:= 2; Type =:= 4; Type =:= 9; Type =:= 11 ->
    {ok, St};
process_frame(_St, Type, _Flags, _Body)
    when Type =:= 6; Type =:= 7 ->
    _ = Type,
    {error, <<"protocol: QoS 2 is not supported">>};
process_frame(_St, Type, _Flags, _Body) ->
    {error, iolist_to_binary([<<"protocol: unexpected packet type ">>,
                              integer_to_binary(Type)])}.

process_publish(St, Flags, Body) ->
    Qos = (Flags bsr 1) band 3,
    RetainInt = Flags band 1,
    case Qos of
        2 ->
            {error, <<"protocol: QoS 2 is not supported">>};
        3 ->
            {error, <<"protocol: invalid QoS 3">>};
        _ ->
            case parse_utf8(Body) of
                {error, Reason} ->
                    {error, Reason};
                {ok, <<>>, _Rest} ->
                    {error, <<"protocol: empty topic">>};
                {ok, TopicBin, RestTopic} ->
                    case valid_utf8(TopicBin) of
                        false ->
                            {error, <<"protocol: invalid topic">>};
                        true ->
                            case parse_publish_rest(Qos, RestTopic) of
                                {error, Reason} ->
                                    {error, Reason};
                                {ok, PacketId, Payload} ->
                                    case Qos > 0 andalso PacketId =:= 0 of
                                        true ->
                                            {error, <<"protocol: invalid packet id">>};
                                        false ->
                                            Owner = maps:get(owner, St),
                                            Gen = maps:get(gen, St),
                                            Size = byte_size(Payload),
                                            Pending2 = case Qos > 0 of
                                                true ->
                                                    maps:put(PacketId, true,
                                                        maps:get(pending, St));
                                                false ->
                                                    maps:get(pending, St)
                                            end,
                                            St2 = St#{pending => Pending2},
                                            case Size > maps:get(max_bytes, St) of
                                                true ->
                                                    send_event(Owner,
                                                        <<"message_too_large">>,
                                                        TopicBin, <<>>, Qos,
                                                        RetainInt, PacketId, Size,
                                                        Gen),
                                                    {ok, St2};
                                                false ->
                                                    case valid_utf8(Payload) of
                                                        true ->
                                                            send_event(Owner,
                                                                <<"message">>,
                                                                TopicBin, Payload,
                                                                Qos, RetainInt,
                                                                PacketId, Size, Gen);
                                                        false ->
                                                            send_event(Owner,
                                                                <<"message_invalid">>,
                                                                TopicBin,
                                                                <<"invalid utf8">>,
                                                                Qos, RetainInt,
                                                                PacketId, Size, Gen)
                                                    end,
                                                    {ok, St2}
                                            end
                                    end
                            end
                    end
            end
    end.

parse_publish_rest(Qos, Rest) when Qos > 0 ->
    case Rest of
        <<PacketId:16/big, Payload/binary>> ->
            {ok, PacketId, Payload};
        _ ->
            {error, <<"protocol: malformed PUBLISH">>}
    end;
parse_publish_rest(_Qos, Payload) ->
    {ok, 0, Payload}.

parse_fixed_header(<<First:8, Rest/binary>>) ->
    case decode_remaining_length(Rest) of
        {ok, Len, AfterRl} ->
            {ok, First bsr 4, First band 15, Len, AfterRl};
        {error, incomplete} ->
            more;
        {error, Reason} ->
            {error, <<"protocol: ", Reason/binary>>}
    end;
parse_fixed_header(_) ->
    more.

%% ------------------------------------------------------------------
%% Publish (one-shot)
%% ------------------------------------------------------------------

publish(Broker, Username, Password, ClientId, Topic, Payload, Qos, Retain,
        Keepalive, TimeoutMs)
    when is_binary(Broker), is_binary(Username), is_binary(Password),
         is_binary(ClientId), is_binary(Topic), is_binary(Payload),
         is_integer(Qos), is_boolean(Retain), is_integer(Keepalive),
         is_integer(TimeoutMs), byte_size(Username) =< 65535,
         byte_size(Password) =< 65535, byte_size(ClientId) =< 65535,
         byte_size(Topic) =< 65535 ->
    case Qos of
        0 -> publish_run(Broker, Username, Password, ClientId, Topic, Payload,
                         Qos, Retain, Keepalive, TimeoutMs);
        1 -> publish_run(Broker, Username, Password, ClientId, Topic, Payload,
                         Qos, Retain, Keepalive, TimeoutMs);
        2 -> {error, {permanent, <<"QoS 2 is not supported">>}};
        _ -> {error, {permanent, <<"invalid QoS">>}}
    end;
publish(_, _, _, _, _, _, _, _, _, _) ->
    {error, {retryable, <<"invalid arguments">>}}.

publish_frame_error(<<"timeout">>) -> timeout;
publish_frame_error(Reason) -> {retryable, Reason}.

publish_run(Broker, Username, Password, ClientId, Topic, Payload, Qos, Retain,
            Keepalive, TimeoutMs) ->
    case vectum_transport_ffi:parse_broker(
             Broker,
             [{<<"mqtt">>, tcp, 1883}, {<<"mqtts">>, ssl, 8883}],
             invalid) of
        {error, Reason} ->
            {error, {retryable, Reason}};
        {ok, Transport, Host, Port} ->
            EffectiveId = ensure_client_id(<<"vectum-dst-">>, ClientId),
            Cfg = #{
                transport => Transport,
                host => Host,
                port => Port,
                username => Username,
                password => Password,
                client_id => EffectiveId,
                keepalive => Keepalive
            },
            Timeout = max(TimeoutMs, 1),
            Deadline = vectum_transport_ffi:now_ms() + Timeout,
            case vectum_transport_ffi:connect_broker(Cfg, Timeout, Timeout) of
                {error, Reason} ->
                    {error, vectum_transport_ffi:publish_connect_error(Reason)};
                {ok, Tr, Sock} ->
                    try
                        case publish_session(Cfg, Tr, Sock, Topic, Payload, Qos,
                                             Retain, Deadline) of
                            ok ->
                                _ = vectum_transport_ffi:sock_send_deadline(
                                        Tr, Sock, <<16#E0, 0>>, Deadline),
                                vectum_transport_ffi:close_sock(Tr, Sock),
                                {ok, nil};
                            {error, Error} ->
                                vectum_transport_ffi:close_sock_abortive(Tr, Sock),
                                {error, Error}
                        end
                    catch
                        Class:Reason:Stack ->
                            vectum_transport_ffi:close_sock_abortive(Tr, Sock),
                            erlang:raise(Class, Reason, Stack)
                    end
            end
    end.

publish_session(Cfg, Transport, Sock, Topic, Payload, Qos, Retain, Deadline) ->
    Connect = encode_connect(Cfg),
    case vectum_transport_ffi:sock_send_deadline(Transport, Sock, Connect, Deadline) of
        ok ->
            case recv_frame(Transport, Sock, <<>>, Deadline,
                            ?HANDSHAKE_FRAME_LIMIT) of
                {ok, 2, _Flags, Body, Rest} ->
                    case parse_connack_typed(Body) of
                        ok ->
                            PacketId = case Qos > 0 of true -> 1; false -> 0 end,
                            Publish = encode_publish(Topic, Payload, Qos, Retain,
                                                     PacketId, false),
                            case vectum_transport_ffi:sock_send_deadline(
                                     Transport, Sock, Publish, Deadline) of
                                ok ->
                                    case Qos of
                                        0 ->
                                            case vectum_transport_ffi:sock_send_deadline(
                                                     Transport, Sock,
                                                     <<16#C0, 0>>, Deadline) of
                                                ok ->
                                                    await_pingresp(Transport, Sock,
                                                                   Rest, Deadline);
                                                {error, Reason} ->
                                                    {error,
                                                     vectum_transport_ffi:publish_sock_error(Reason)}
                                            end;
                                        _ ->
                                            await_puback(Transport, Sock, Rest,
                                                         Deadline, PacketId)
                                    end;
                                {error, Reason} ->
                                    {error, vectum_transport_ffi:publish_sock_error(Reason)}
                            end;
                        {error, Error} ->
                            {error, Error}
                    end;
                {ok, _, _, _, _} ->
                    {error, {retryable, <<"protocol: expected CONNACK">>}};
                {error, Reason} ->
                    {error, publish_frame_error(Reason)}
            end;
        {error, Reason} ->
            {error, vectum_transport_ffi:publish_sock_error(Reason)}
    end.

await_pingresp(Transport, Sock, Buf, Deadline) ->
    case recv_frame(Transport, Sock, Buf, Deadline,
                    ?HANDSHAKE_FRAME_LIMIT) of
        {ok, 13, _Flags, _Body, _Rest} ->
            ok;
        {ok, Type, _Flags, _Body, _Rest} ->
            {error, {retryable,
                     iolist_to_binary([<<"protocol: unexpected packet type ">>,
                                       integer_to_binary(Type)])}};
        {error, Reason} ->
            {error, publish_frame_error(Reason)}
    end.

await_puback(Transport, Sock, Buf, Deadline, ExpectedId) ->
    case recv_frame(Transport, Sock, Buf, Deadline,
                    ?HANDSHAKE_FRAME_LIMIT) of
        {ok, 4, _Flags, <<PacketId:16/big, _/binary>>, _Rest}
            when PacketId =:= ExpectedId ->
            ok;
        {ok, 4, _Flags, <<_PacketId:16/big, _/binary>>, _Rest} ->
            {error, {retryable, <<"protocol: mismatched PUBACK packet id">>}};
        {ok, 4, _Flags, _Body, _Rest} ->
            {error, {retryable, <<"protocol: malformed PUBACK">>}};
        {ok, 13, _Flags, _Body, Rest2} ->
            await_puback(Transport, Sock, Rest2, Deadline, ExpectedId);
        {ok, Type, _Flags, _Body, _Rest} ->
            {error, {retryable,
                     iolist_to_binary([<<"protocol: unexpected packet type ">>,
                                       integer_to_binary(Type)])}};
        {error, Reason} ->
            {error, publish_frame_error(Reason)}
    end.

%% ------------------------------------------------------------------
%% Packet encoding / decoding
%% ------------------------------------------------------------------

encode_remaining_length(N) when is_integer(N), N >= 0,
                                N =< 268435455 ->
    encode_rl(N, <<>>).

encode_rl(N, Acc) ->
    Digit = N rem 128,
    Rest = N div 128,
    case Rest > 0 of
        true ->
            encode_rl(Rest, <<Acc/binary, (Digit bor 128)>>);
        false ->
            <<Acc/binary, Digit>>
    end.

decode_remaining_length(Bin) when is_binary(Bin) ->
    decode_rl(Bin, 1, 0, 0).

decode_rl(_Bin, _Multiplier, _Value, 4) ->
    {error, <<"malformed remaining length">>};
decode_rl(<<Byte, Rest/binary>>, Multiplier, Value, Count) ->
    Value2 = Value + (Byte band 127) * Multiplier,
    case Byte band 128 of
        0 ->
            {ok, Value2, Rest};
        _ ->
            decode_rl(Rest, Multiplier * 128, Value2, Count + 1)
    end;
decode_rl(<<>>, _Multiplier, _Value, _Count) ->
    {error, incomplete}.

decode_packet(Buf) when is_binary(Buf) ->
    case parse_fixed_header(Buf) of
        {ok, Type, Flags, Len, AfterRl} ->
            case byte_size(AfterRl) >= Len of
                true ->
                    <<Body:Len/binary, Rest/binary>> = AfterRl,
                    {ok, Type, Flags, Body, Rest};
                false ->
                    {more}
            end;
        more ->
            {more};
        {error, Reason} ->
            {error, Reason}
    end.

encode_connect(Cfg) ->
    Username = maps:get(username, Cfg),
    Password = maps:get(password, Cfg),
    ClientId = maps:get(client_id, Cfg),
    {Flags, Payload} = case Username of
        <<>> ->
            {2, encode_utf8(ClientId)};
        _ ->
            {2 bor 16#80 bor 16#40,
             iolist_to_binary([encode_utf8(ClientId),
                               encode_utf8(Username),
                               encode_utf8(Password)])}
    end,
    Keepalive = maps:get(keepalive, Cfg),
    Body = iolist_to_binary([
        encode_utf8(<<"MQTT">>),
        <<4:8, Flags:8, Keepalive:16/big>>,
        Payload
    ]),
    make_packet(1, 0, Body).

encode_subscribe(PacketId, Topic, Qos) ->
    Body = iolist_to_binary([
        <<PacketId:16/big>>,
        encode_utf8(Topic),
        <<Qos:8>>
    ]),
    make_packet(8, 2, Body).

encode_publish(Topic, Payload, Qos, Retain, PacketId, Dup)
    when is_binary(Topic), is_binary(Payload), is_integer(Qos),
         is_boolean(Retain), is_integer(PacketId), is_boolean(Dup) ->
    Flags = (bool_int(Dup) bsl 3) bor ((Qos band 3) bsl 1)
        bor bool_int(Retain),
    Body = case Qos > 0 of
        true ->
            iolist_to_binary([encode_utf8(Topic),
                              <<PacketId:16/big>>,
                              Payload]);
        false ->
            iolist_to_binary([encode_utf8(Topic), Payload])
    end,
    make_packet(3, Flags, Body).

puback_packet(PacketId) ->
    make_packet(4, 0, <<PacketId:16/big>>).

make_packet(Type, Flags, Body) ->
    First = ((Type band 15) bsl 4) bor (Flags band 15),
    iolist_to_binary([
        <<First:8>>,
        encode_remaining_length(byte_size(Body)),
        Body
    ]).

encode_utf8(Bin) when is_binary(Bin), byte_size(Bin) =< 65535 ->
    <<(byte_size(Bin)):16/big, Bin/binary>>.

parse_utf8(<<Len:16/big, Rest/binary>>) when byte_size(Rest) >= Len ->
    <<Value:Len/binary, Tail/binary>> = Rest,
    {ok, Value, Tail};
parse_utf8(_) ->
    {error, <<"protocol: malformed UTF-8 string">>}.

valid_utf8(Bin) when is_binary(Bin) ->
    case unicode:characters_to_binary(Bin, utf8, utf8) of
        Bin -> true;
        _ -> false
    end.

bool_int(true) -> 1;
bool_int(false) -> 0.

send_disconnect(Transport, Sock) ->
    vectum_transport_ffi:sock_send(Transport, Sock, <<16#E0, 0>>).

%% ------------------------------------------------------------------
%% Utilities
%% ------------------------------------------------------------------

send_event(Owner, Type, A, B, C, D, E, F, G) ->
    Owner ! {mqtt_event, Type, A, B, C, D, E, F, G},
    ok.

ensure_client_id(_Prefix, Id) when is_binary(Id), Id =/= <<>> ->
    Id;
ensure_client_id(Prefix, <<>>) ->
    Unique = integer_to_binary(erlang:unique_integer([positive, monotonic])),
    iolist_to_binary([Prefix, Unique]).

%% ------------------------------------------------------------------
%% Persistent publish session (multiplexed per connection identity)
%% ------------------------------------------------------------------
%%
%% One session process owns a persistent TCP/TLS connection to one MQTT
%% broker identity with a stable client_id (configured, or generated once
%% per session). Callers submit publishes concurrently:
%%   - QoS 1 uses unique packet IDs 1..65535 held until PUBACK (or close);
%%     unconfirmed publishes fail retryably on disconnect so the dispatcher
%%     retries them.
%%   - QoS 0 confirms each PUBLISH with a PINGREQ/PINGRESP barrier.
%%   - QoS 2 remains rejected permanently before any request is queued.
%% Requests are bounded (?SESSION_MAX_PENDING), never succeed after their
%% deadline, and reconnect with capped 500..5000ms backoff. Permanent
%% CONNACK failures put the session in failed_permanent until recreation.

-define(SESSION_MAX_PENDING, 256).
-define(SESSION_CONNECT_TIMEOUT_MS, 2000).

session_start(Broker, Username, Password, ClientId, Keepalive, Owner)
    when is_binary(Broker), is_binary(Username), is_binary(Password),
         is_binary(ClientId), is_integer(Keepalive), is_pid(Owner),
         Keepalive >= 1, Keepalive =< 65535,
         byte_size(Username) =< 65535, byte_size(Password) =< 65535,
         byte_size(ClientId) =< 65535 ->
    case vectum_transport_ffi:parse_broker(
             Broker,
             [{<<"mqtt">>, tcp, 1883}, {<<"mqtts">>, ssl, 8883}],
             invalid) of
        {error, Reason} ->
            {error, Reason};
        {ok, Transport, Host, Port} ->
            EffectiveId = ensure_client_id(<<"vectum-dst-">>, ClientId),
            Pid = spawn(fun() ->
                OwnerMon = erlang:monitor(process, Owner),
                Cfg = #{
                    broker => Broker,
                    transport => Transport,
                    host => Host,
                    port => Port,
                    username => Username,
                    password => Password,
                    client_id => EffectiveId,
                    keepalive => Keepalive,
                    owner => Owner,
                    owner_mon => OwnerMon
                },
                session_init(Cfg)
            end),
            {ok, Pid}
    end;
session_start(_, _, _, _, _, _) ->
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

session_publish(Pid, Topic, Payload, Qos, Retain, TimeoutMs)
    when is_pid(Pid), is_binary(Topic), is_binary(Payload),
         is_integer(Qos), is_boolean(Retain), is_integer(TimeoutMs),
         byte_size(Topic) =< 65535 ->
    case Qos of
        0 ->
            session_publish_call(
                Pid, Topic, Payload, Qos, Retain, TimeoutMs);
        1 ->
            session_publish_call(
                Pid, Topic, Payload, Qos, Retain, TimeoutMs);
        2 ->
            {error, {permanent, <<"QoS 2 is not supported">>}};
        _ ->
            {error, {permanent, <<"invalid QoS">>}}
    end;
session_publish(_, _, _, _, _, _) ->
    {error, {retryable, <<"invalid arguments">>}}.

session_publish_call(Pid, Topic, Payload, Qos, Retain, TimeoutMs) ->
    Deadline = now_ms() + max(TimeoutMs, 1),
    Alias = erlang:alias(),
    Mon = erlang:monitor(process, Pid),
    Ref = make_ref(),
    Pid ! {session_publish, self(), Alias, Ref, Topic, Payload, Qos, Retain,
           Deadline},
    session_await_reply(Pid, Mon, Alias, Ref, Deadline).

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
                pending => #{},
                pmon => #{},
                sendq => queue:new(),
                qos1 => #{},
                next_packet_id => 1,
                ping_barriers => queue:new(),
                keepalive_pending => false,
                keepalive_sent_at => 0,
                last_outgoing_at => Now,
                backoff_ms => ?RECONNECT_MIN_MS,
                next_connect_at => Now,
                handshake_deadline => 0,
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
                {session_publish, Caller, ReplyTo, Ref, Topic, Payload, Qos,
                 Retain, Deadline} ->
                    session_loop(session_handle_request(
                        St, Caller, ReplyTo, Ref, Topic, Payload, Qos, Retain,
                        Deadline));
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
    St, Caller, ReplyTo, Ref, Topic, Payload, Qos, Retain, Deadline) ->
    case Qos of
        2 ->
            reply_session(ReplyTo, Ref, {error, {permanent,
                <<"QoS 2 is not supported">>}}),
            St;
        Q when Q =:= 0; Q =:= 1 ->
            session_handle_valid_request(
                St, Caller, ReplyTo, Ref, Topic, Payload, Qos, Retain,
                Deadline);
        _ ->
            reply_session(ReplyTo, Ref, {error, {permanent,
                <<"invalid QoS">>}}),
            St
    end.

session_handle_valid_request(
    St, Caller, ReplyTo, Ref, Topic, Payload, Qos, Retain, Deadline) ->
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
                                topic => Topic,
                                payload => Payload,
                                qos => Qos,
                                retain => Retain,
                                deadline => Deadline,
                                sent => false,
                                packet_id => 0
                            },
                            Pending2 = maps:put(
                                Ref, Req, maps:get(pending, St)),
                            Pmon2 = maps:put(Mon, Ref, maps:get(pmon, St)),
                            St1 = St#{pending => Pending2, pmon => Pmon2},
                            case Phase of
                                active ->
                                    send_mqtt_publish_now(St1, Ref);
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
    case parse_session_frames(St1) of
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

parse_session_frames(St) ->
    Buf = maps:get(buf, St),
    case parse_fixed_header(Buf) of
        more ->
            {ok, St};
        {error, Reason} ->
            {error, Reason};
        {ok, _Type, _Flags, Len, _AfterRl}
            when Len > ?HANDSHAKE_FRAME_LIMIT ->
            {error, <<"protocol: frame too large">>};
        {ok, Type, Flags, Len, AfterRl} ->
            case byte_size(AfterRl) >= Len of
                false ->
                    {ok, St};
                true ->
                    <<Body:Len/binary, Tail/binary>> = AfterRl,
                    St1 = St#{buf => Tail},
                    case process_session_packet(St1, Type, Flags, Body) of
                        {ok, St2} -> parse_session_frames(St2);
                        {stop, St2} -> {stop, St2};
                        {error, Reason} -> {error, Reason}
                    end
            end
    end.

process_session_packet(St, Type, Flags, Body) ->
    case maps:get(phase, St) of
        await_connack ->
            case Type of
                2 -> handle_connack(St, Body);
                _ -> {error, <<"protocol: expected CONNACK">>}
            end;
        active ->
            process_active_packet(St, Type, Flags, Body);
        _ ->
            {ok, St}
    end.

handle_connack(St, Body) ->
    case parse_connack_typed(Body) of
        ok ->
            handshake_complete(St);
        {error, {permanent, Reason}} ->
            St1 = close_and_clear(St),
            St2 = fail_all_pending(St1, {error, {permanent, Reason}}),
            {stop, St2#{
                phase => failed_permanent,
                failed_reason => Reason
            }};
        {error, {retryable, Reason}} ->
            St1 = close_and_clear(St),
            St2 = fail_all_pending(St1, {error, {retryable, Reason}}),
            {stop, enter_backoff(St2)}
    end.

handshake_complete(St) ->
    Now = now_ms(),
    St1 = St#{
        phase => active,
        backoff_ms => ?RECONNECT_MIN_MS,
        next_packet_id => 1,
        qos1 => #{},
        ping_barriers => queue:new(),
        keepalive_pending => false,
        keepalive_sent_at => 0,
        last_outgoing_at => Now,
        handshake_deadline => 0
    },
    St2 = flush_sendq(St1),
    case maps:get(phase, St2) of
        active -> {ok, St2};
        _ -> {stop, St2}
    end.

process_active_packet(St, 4, _Flags, Body) ->
    case Body of
        <<PacketId:16/big, _/binary>> ->
            case maps:take(PacketId, maps:get(qos1, St)) of
                error ->
                    {error, <<"protocol: mismatched PUBACK packet id">>};
                {Ref, Qos1b} ->
                    St1 = St#{qos1 => Qos1b},
                    case maps:find(Ref, maps:get(pending, St1)) of
                        error ->
                            {ok, St1};
                        {ok, Req} ->
                            Now = now_ms(),
                            case Now >= maps:get(deadline, Req) of
                                true ->
                                    StA = close_and_clear(St1),
                                    StB = finish_pending(
                                        StA, Ref, {error, timeout}),
                                    StC = fail_all_pending(StB, {error,
                                        {retryable,
                                         <<"connect: response timeout">>}}),
                                    {stop, enter_backoff(StC)};
                                false ->
                                    {ok, finish_pending(
                                        St1, Ref, {ok, nil})}
                            end
                    end
            end;
        _ ->
            {error, <<"protocol: malformed PUBACK">>}
    end;
process_active_packet(St, 13, _Flags, _Body) ->
    case queue:out(maps:get(ping_barriers, St)) of
        {empty, _} ->
            {ok, St};
        {{value, {keepalive, _SentAt}}, Q2} ->
            {ok, St#{
                ping_barriers => Q2,
                keepalive_pending => false,
                keepalive_sent_at => 0
            }};
        {{value, {qos0, Refs}}, Q2} ->
            St1 = St#{ping_barriers => Q2},
            Now = now_ms(),
            Expired = [
                Ref
                || Ref <- Refs,
                   case maps:find(Ref, maps:get(pending, St1)) of
                       {ok, Req} -> maps:get(deadline, Req) =< Now;
                       error -> false
                   end
            ],
            case Expired of
                [_ | _] ->
                    St2 = lists:foldl(fun(Ref, Acc) ->
                        finish_pending(Acc, Ref, {error, timeout})
                    end, St1, Expired),
                    St3 = close_and_clear(St2),
                    St4 = fail_all_pending(St3, {error, {retryable,
                        <<"connect: response timeout">>}}),
                    {stop, enter_backoff(St4)};
                [] ->
                    St2 = lists:foldl(fun(Ref, Acc) ->
                        case maps:is_key(Ref, maps:get(pending, Acc)) of
                            true -> finish_pending(Acc, Ref, {ok, nil});
                            false -> Acc
                        end
                    end, St1, Refs),
                    {ok, St2}
            end
    end;
process_active_packet(_St, Type, _Flags, _Body)
    when Type =:= 6; Type =:= 7 ->
    {error, <<"protocol: QoS 2 is not supported">>};
process_active_packet(_St, Type, _Flags, _Body) ->
    {error, iolist_to_binary([
        <<"protocol: unexpected packet type ">>,
        integer_to_binary(Type)
    ])}.

send_mqtt_publish_now(St, Ref) ->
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
                    case maps:get(qos, Req) of
                        1 -> send_mqtt_qos1(St, Ref, Req, Now);
                        0 -> send_mqtt_qos0(St, Ref, Req, Now);
                        Qos -> finish_pending(St, Ref, {error,
                            {permanent, qos_error(Qos)}})
                    end
            end
    end.

send_mqtt_qos1(St, Ref, Req, Now) ->
    {PacketId, St1} = alloc_packet_id(St),
    Deadline = maps:get(deadline, Req),
    Frame = encode_publish(
        maps:get(topic, Req), maps:get(payload, Req),
        1, maps:get(retain, Req), PacketId, false),
    case vectum_transport_ffi:sock_send_state_deadline(St1, Frame, Deadline) of
        ok ->
            Pending2 = maps:put(
                Ref, Req#{sent => true, packet_id => PacketId},
                maps:get(pending, St1)),
            Qos1b = maps:put(PacketId, Ref, maps:get(qos1, St1)),
            St1#{
                pending => Pending2,
                qos1 => Qos1b,
                last_outgoing_at => Now
            };
        {error, timeout} ->
            handle_publish_send_timeout(St1, Ref);
        {error, Reason} ->
            handle_disconnect_abortive(St1, sock_reason_bin(Reason))
    end.

send_mqtt_qos0(St, Ref, Req, Now) ->
    Deadline = maps:get(deadline, Req),
    Frame = encode_publish(
        maps:get(topic, Req), maps:get(payload, Req),
        0, maps:get(retain, Req), 0, false),
    case vectum_transport_ffi:sock_send_state_deadline(St, Frame, Deadline) of
        ok ->
            case vectum_transport_ffi:sock_send_state_deadline(
                     St, <<16#C0, 0>>, Deadline) of
                ok ->
                    Pending2 = maps:put(
                        Ref, Req#{sent => true},
                        maps:get(pending, St)),
                    Barriers2 = queue:in(
                        {qos0, [Ref]}, maps:get(ping_barriers, St)),
                    St#{
                        pending => Pending2,
                        ping_barriers => Barriers2,
                        last_outgoing_at => Now
                    };
                {error, timeout} ->
                    handle_publish_send_timeout(St, Ref);
                {error, Reason} ->
                    handle_disconnect_abortive(
                        St, sock_reason_bin(Reason))
            end;
        {error, timeout} ->
            handle_publish_send_timeout(St, Ref);
        {error, Reason} ->
            handle_disconnect_abortive(St, sock_reason_bin(Reason))
    end.

flush_sendq(St) ->
    Refs = queue:to_list(maps:get(sendq, St)),
    St0 = St#{sendq => queue:new()},
    lists:foldl(fun(Ref, Acc) ->
        case maps:get(phase, Acc) of
            active ->
                case maps:is_key(Ref, maps:get(pending, Acc)) of
                    true -> send_mqtt_publish_now(Acc, Ref);
                    false -> Acc
                end;
            _ ->
                Acc
        end
    end, St0, Refs).

alloc_packet_id(St) ->
    Used = maps:get(qos1, St),
    Start = maps:get(next_packet_id, St),
    PacketId = find_free_packet_id(Start, Used, 0),
    Next = case PacketId >= 65535 of
        true -> 1;
        false -> PacketId + 1
    end,
    {PacketId, St#{next_packet_id => Next}}.

find_free_packet_id(_PacketId, _Used, 65535) ->
    1;
find_free_packet_id(PacketId, Used, Tried) ->
    case maps:is_key(PacketId, Used) of
        true ->
            Next = case PacketId >= 65535 of
                true -> 1;
                false -> PacketId + 1
            end,
            find_free_packet_id(Next, Used, Tried + 1);
        false ->
            PacketId
    end.

qos_error(2) -> <<"QoS 2 is not supported">>;
qos_error(_) -> <<"invalid QoS">>.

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
        await_connack ->
            session_tick_handshake(St, Now);
        active ->
            session_tick_active(St, Now)
    end.

session_tick_handshake(St, Now) ->
    St1 = expire_queued_pending(St, Now),
    case maps:get(phase, St1) of
        await_connack ->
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
    Cfg = maps:get(cfg, St),
    KeepAliveMs = maps:get(keepalive, Cfg) * 1000,
    PongTimeout = max(1000, KeepAliveMs),
    KeepPending = maps:get(keepalive_pending, St),
    KeepSentAt = maps:get(keepalive_sent_at, St),
    case KeepPending andalso (Now - KeepSentAt) >= PongTimeout of
        true ->
            handle_disconnect(St, <<"connect: ping timeout">>);
        false ->
            LastOut = maps:get(last_outgoing_at, St),
            case (not KeepPending) andalso KeepAliveMs > 0
                andalso (Now - LastOut) >= KeepAliveMs of
                true ->
                    case vectum_transport_ffi:sock_send_state(
                             St, <<16#C0, 0>>) of
                        ok ->
                            Barriers2 = queue:in(
                                {keepalive, Now},
                                maps:get(ping_barriers, St)),
                            St#{
                                ping_barriers => Barriers2,
                                keepalive_pending => true,
                                keepalive_sent_at => Now,
                                last_outgoing_at => Now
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
                phase => await_connack,
                handshake_deadline => Now + ?HANDSHAKE_TIMEOUT_MS,
                next_connect_at => 0,
                keepalive_pending => false,
                keepalive_sent_at => 0,
                last_outgoing_at => Now
            },
            case vectum_transport_ffi:sock_setopts(
                     Tr, Sock, [{active, once}]) of
                ok ->
                    Connect = encode_connect(Cfg),
                    case vectum_transport_ffi:sock_send_state(
                             St1, Connect) of
                        ok ->
                            St1;
                        {error, SendReason} ->
                            vectum_transport_ffi:close_sock(Tr, Sock),
                            St2 = close_and_clear(St1),
                            St3 = fail_all_pending(St2, {error, {retryable,
                                sock_reason_bin(SendReason)}}),
                            enter_backoff(St3)
                    end;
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

%% A send timeout may have partially framed a PUBLISH/PINGREQ or left the
%% kernel auto-closing the socket (send_timeout_close), so never reuse the
%% stream: fail the timed-out publish with Timeout, abortively close, and let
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
        sendq => queue:new(),
        qos1 => #{},
        ping_barriers => queue:new(),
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
        qos1 => #{},
        ping_barriers => queue:new(),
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
        await_connack ->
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
    Cfg = maps:get(cfg, St),
    KeepAliveMs = maps:get(keepalive, Cfg) * 1000,
    PongTimeout = max(1000, KeepAliveMs),
    PendingTimes = [
        maps:get(deadline, Req) - Now
        || {_Ref, Req} <- maps:to_list(maps:get(pending, St))
    ],
    KeepTime = case maps:get(keepalive_pending, St) of
        true ->
            (maps:get(keepalive_sent_at, St) + PongTimeout) - Now;
        false ->
            (maps:get(last_outgoing_at, St) + KeepAliveMs) - Now
    end,
    clamp_timeout(min_timeout([KeepTime | PendingTimes], 60000)).

min_timeout([], Default) ->
    Default;
min_timeout(List, Default) ->
    min(Default, lists:min(List)).

clamp_timeout(T) when T < 0 -> 0;
clamp_timeout(T) when T > 4294967295 -> 4294967295;
clamp_timeout(T) -> T.

sock_reason_bin(Reason) ->
    iolist_to_binary([
        <<"connect: ">>, vectum_transport_ffi:format_reason(Reason)
    ]).

now_ms() ->
    vectum_transport_ffi:now_ms().
