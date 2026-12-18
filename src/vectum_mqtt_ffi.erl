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
-define(MQTT_MAX_TOPIC_BYTES, 65535).
-define(KEEPALIVE_TICK_MS, 200).

%% ------------------------------------------------------------------
%% Worker / source connection API
%% ------------------------------------------------------------------

source_start(Broker, Username, Password, ClientId, Topic, Qos, Keepalive,
             MaxBytes, Owner)
    when is_binary(Broker), is_binary(Username), is_binary(Password),
         is_binary(ClientId), is_binary(Topic), is_integer(Qos),
         is_integer(Keepalive), is_integer(MaxBytes), is_pid(Owner) ->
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
                                    case recv_frame(Transport, Sock, Rest,
                                                    Deadline,
                                                    ?HANDSHAKE_FRAME_LIMIT) of
                                        {ok, 9, _SubFlags, SubBody, Rest2} ->
                                            parse_suback(SubBody, PacketId, Qos,
                                                         Rest2);
                                        {ok, _, _, _, _} ->
                                            {error, <<"protocol: expected SUBACK">>};
                                        {error, Reason} ->
                                            {error, Reason}
                                    end;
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
    after ?KEEPALIVE_TICK_MS ->
        keepalive(St, Cfg)
    end.

%% Paused loop: stop / owner death / max_bytes / MQTT PUBACKs and keepalive
%% ticks remain live. Resume only when the worker signals progress and the
%% mailbox is at or below the low watermark (or a bounded timer check sees
%% that). PINGRESP cannot be read while paused, so do not time out an
%% already outstanding PINGREQ; keep sending PINGREQ when idle to remain
%% alive from the broker's perspective.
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
        {mqtt_ack, Gen, PacketId} ->
            case handle_ack(St, Gen, PacketId) of
                {ok, St2} ->
                    paused_receive(St2, Cfg);
                {error, Reason} ->
                    {disconnected, vectum_transport_ffi:format_reason(Reason)}
            end;
        _Other ->
            paused_receive(St, Cfg)
    after ?KEEPALIVE_TICK_MS ->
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
            send_event(Owner, <<"error">>, Reason, <<>>, 0, 0, 0, 0, 0),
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
            send_event(Owner, <<"error">>, Reason, <<>>, 0, 0, 0, 0, 0),
            {disconnected, Reason}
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
    Awaiting = maps:get(awaiting_ping, St),
    ShouldPing = (not Awaiting) andalso KeepAlive > 0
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
         is_integer(TimeoutMs) ->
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

encode_utf8(Bin) when is_binary(Bin) ->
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
