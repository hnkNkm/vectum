-module(source_test_ffi).
-export([
    bytes/1,
    mqtt_publish_packet/6,
    queue_len/1,
    port_count/0,
    now_ms/0,
    range/2,
    repeat_binary/2,
    wait_tcp_send_timeout/2,
    ipv6_tcp_roundtrip/0,
    send_raw_string/2,
    send_raw_int/2,
    send_worker_stop/1,
    send_invalid_reply/1,
    suspend/1,
    resume/1,
    flush_nats_events/0,
    receive_nats_event/1,
    flush_mqtt_events/0,
    receive_mqtt_any/1
]).

%% Test-only helpers for adapter source tests (raw invalid UTF-8 payloads,
%% raw frame construction, owner mailbox/backpressure observation, bounded
%% timeout probing, and direct FFI event reception).

bytes(Bytes) when is_list(Bytes) ->
    list_to_binary(Bytes).

mqtt_publish_packet(Topic, Payload, Qos, Retain, PacketId, Dup) ->
    vectum_mqtt_ffi:encode_publish(Topic, Payload, Qos, Retain, PacketId, Dup).

queue_len(Pid) when is_pid(Pid) ->
    vectum_transport_ffi:source_queue_len(Pid).

port_count() ->
    lists:foldl(
        fun(Port, Acc) ->
            case erlang:port_info(Port, connected) of
                {connected, Owner} when Owner =:= self() -> Acc + 1;
                _ -> Acc
            end
        end,
        0,
        erlang:ports()
    ).

now_ms() ->
    erlang:monotonic_time(millisecond).

range(From, To) when From > To -> [];
range(From, To) -> lists:seq(From, To).

repeat_binary(Chunk, Times) when is_binary(Chunk), is_integer(Times),
                                Times >= 0 ->
    binary:copy(Chunk, Times).

%% Connect through vectum_transport_ffi to an IPv6 loopback listener using
%% a bracketed IPv6 broker URL and verify a round-trip on the socket.
ipv6_tcp_roundtrip() ->
    case gen_tcp:listen(
        0,
        [binary, {active, false}, {reuseaddr, true},
         {ip, {0, 0, 0, 0, 0, 0, 0, 1}}]
    ) of
        {ok, Listen} ->
            {ok, Port} = inet:port(Listen),
            Broker = iolist_to_binary(
                io_lib:format("nats://[::1]:~B", [Port])
            ),
            Acceptor = spawn(fun() ->
                case gen_tcp:accept(Listen) of
                    {ok, Sock} ->
                        case gen_tcp:recv(Sock, 4, 2000) of
                            {ok, <<"ping">>} ->
                                _ = gen_tcp:send(Sock, <<"pong">>),
                                ok;
                            _ ->
                                ok
                        end,
                        _ = gen_tcp:close(Sock);
                    _ ->
                        ok
                end
            end),
            Result = case vectum_transport_ffi:parse_broker(
                Broker, [{<<"nats">>, tcp, 4222}], 4222
            ) of
                {ok, Transport, Host, P} ->
                    Cfg = #{transport => Transport, host => Host, port => P},
                    case vectum_transport_ffi:connect_broker(Cfg, 1000, 1000) of
                        {ok, tcp, Sock} ->
                            Send = gen_tcp:send(Sock, <<"ping">>),
                            Recv = case Send of
                                ok -> gen_tcp:recv(Sock, 4, 2000);
                                SendErr -> SendErr
                            end,
                            _ = gen_tcp:close(Sock),
                            case Recv of
                                {ok, <<"pong">>} ->
                                    {ok, nil};
                                Other ->
                                    {error, iolist_to_binary(
                                        io_lib:format("~0p", [Other])
                                    )}
                            end;
                        {ok, OtherTr, Sock} ->
                            _ = vectum_transport_ffi:close_sock(OtherTr, Sock),
                            {error, iolist_to_binary(
                                io_lib:format("unexpected transport ~p", [OtherTr])
                            )};
                        {error, Reason} ->
                            {error, iolist_to_binary(io_lib:format("~0p", [Reason]))}
                    end;
                {error, Reason} ->
                    {error, Reason}
            end,
            _ = gen_tcp:close(Listen),
            exit(Acceptor, kill),
            Result;
        {error, Reason} ->
            {error, iolist_to_binary(io_lib:format("~0p", [Reason]))}
    end.

%% Start a TCP listener that accepts and never reads, then verify
%% vectum_transport_ffi connects with an explicit send_timeout/send_timeout_close
%% and that a blocked send returns {error, timeout} within a bounded time.
wait_tcp_send_timeout(SendTimeoutMs, SendPayload) ->
    {ok, Listen} = gen_tcp:listen(
        0,
        [binary, {active, false}, {reuseaddr, true}, {ip, {127, 0, 0, 1}}]
    ),
    {ok, Port} = inet:port(Listen),
    Acceptor = spawn(fun() ->
        {ok, Sock} = gen_tcp:accept(Listen),
        receive
        after 5000 -> _ = gen_tcp:close(Sock)
        end
    end),
    Cfg = #{transport => tcp, host => "127.0.0.1", port => Port},
    {ok, tcp, Sock} = vectum_transport_ffi:connect_broker(
        Cfg, 1000, SendTimeoutMs
    ),
    {ok, Opts} = inet:getopts(Sock, [send_timeout, send_timeout_close]),
    First = vectum_transport_ffi:sock_send(tcp, Sock, SendPayload),
    T0 = erlang:monotonic_time(millisecond),
    Second = vectum_transport_ffi:sock_send(tcp, Sock, <<"x">>),
    Elapsed = erlang:monotonic_time(millisecond) - T0,
    Closed = vectum_transport_ffi:sock_recv(tcp, Sock, 0, 10),
    _ = gen_tcp:close(Sock),
    _ = gen_tcp:close(Listen),
    exit(Acceptor, kill),
    {proplists:get_value(send_timeout, Opts),
     proplists:get_value(send_timeout_close, Opts),
     result_bin(First),
     result_bin(Second),
     Elapsed,
     case Closed of
         {error, closed} -> true;
         {error, enotconn} -> true;
         _ -> false
     end}.

send_raw_string(Pid, Msg) when is_pid(Pid), is_binary(Msg) ->
    Pid ! Msg,
    nil.

send_raw_int(Pid, N) when is_pid(Pid), is_integer(N) ->
    Pid ! N,
    nil.

send_worker_stop(Pid) when is_pid(Pid) ->
    Pid ! {vectum_worker_cmd, <<"stop">>},
    nil.

%% Send a non-Result raw term as a reply over a Gleam Subject to trigger a
%% worker panic in tests (exercises run_guarded_value/accept_guard cleanup).
send_invalid_reply({subject, Pid, Tag}) when is_pid(Pid) ->
    Pid ! {Tag, nil},
    nil;
send_invalid_reply(_) ->
    nil.

suspend(Pid) when is_pid(Pid) ->
    _ = erlang:suspend_process(Pid),
    nil.

resume(Pid) when is_pid(Pid) ->
    _ = erlang:resume_process(Pid),
    nil.

result_bin(ok) -> <<"ok">>;
result_bin({error, timeout}) -> <<"timeout">>;
result_bin({error, Reason}) ->
    iolist_to_binary(io_lib:format("error: ~0p", [Reason])).

flush_nats_events() ->
    receive
        {nats_event, _, _, _, _, _} -> flush_nats_events()
    after 0 ->
        ok
    end.

receive_nats_event(TimeoutMs) when is_integer(TimeoutMs) ->
    Deadline = now_ms() + max(TimeoutMs, 0),
    receive_nats_event_loop(Deadline).

receive_nats_event_loop(Deadline) ->
    Rem = Deadline - now_ms(),
    case Rem =< 0 of
        true ->
            {<<"timeout">>, <<>>, <<>>, <<>>, 0};
        false ->
            receive
                {nats_event, Type, A, B, C, D} -> {Type, A, B, C, D}
            after Rem ->
                {<<"timeout">>, <<>>, <<>>, <<>>, 0}
            end
    end.

flush_mqtt_events() ->
    receive
        {mqtt_event, _, _, _, _, _, _, _, _} -> flush_mqtt_events()
    after 0 ->
        ok
    end.

receive_mqtt_any(TimeoutMs) when is_integer(TimeoutMs) ->
    Deadline = now_ms() + max(TimeoutMs, 0),
    receive_mqtt_any_loop(Deadline).

receive_mqtt_any_loop(Deadline) ->
    Rem = Deadline - now_ms(),
    case Rem =< 0 of
        true ->
            {<<"timeout">>, <<>>, <<>>, 0, 0, 0, 0, 0};
        false ->
            receive
                {mqtt_event, Type, A, B, C, D, E, F, G} ->
                    {Type, A, B, C, D, E, F, G}
            after Rem ->
                {<<"timeout">>, <<>>, <<>>, 0, 0, 0, 0, 0}
            end
    end.
