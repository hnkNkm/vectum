-module(vectum_transport_ffi).
-export([
    parse_broker/3,
    connect_broker/2,
    connect_broker/3,
    connect_tls/3,
    connect_tls/4,
    sock_send/3,
    sock_send_deadline/4,
    sock_recv/4,
    sock_setopts/3,
    sock_close/2,
    close_sock/2,
    close_sock_abortive/2,
    sock_send_state/2,
    sock_send_state_deadline/3,
    sock_recv_state/3,
    sock_setopts_state/2,
    format_reason/1,
    now_ms/0,
    increase_backoff/2,
    publish_connect_error/1,
    publish_sock_error/1,
    source_close/1,
    source_set_max_bytes/2,
    source_resume/1,
    source_is_alive/1,
    notify_worker/2,
    source_high_watermark/0,
    source_low_watermark/0,
    source_queue_len/1,
    source_should_pause/1,
    source_should_resume/1
]).

%% Shared transport internals for vectum_nats_ffi and vectum_mqtt_ffi.
%% No external dependencies: gen_tcp/ssl + stdlib. Protocol parsing and
%% connection loops stay in each protocol module; this module owns broker URL
%% parsing, TCP/TLS connect, socket/state helpers, time/reason formatting,
%% reconnect backoff math, publish error mapping, and the common owner-facing
%% source control API.

%% Bounded send timeout for source connections (destination publishes bound
%% sends by the caller's timeout_ms through connect_broker/3 + deadline sends).
-define(DEFAULT_SEND_TIMEOUT_MS, 5000).

%% Owner mailbox watermarks for source backpressure. The protocol connection
%% process pauses re-arming {active, once} at the high watermark and resumes
%% only after the worker drains the queue below (or at) the low watermark.
-define(SOURCE_HIGH_WATERMARK, 128).
-define(SOURCE_LOW_WATERMARK, 64).

%% ------------------------------------------------------------------
%% Broker parsing
%% ------------------------------------------------------------------

%% Schemes :: [{SchemeBinary, tcp | ssl, DefaultPort :: integer()}].
%% UnknownSchemeDefaultPort preserves each protocol's historical handling of
%% unsupported schemes without an explicit port (NATS defaults to 4222 before
%% scheme validation; MQTT defaults to invalid).
parse_broker(Broker, Schemes, UnknownSchemeDefaultPort) when is_binary(Broker) ->
    case has_control_or_whitespace(Broker) of
        true ->
            {error, <<"invalid broker url">>};
        false ->
            try uri_string:parse(Broker) of
                #{scheme := Scheme, host := Host} = Map
                    when is_binary(Host), Host =/= <<>> ->
                    Path = maps:get(path, Map, <<>>),
                    HasExtra = maps:is_key(userinfo, Map)
                        orelse maps:is_key(query, Map)
                        orelse maps:is_key(fragment, Map)
                        orelse (Path =/= <<>> andalso Path =/= <<"/">>),
                    case HasExtra of
                        true ->
                            {error, <<"invalid broker url">>};
                        false ->
                            SchemeLower = unicode:characters_to_binary(
                                string:lowercase(Scheme)),
                            SchemeEntry = lists:keyfind(SchemeLower, 1, Schemes),
                            DefaultPort = case SchemeEntry of
                                {SchemeLower, _SchemeTransport, SchemePort} ->
                                    SchemePort;
                                false ->
                                    UnknownSchemeDefaultPort
                            end,
                            Port = case maps:get(port, Map, DefaultPort) of
                                P when is_integer(P), P >= 1, P =< 65535 -> P;
                                _ -> invalid
                            end,
                            case {SchemeEntry, Port} of
                                {_, invalid} ->
                                    {error, <<"invalid broker port">>};
                                {{_, Transport, _}, P1} ->
                                    {ok, Transport,
                                     unicode:characters_to_list(Host), P1};
                                {false, _} ->
                                    {error, <<"unsupported broker scheme">>}
                            end
                    end;
                _ ->
                    {error, <<"invalid broker url">>}
            catch _:_ ->
                {error, <<"invalid broker url">>}
            end
    end;
parse_broker(_, _, _) ->
    {error, <<"invalid broker url">>}.

has_control_or_whitespace(Bin) when is_binary(Bin) ->
    try unicode:characters_to_list(Bin, utf8) of
        List when is_list(List) ->
            lists:any(fun(C) -> C =< 32 orelse C =:= 127 end, List);
        _ ->
            true
    catch _:_ ->
        true
    end.

%% ------------------------------------------------------------------
%% Connection / socket helpers
%% ------------------------------------------------------------------

connect_broker(Cfg, TimeoutMs) ->
    connect_broker(Cfg, TimeoutMs, ?DEFAULT_SEND_TIMEOUT_MS).

connect_broker(Cfg, TimeoutMs, SendTimeoutMs) ->
    Host = maps:get(host, Cfg),
    Port = maps:get(port, Cfg),
    SendTimeout = max(SendTimeoutMs, 1),
    case maps:get(transport, Cfg) of
        tcp ->
            HostList = unicode:characters_to_list(Host),
            IpOpts = case inet:parse_address(HostList) of
                {ok, Addr} when tuple_size(Addr) =:= 8 -> [inet6];
                _ -> []
            end,
            Opts = [binary, {active, false}, {packet, raw}, {nodelay, true},
                    {send_timeout, SendTimeout}, {send_timeout_close, true}
                    | IpOpts],
            case gen_tcp:connect(HostList, Port, Opts, TimeoutMs) of
                {ok, Sock} ->
                    {ok, tcp, Sock};
                {error, timeout} ->
                    {error, <<"timeout">>};
                {error, Reason} ->
                    {error, iolist_to_binary(
                        [<<"connect: ">>, format_reason(Reason)])}
            end;
        ssl ->
            connect_tls(Host, Port, TimeoutMs, SendTimeout)
    end.

connect_tls(Host, Port, TimeoutMs) ->
    connect_tls(Host, Port, TimeoutMs, ?DEFAULT_SEND_TIMEOUT_MS).

connect_tls(Host, Port, TimeoutMs, SendTimeoutMs) ->
    SendTimeout = max(SendTimeoutMs, 1),
    case application:ensure_all_started(ssl) of
        {ok, _} ->
            HostList = unicode:characters_to_list(Host),
            Cas = try public_key:cacerts_get() of
                Certs when is_list(Certs) -> Certs;
                _ -> []
            catch _:_ -> []
            end,
            ParsedAddr = inet:parse_address(HostList),
            IpOpts = case ParsedAddr of
                {ok, Addr} when tuple_size(Addr) =:= 8 -> [inet6];
                _ -> []
            end,
            SniOpts = case ParsedAddr of
                {ok, _} -> [];
                _ ->
                    [{server_name_indication, HostList},
                     {customize_hostname_check,
                      [{match_fun, public_key:pkix_verify_hostname_match_fun(https)}]}]
            end,
            Opts = [binary, {active, false}, {packet, raw},
                    {verify, verify_peer}, {cacerts, Cas},
                    {send_timeout, SendTimeout},
                    {send_timeout_close, true}] ++ IpOpts ++ SniOpts,
            case ssl:connect(HostList, Port, Opts, TimeoutMs) of
                {ok, Sock} ->
                    {ok, ssl, Sock};
                {error, timeout} ->
                    {error, <<"timeout">>};
                {error, Reason} ->
                    {error, iolist_to_binary(
                        [<<"connect: ">>, format_reason(Reason)])}
            end;
        {error, Reason} ->
            {error, iolist_to_binary([<<"connect: ">>, format_reason(Reason)])}
    end.

sock_send(Tr, Sock, Data) ->
    case Tr of
        tcp -> gen_tcp:send(Sock, Data);
        ssl -> ssl:send(Sock, Data)
    end.

%% Publish-stage send bounded by the overall operation deadline. Re-arms
%% send_timeout from the remaining budget before each send so connect time
%% is included in caller timeout_ms.
sock_send_deadline(Tr, Sock, Data, Deadline) ->
    Rem = Deadline - now_ms(),
    case Rem =< 0 of
        true ->
            {error, timeout};
        false ->
            case sock_setopts(Tr, Sock, [{send_timeout, max(Rem, 1)}]) of
                ok ->
                    case sock_send(Tr, Sock, Data) of
                        ok ->
                            %% Do not leave the socket with a tiny timeout
                            %% from a short publish; control/keepalive sends
                            %% use sock_send_state/2 and need a sane bound.
                            _ = sock_setopts(Tr, Sock,
                                             [{send_timeout,
                                               ?DEFAULT_SEND_TIMEOUT_MS}]),
                            ok;
                        {error, _} = Error ->
                            Error
                    end;
                {error, Reason} -> {error, Reason}
            end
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

%% Error-path close: avoid waiting for a large pending send buffer to drain
%% when the peer stopped reading (gen_tcp:close/ssl:close otherwise may wait
%% seconds). linger {true, 0} + tiny send_timeout makes close bounded.
close_sock_abortive(Tr, Sock) ->
    _ = sock_setopts(Tr, Sock, [{linger, {true, 0}}, {send_timeout, 1}]),
    _ = sock_close(Tr, Sock),
    ok.

sock_send_state(St, Data) ->
    sock_send(maps:get(transport, St), maps:get(sock, St), Data).

sock_send_state_deadline(St, Data, Deadline) ->
    sock_send_deadline(maps:get(transport, St), maps:get(sock, St), Data,
                       Deadline).

sock_recv_state(St, Length, Timeout) ->
    sock_recv(maps:get(transport, St), maps:get(sock, St), Length, Timeout).

sock_setopts_state(St, Opts) ->
    sock_setopts(maps:get(transport, St), maps:get(sock, St), Opts).

%% ------------------------------------------------------------------
%% Publish error mapping
%% ------------------------------------------------------------------

publish_connect_error(<<"timeout">>) -> timeout;
publish_connect_error(Reason) -> {retryable, Reason}.

publish_sock_error(timeout) ->
    timeout;
publish_sock_error(Reason) ->
    {retryable, iolist_to_binary([<<"connect: ">>, format_reason(Reason)])}.

%% ------------------------------------------------------------------
%% Source control API
%% ------------------------------------------------------------------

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

source_resume(Pid) when is_pid(Pid) ->
    Pid ! resume,
    nil;
source_resume(_) ->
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

source_high_watermark() ->
    ?SOURCE_HIGH_WATERMARK.

source_low_watermark() ->
    ?SOURCE_LOW_WATERMARK.

source_queue_len(Pid) when is_pid(Pid) ->
    case erlang:process_info(Pid, message_queue_len) of
        {message_queue_len, Len} -> Len;
        _ -> 0
    end;
source_queue_len(_) ->
    0.

source_should_pause(Owner) ->
    source_queue_len(Owner) >= ?SOURCE_HIGH_WATERMARK.

source_should_resume(Owner) ->
    source_queue_len(Owner) =< ?SOURCE_LOW_WATERMARK.

%% ------------------------------------------------------------------
%% Utilities
%% ------------------------------------------------------------------

format_reason(Reason) when is_atom(Reason) ->
    atom_to_binary(Reason, utf8);
format_reason(Reason) when is_binary(Reason) ->
    Reason;
format_reason(Reason) ->
    iolist_to_binary(io_lib:format("~0p", [Reason])).

increase_backoff(Backoff, Max) when Backoff >= Max ->
    Max;
increase_backoff(Backoff, Max) ->
    min(Backoff * 2, Max).

now_ms() ->
    erlang:monotonic_time(millisecond).
