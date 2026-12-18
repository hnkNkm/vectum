-module(vectum_transport_ffi).
-export([
    parse_broker/3,
    connect_broker/2,
    connect_tls/3,
    sock_send/3,
    sock_recv/4,
    sock_setopts/3,
    sock_close/2,
    close_sock/2,
    sock_send_state/2,
    sock_recv_state/3,
    sock_setopts_state/2,
    format_reason/1,
    now_ms/0,
    increase_backoff/2,
    publish_connect_error/1,
    publish_sock_error/1,
    source_close/1,
    source_set_max_bytes/2,
    source_is_alive/1,
    notify_worker/2
]).

%% Shared transport internals for vectum_nats_ffi and vectum_mqtt_ffi.
%% No external dependencies: gen_tcp/ssl + stdlib. Protocol parsing and
%% connection loops stay in each protocol module; this module owns broker URL
%% parsing, TCP/TLS connect, socket/state helpers, time/reason formatting,
%% reconnect backoff math, publish error mapping, and the common owner-facing
%% source control API.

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
                    {error, iolist_to_binary(
                        [<<"connect: ">>, format_reason(Reason)])}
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
