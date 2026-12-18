-module(tls_proxy_ffi).
-export([
    start/1,
    stop/1,
    handshake_ok/1,
    handshake_failed/1,
    connections/1,
    active_connections/1,
    with_trusted_ca/1,
    with_missing_cacerts/1
]).

-include_lib("public_key/include/public_key.hrl").

%% TLS-terminating proxy used by the NATS/MQTT TLS verification tests.
%%
%% Listens on 127.0.0.1:0 with a test certificate (SAN dNSName "localhost")
%% signed by a generated test root CA. After a successful TLS handshake it
%% forwards plaintext bytes to TargetPort so the existing fake NATS/MQTT
%% brokers can be reused unchanged. Failed handshakes are counted and never
%% reach the target.
%%
%% with_trusted_ca/1 temporarily loads the test root CA into public_key's
%% cached CA store via cacerts_load/1 (the same API production verification
%% calls through cacerts_get/0) and restores the previous CA set afterwards.
%% Production code is not modified and still uses {verify, verify_peer}.

-define(TAB, tls_proxy_ffi_servers).
-define(ACCEPT_TIMEOUT, 250).

start(TargetPort) when is_integer(TargetPort) ->
    {ok, _} = application:ensure_all_started(ssl),
    ok = ensure_table(),
    {_, ServerCert, ServerKey} = ensure_material(),
    Self = self(),
    Pid = spawn(fun() ->
        server_init(Self, TargetPort, ServerCert, ServerKey)
    end),
    receive
        {tls_proxy_ready, Pid, Port} ->
            true = ets:insert(?TAB, {Port, Pid}),
            Port
    after 5000 ->
            exit(tls_proxy_start_timeout)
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

handshake_ok(Port) when is_integer(Port) ->
    call_stat(Port, handshake_ok).

handshake_failed(Port) when is_integer(Port) ->
    call_stat(Port, handshake_failed).

connections(Port) when is_integer(Port) ->
    call_stat(Port, connections).

active_connections(Port) when is_integer(Port) ->
    call_stat(Port, active_connections).

with_trusted_ca(Fun) when is_function(Fun, 0) ->
    {RootDER, _, _} = ensure_material(),
    Old = try public_key:cacerts_get() of
              Certs when is_list(Certs) -> Certs;
              _ -> []
          catch _:_ -> []
          end,
    CaFile = tmp_file("vectum-test-ca"),
    ok = file:write_file(
        CaFile,
        public_key:pem_encode([{'Certificate', RootDER, not_encrypted}])
    ),
    ok = public_key:cacerts_load(CaFile),
    _ = file:delete(CaFile),
    try
        Fun()
    after
        restore_cacerts(Old)
    end.

with_missing_cacerts(Fun) when is_function(Fun, 0) ->
    {ok, _} = application:ensure_all_started(public_key),
    OldEnv = application:get_env(public_key, cacerts_path),
    Old = try public_key:cacerts_get() of
              Certs when is_list(Certs) -> Certs;
              _ -> []
          catch _:_ -> []
          end,
    BadPath = tmp_file("vectum-missing-ca"),
    _ = file:delete(BadPath),
    _ = public_key:cacerts_clear(),
    ok = application:set_env(public_key, cacerts_path, BadPath),
    try
        Fun()
    after
        case OldEnv of
            undefined ->
                application:unset_env(public_key, cacerts_path);
            {ok, Value} ->
                application:set_env(public_key, cacerts_path, Value)
        end,
        _ = restore_cacerts(Old),
        ok
    end.

call_stat(Port, Query) ->
    case ets:lookup(?TAB, Port) of
        [{Port, Pid}] -> call_pid(Pid, Query);
        [] -> -1
    end.

call_pid(Pid, Query) ->
    Ref = make_ref(),
    Pid ! {call, self(), Ref, Query},
    receive
        {Ref, Reply} -> Reply
    after 2000 ->
            timeout
    end.

ensure_table() ->
    case ets:info(?TAB) of
        undefined ->
            _ = ets:new(?TAB, [named_table, public, set]),
            ok;
        _ ->
            ok
    end.

ensure_material() ->
    case ets:lookup(?TAB, material) of
        [{material, Material}] ->
            Material;
        [] ->
            RootOpts = [{key, {rsa, 2048, 65537}}, {digest, sha256}],
            Root = public_key:pkix_test_root_cert(
                "Vectum Test CA", RootOpts
            ),
            #{cert := RootDER, key := RootKey} = Root,
            SAN = #'Extension'{
                extnID = ?'id-ce-subjectAltName',
                critical = false,
                extnValue = [{dNSName, "localhost"}]
            },
            PeerOpts = [
                {key, {rsa, 2048, 65537}},
                {digest, sha256},
                {extensions, [SAN]}
            ],
            RootMap = #{cert => RootDER, key => RootKey},
            Data = public_key:pkix_test_data(#{
                server_chain => #{
                    root => RootMap,
                    intermediates => [],
                    peer => PeerOpts
                },
                client_chain => #{
                    root => RootMap,
                    intermediates => [],
                    peer => PeerOpts
                }
            }),
            ServerConf = maps:get(server_config, Data),
            Cert = proplists:get_value(cert, ServerConf),
            Key = proplists:get_value(key, ServerConf),
            Material = {RootDER, Cert, Key},
            true = ets:insert(?TAB, {material, Material}),
            Material
    end.

restore_cacerts([]) ->
    _ = public_key:cacerts_clear(),
    ok;
restore_cacerts(Certs) ->
    File = tmp_file("vectum-old-ca"),
    Pem = public_key:pem_encode([
        {'Certificate', Der, not_encrypted}
        || #cert{der = Der} <- Certs
    ]),
    Result = case file:write_file(File, Pem) of
        ok ->
            Loaded = case public_key:cacerts_load(File) of
                ok -> ok;
                _ -> public_key:cacerts_load()
            end,
            _ = file:delete(File),
            Loaded;
        _ ->
            public_key:cacerts_load()
    end,
    Result.

tmp_file(Prefix) ->
    Base = case os:getenv("TMPDIR") of
        false -> "/tmp";
        "" -> "/tmp";
        Dir -> Dir
    end,
    Unique = integer_to_list(erlang:unique_integer([positive])),
    filename:join(Base, Prefix ++ "-" ++ Unique ++ ".pem").

server_init(Starter, TargetPort, Cert, Key) ->
    process_flag(trap_exit, true),
    ServerOpts = [
        binary,
        {active, false},
        {reuseaddr, true},
        {ip, {127, 0, 0, 1}},
        {cert, Cert},
        {key, Key}
    ],
    {ok, Listen} = ssl:listen(0, ServerOpts),
    {ok, {_Addr, Port}} = ssl:sockname(Listen),
    Main = self(),
    Acceptor = spawn_link(fun() ->
        accept_loop(Listen, Main, TargetPort)
    end),
    Starter ! {tls_proxy_ready, Main, Port},
    server_loop(#{
        listen => Listen,
        acceptor => Acceptor,
        conns => #{},
        accepted => 0,
        ok => 0,
        failed => 0
    }).

accept_loop(Listen, Main, TargetPort) ->
    case ssl:transport_accept(Listen, ?ACCEPT_TIMEOUT) of
        {ok, Sock} ->
            Pid = spawn(fun() ->
                receive
                    {go, OwnedSock} ->
                        proxy_conn(OwnedSock, Main, TargetPort)
                end
            end),
            case ssl:controlling_process(Sock, Pid) of
                ok ->
                    Pid ! {go, Sock},
                    Main ! {new_conn, Pid};
                {error, _} ->
                    exit(Pid, kill),
                    _ = ssl:close(Sock)
            end,
            accept_loop(Listen, Main, TargetPort);
        {error, timeout} ->
            accept_loop(Listen, Main, TargetPort);
        {error, _} ->
            ok
    end.

proxy_conn(Sock, Main, TargetPort) ->
    case ssl:handshake(Sock, 5000) of
        {ok, TlsSock} ->
            Main ! {handshake_ok, self()},
            TcpOpts = [
                binary,
                {active, false},
                {packet, raw},
                {nodelay, true}
            ],
            case gen_tcp:connect(
                {127, 0, 0, 1}, TargetPort, TcpOpts, 5000
            ) of
                {ok, TcpSock} ->
                    _ = ssl:setopts(TlsSock, [{active, once}]),
                    _ = inet:setopts(TcpSock, [{active, once}]),
                    pump(TlsSock, TcpSock);
                {error, _} ->
                    _ = ssl:close(TlsSock),
                    ok
            end;
        {error, _} ->
            Main ! {handshake_failed, self()},
            _ = ssl:close(Sock),
            ok
    end.

pump(TlsSock, TcpSock) ->
    receive
        {ssl, TlsSock, Data} ->
            case gen_tcp:send(TcpSock, Data) of
                ok ->
                    case ssl:setopts(TlsSock, [{active, once}]) of
                        ok -> pump(TlsSock, TcpSock);
                        _ -> close_both(TlsSock, TcpSock)
                    end;
                _ ->
                    close_both(TlsSock, TcpSock)
            end;
        {tcp, TcpSock, Data} ->
            case ssl:send(TlsSock, Data) of
                ok ->
                    case inet:setopts(TcpSock, [{active, once}]) of
                        ok -> pump(TlsSock, TcpSock);
                        _ -> close_both(TlsSock, TcpSock)
                    end;
                _ ->
                    close_both(TlsSock, TcpSock)
            end;
        {ssl_closed, TlsSock} ->
            close_both(TlsSock, TcpSock);
        {tcp_closed, TcpSock} ->
            close_both(TlsSock, TcpSock);
        {ssl_error, TlsSock, _} ->
            close_both(TlsSock, TcpSock);
        {tcp_error, TcpSock, _} ->
            close_both(TlsSock, TcpSock);
        _ ->
            pump(TlsSock, TcpSock)
    end.

close_both(TlsSock, TcpSock) ->
    _ = ssl:close(TlsSock),
    _ = gen_tcp:close(TcpSock),
    ok.

server_loop(State) ->
    receive
        {new_conn, Pid} ->
            Ref = erlang:monitor(process, Pid),
            Conns = maps:put(Pid, Ref, maps:get(conns, State)),
            server_loop(State#{
                conns => Conns,
                accepted => maps:get(accepted, State) + 1
            });
        {handshake_ok, _Pid} ->
            server_loop(State#{ok => maps:get(ok, State) + 1});
        {handshake_failed, _Pid} ->
            server_loop(State#{failed => maps:get(failed, State) + 1});
        {'DOWN', Ref, process, Pid, _Reason} ->
            Conns0 = maps:get(conns, State),
            case maps:get(Pid, Conns0, undefined) of
                Ref ->
                    server_loop(State#{conns => maps:remove(Pid, Conns0)});
                _ ->
                    server_loop(State)
            end;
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
handle_call(handshake_ok, State) ->
    {maps:get(ok, State), State};
handle_call(handshake_failed, State) ->
    {maps:get(failed, State), State};
handle_call(stop, State) ->
    _ = ssl:close(maps:get(listen, State)),
    _ = exit(maps:get(acceptor, State), kill),
    maps:foreach(
        fun(Pid, _) -> exit(Pid, kill) end,
        maps:get(conns, State)
    ),
    {ok, stop};
handle_call(_Unknown, State) ->
    {{error, unknown}, State}.
