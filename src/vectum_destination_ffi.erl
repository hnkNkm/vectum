-module(vectum_destination_ffi).
-export([
    nats_key/4,
    mqtt_key/6,
    session_registry_put/1,
    session_registry_get/0,
    session_registry_clear/0,
    manager_put/1,
    manager_get/0,
    manager_clear/0,
    stop_session/1,
    retire_session/1,
    shutdown_hook_put/1,
    shutdown_hook_get/0,
    shutdown_hook_clear/0
]).

%% Shared helpers for persistent destination sessions:
%% - opaque connection identity keys (SHA-256 of a length-prefixed canonical
%%   tuple; credentials never appear in logs, diagnostics, or map keys)
%% - immutable persistent_term registries for the active session map and the
%%   current manager pid
%% - protocol-independent session stop/retire notifications
%% - post-drain shutdown hook storage used by vectum/shutdown.gleam

%% ------------------------------------------------------------------
%% Connection identity keys
%% ------------------------------------------------------------------

%% NATS identity: protocol + broker URL + auth credentials (TLS is implied by
%% the broker scheme). Subject/timeout are per-request and excluded.
nats_key(Broker, Token, Username, Password) ->
    canonical_hash([<<"nats">>, Broker, Token, Username, Password]).

%% MQTT identity: protocol + broker URL + username/password + configured
%% client_id (or its absence) + keepalive. Topic/QoS/retain are per-request
%% and excluded.
mqtt_key(Broker, Username, Password, ClientIdKind, ClientId, Keepalive) ->
    canonical_hash([
        <<"mqtt">>, Broker, Username, Password, ClientIdKind, ClientId,
        integer_to_binary(Keepalive)
    ]).

canonical_hash(Fields) ->
    Data = iolist_to_binary([
        [<<(byte_size(Bin)):32/unsigned-big>>, Bin]
        || Field <- Fields, Bin <- [to_bin(Field)]
    ]),
    hex(crypto:hash(sha256, Data)).

to_bin(Bin) when is_binary(Bin) -> Bin;
to_bin(Int) when is_integer(Int) -> integer_to_binary(Int);
to_bin(Atom) when is_atom(Atom) -> atom_to_binary(Atom, utf8);
to_bin(Term) -> iolist_to_binary(io_lib:format("~0p", [Term])).

hex(Bin) when is_binary(Bin) ->
    << <<(hex_digit(N)):8>> || <<N:4>> <= Bin >>.

hex_digit(N) when N < 10 -> $0 + N;
hex_digit(N) -> $a + (N - 10).

%% ------------------------------------------------------------------
%% Session map / manager registry
%% ------------------------------------------------------------------

session_registry_put(Sessions) ->
    _ = persistent_term:put(vectum_destination_sessions, Sessions),
    nil.

session_registry_get() ->
    case persistent_term:get(vectum_destination_sessions, undefined) of
        undefined -> {error, nil};
        Sessions -> {ok, Sessions}
    end.

session_registry_clear() ->
    _ = persistent_term:erase(vectum_destination_sessions),
    nil.

manager_put(Pid) when is_pid(Pid) ->
    _ = persistent_term:put(vectum_destination_manager, Pid),
    nil;
manager_put(_) ->
    nil.

manager_get() ->
    case persistent_term:get(vectum_destination_manager, undefined) of
        undefined -> {error, nil};
        Pid when is_pid(Pid) -> {ok, Pid};
        _ -> {error, nil}
    end.

manager_clear() ->
    _ = persistent_term:erase(vectum_destination_manager),
    nil.

%% ------------------------------------------------------------------
%% Session notifications
%% ------------------------------------------------------------------

stop_session(Pid) when is_pid(Pid) ->
    Pid ! session_stop,
    nil;
stop_session(_) ->
    nil.

retire_session(Pid) when is_pid(Pid) ->
    Pid ! session_retire,
    nil;
retire_session(_) ->
    nil.

%% ------------------------------------------------------------------
%% Post-drain shutdown hook
%% ------------------------------------------------------------------

shutdown_hook_put(Fun) when is_function(Fun, 1) ->
    _ = persistent_term:put(vectum_destination_shutdown_hook, Fun),
    nil;
shutdown_hook_put(_) ->
    nil.

shutdown_hook_get() ->
    case persistent_term:get(vectum_destination_shutdown_hook, undefined) of
        undefined -> {error, nil};
        Fun when is_function(Fun, 1) -> {ok, Fun};
        _ -> {error, nil}
    end.

shutdown_hook_clear() ->
    _ = persistent_term:erase(vectum_destination_shutdown_hook),
    nil.
