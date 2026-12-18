-module(http_keepalive_ffi).
-export([
    start/1,
    stop/1,
    connection_count/1,
    request_count/1,
    requests/1,
    profile_configured/0
]).

%% Local HTTP/1.1 test server for delivery keep-alive tests.
%%
%% Binds 127.0.0.1:0 and serves multiple requests per TCP connection
%% (HTTP/1.1 persistent connections). Scenarios:
%%   <<"ok">>        - 200 OK, keep connection alive
%%   <<"first_429">> - first request 429 + Retry-After: 2, later 200 OK
%%   <<"close">>     - 200 OK with Connection: close, close after each request
%%
%% Counts accepted TCP connections and completed requests separately, and
%% records each request as {Method, Target, Headers, Body}. Headers are
%% lowercased names with trimmed values.

-define(TAB, http_keepalive_ffi_tab).
-define(RECV_TIMEOUT, 5000).

start(Scenario) when is_binary(Scenario) ->
    ok = ensure_table(),
    {ok, Listen} = gen_tcp:listen(
        0,
        [binary, {active, false}, {reuseaddr, true}, {ip, {127, 0, 0, 1}}]
    ),
    {ok, Port} = inet:port(Listen),
    true = ets:insert(?TAB, [
        {{connections, Port}, 0},
        {{requests_count, Port}, 0},
        {{request_seq, Port}, 0}
    ]),
    Listener = spawn(fun() -> accept_loop(Listen, Port, Scenario) end),
    true = ets:insert(?TAB, {{listener, Port}, Listener}),
    Port.

stop(Port) when is_integer(Port) ->
    case ets:lookup(?TAB, {listener, Port}) of
        [{_, Pid}] ->
            Ref = erlang:monitor(process, Pid),
            exit(Pid, kill),
            receive
                {'DOWN', Ref, process, Pid, _} -> ok
            after 1000 ->
                    erlang:demonitor(Ref, [flush]),
                    ok
            end,
            true = ets:delete(?TAB, {listener, Port});
        [] ->
            ok
    end,
    _ = ets:match_delete(?TAB, {{connections, Port}, '_'}),
    _ = ets:match_delete(?TAB, {{requests_count, Port}, '_'}),
    _ = ets:match_delete(?TAB, {{request_seq, Port}, '_'}),
    _ = ets:match_delete(?TAB, {{request, Port, '_'}, '_'}),
    ok.

connection_count(Port) when is_integer(Port) ->
    lookup_counter({connections, Port}).

request_count(Port) when is_integer(Port) ->
    lookup_counter({requests_count, Port}).

requests(Port) when is_integer(Port) ->
    Matches = ets:match_object(?TAB, {{request, Port, '_'}, '_'}),
    Sorted = lists:keysort(1, Matches),
    [Request || {{request, _, _Seq}, Request} <- Sorted].

%% Verifies the global default httpc profile has vectum's options applied
%% (ipfamily moved off per-request socket_opts, max_sessions raised).
profile_configured() ->
    {ok, _} = application:ensure_all_started(inets),
    case catch httpc:get_options([ipfamily, max_sessions]) of
        {ok, Opts} ->
            proplists:get_value(ipfamily, Opts) =:= inet6fb4 andalso
                proplists:get_value(max_sessions, Opts) =:= 16;
        _ ->
            false
    end.

lookup_counter(Key) ->
    case ets:lookup(?TAB, Key) of
        [{_, Count}] -> Count;
        [] -> -1
    end.

ensure_table() ->
    case ets:info(?TAB) of
        undefined ->
            _ = ets:new(?TAB, [named_table, public, set]),
            ok;
        _ ->
            ok
    end.

accept_loop(Listen, Port, Scenario) ->
    case gen_tcp:accept(Listen) of
        {ok, Sock} ->
            _ = ets:update_counter(?TAB, {connections, Port}, {2, 1}),
            Pid = spawn_link(fun() ->
                receive
                    go -> connection_loop(Sock, Port, Scenario, <<>>)
                end
            end),
            ok = gen_tcp:controlling_process(Sock, Pid),
            Pid ! go,
            accept_loop(Listen, Port, Scenario);
        {error, closed} ->
            ok;
        {error, _} ->
            accept_loop(Listen, Port, Scenario)
    end.

connection_loop(Sock, Port, Scenario, Buffer) ->
    case parse_request(Buffer) of
        {ok, Method, Target, Headers, Body, Rest} ->
            Seq = ets:update_counter(?TAB, {request_seq, Port}, {2, 1}),
            _ = ets:update_counter(?TAB, {requests_count, Port}, {2, 1}),
            true = ets:insert(
                ?TAB,
                {{request, Port, Seq}, {Method, Target, Headers, Body}}
            ),
            {Response, ScenarioKeepAlive} = response(Scenario, Seq),
            _ = gen_tcp:send(Sock, Response),
            KeepAlive = ScenarioKeepAlive andalso
                not connection_close_requested(Headers),
            case KeepAlive of
                true ->
                    connection_loop(Sock, Port, Scenario, Rest);
                false ->
                    _ = gen_tcp:close(Sock),
                    ok
            end;
        need_more ->
            case gen_tcp:recv(Sock, 0, ?RECV_TIMEOUT) of
                {ok, Data} ->
                    connection_loop(
                        Sock,
                        Port,
                        Scenario,
                        <<Buffer/binary, Data/binary>>
                    );
                {error, _} ->
                    _ = gen_tcp:close(Sock),
                    ok
            end
    end.

connection_close_requested(Headers) ->
    case lists:keyfind(<<"connection">>, 1, Headers) of
        {_, Value} -> string:lowercase(Value) =:= <<"close">>;
        false -> false
    end.

response(<<"ok">>, _Seq) ->
    {ok_response(<<"200 OK">>, keep_alive), true};
response(<<"first_429">>, 1) ->
    {<<"HTTP/1.1 429 Too Many Requests\r\n"
       "Retry-After: 2\r\n"
       "Content-Length: 0\r\n"
       "\r\n">>, true};
response(<<"first_429">>, _Seq) ->
    {ok_response(<<"200 OK">>, keep_alive), true};
response(<<"close">>, _Seq) ->
    {ok_response(<<"200 OK">>, close), false}.

ok_response(ReasonPhrase, keep_alive) ->
    <<"HTTP/1.1 ", ReasonPhrase/binary, "\r\n"
      "Content-Length: 0\r\n"
      "\r\n">>;
ok_response(ReasonPhrase, close) ->
    <<"HTTP/1.1 ", ReasonPhrase/binary, "\r\n"
      "Content-Length: 0\r\n"
      "Connection: close\r\n"
      "\r\n">>.

parse_request(Buffer) ->
    case binary:match(Buffer, <<"\r\n\r\n">>) of
        nomatch ->
            need_more;
        {HeadEnd, 4} ->
            Head = binary:part(Buffer, 0, HeadEnd),
            Rest = binary:part(
                Buffer,
                HeadEnd + 4,
                byte_size(Buffer) - HeadEnd - 4
            ),
            parse_head(Head, Rest)
    end.

parse_head(Head, Rest) ->
    [RequestLine | HeaderLines] = binary:split(Head, <<"\r\n">>, [global]),
    case binary:split(RequestLine, <<" ">>, [global]) of
        [Method, Target, _Version] ->
            Headers = parse_headers(HeaderLines, []),
            Length = content_length(Headers),
            case byte_size(Rest) >= Length of
                true ->
                    Body = binary:part(Rest, 0, Length),
                    Remaining = binary:part(
                        Rest,
                        Length,
                        byte_size(Rest) - Length
                    ),
                    {ok, Method, Target, Headers, Body, Remaining};
                false ->
                    need_more
            end;
        _ ->
            need_more
    end.

parse_headers([], Acc) ->
    lists:reverse(Acc);
parse_headers([Line | Rest], Acc) ->
    case binary:split(Line, <<":">>) of
        [Name, Value] ->
            Header = {string:lowercase(string:trim(Name)), string:trim(Value)},
            parse_headers(Rest, [Header | Acc]);
        _ ->
            parse_headers(Rest, Acc)
    end.

content_length(Headers) ->
    case lists:keyfind(<<"content-length">>, 1, Headers) of
        {_, Value} ->
            case catch binary_to_integer(Value) of
                Length when is_integer(Length), Length >= 0 -> Length;
                _ -> 0
            end;
        false ->
            0
    end.
