-module(http_ffi).
-export([send_raw/2, send_raw_fast/2, send_raw_split/3, send_raw_late/4]).

%% Connect to 127.0.0.1:Port, send the raw HTTP packet, and return the
%% full response bytes. Unread request bodies are fine: the server answers
%% (e.g. 413) and closes the connection, which ends the receive loop.
send_raw(Port, Packet) when is_integer(Port), is_binary(Packet) ->
    {ok, Sock} = gen_tcp:connect(
        {127, 0, 0, 1}, Port, [binary, {active, false}, {packet, raw}], 5000
    ),
    ok = gen_tcp:send(Sock, Packet),
    Resp = recv_all(Sock, <<>>),
    gen_tcp:close(Sock),
    Resp.

%% Like send_raw/2 but returns as soon as headers + Content-Length body have
%% arrived (mist may keep the connection open even with Connection: close).
send_raw_fast(Port, Packet) when is_integer(Port), is_binary(Packet) ->
    {ok, Sock} = gen_tcp:connect(
        {127, 0, 0, 1}, Port, [binary, {active, false}, {packet, raw}], 5000
    ),
    ok = gen_tcp:send(Sock, Packet),
    Resp = recv_http_response(Sock, <<>>),
    gen_tcp:close(Sock),
    Resp.

%% Send headers and body in two separate writes (with a short pause so they
%% are parsed separately) and return the full response. Used to exercise
%% split headers/body framing.
send_raw_split(Port, Headers, Body) ->
    {ok, Sock} = gen_tcp:connect(
        {127, 0, 0, 1}, Port, [binary, {active, false}, {packet, raw}], 5000
    ),
    ok = gen_tcp:send(Sock, Headers),
    timer:sleep(25),
    ok = gen_tcp:send(Sock, Body),
    Resp = recv_http_response(Sock, <<>>),
    gen_tcp:close(Sock),
    Resp.

%% Send First, wait DelayMs, then send Second (ignoring errors if the server
%% already closed). Read until the server closes or a timeout occurs, returning
%% `{ResponseBytes, Closed}` so tests can verify both error responses and that
%% the connection was actually closed before/after delayed body/pipelined data.
send_raw_late(Port, First, Second, DelayMs) ->
    {ok, Sock} = gen_tcp:connect(
        {127, 0, 0, 1}, Port, [binary, {active, false}, {packet, raw}], 5000
    ),
    ok = gen_tcp:send(Sock, First),
    timer:sleep(DelayMs),
    _ = gen_tcp:send(Sock, Second),
    {Resp, Closed} = recv_until_closed(Sock, <<>>, 1000),
    gen_tcp:close(Sock),
    {Resp, Closed}.

recv_until_closed(Sock, Acc, Timeout) ->
    case gen_tcp:recv(Sock, 0, Timeout) of
        {ok, Data} ->
            recv_until_closed(Sock, <<Acc/binary, Data/binary>>, Timeout);
        {error, timeout} ->
            {Acc, false};
        {error, _} ->
            {Acc, true}
    end.

recv_http_response(Sock, Acc) ->
    case binary:match(Acc, <<"\r\n\r\n">>) of
        nomatch ->
            case gen_tcp:recv(Sock, 0, 5000) of
                {ok, Data} -> recv_http_response(Sock, <<Acc/binary, Data/binary>>);
                {error, _} -> Acc
            end;
        {HeadEnd, 4} ->
            RestStart = HeadEnd + 4,
            Rest = binary:part(Acc, RestStart, byte_size(Acc) - RestStart),
            Head = binary:part(Acc, 0, HeadEnd),
            case header_content_length(Head) of
                {ok, Length} when byte_size(Rest) >= Length ->
                    Acc;
                _ ->
                    case gen_tcp:recv(Sock, 0, 2000) of
                        {ok, Data} ->
                            recv_http_response(Sock, <<Acc/binary, Data/binary>>);
                        {error, _} ->
                            Acc
                    end
            end
    end.

header_content_length(Head) ->
    Lines = binary:split(Head, <<"\r\n">>, [global]),
    parse_content_length_lines(Lines).

parse_content_length_lines([]) ->
    error;
parse_content_length_lines([Line | Rest]) ->
    case binary:split(Line, <<":">>) of
        [Name, Value] ->
            case string:lowercase(Name) of
                <<"content-length">> ->
                    case catch binary_to_integer(string:trim(Value)) of
                        Len when is_integer(Len), Len >= 0 -> {ok, Len};
                        _ -> parse_content_length_lines(Rest)
                    end;
                _ ->
                    parse_content_length_lines(Rest)
            end;
        _ ->
            parse_content_length_lines(Rest)
    end.

recv_all(Sock, Acc) ->
    case gen_tcp:recv(Sock, 0, 5000) of
        {ok, Data} -> recv_all(Sock, <<Acc/binary, Data/binary>>);
        {error, closed} -> Acc;
        {error, timeout} -> Acc
    end.
