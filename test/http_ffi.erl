-module(http_ffi).
-export([
    send_raw/2,
    send_raw_fast/2,
    send_raw_split/3,
    send_raw_late/4,
    send_h2_request/3,
    send_h2_reset_then_valid_request/5,
    send_h2_data_on_stream/3,
    h2_has_rst_stream/3
]).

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

%% Send the HTTP/2 prior-knowledge preface followed by the mandatory empty
%% client SETTINGS frame.
send_h2_handshake(Sock) ->
    ok = gen_tcp:send(Sock, <<"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n">>),
    timer:sleep(25),
    ok = gen_tcp:send(Sock, <<0:24, 4:8, 0:8, 0:32>>),
    timer:sleep(25),
    ok.

encode_h2_headers(Context, ExtraHeaders) ->
    Headers = [
        {<<":method">>, <<"POST">>},
        {<<":scheme">>, <<"http">>},
        {<<":path">>, <<"/events/internal">>},
        {<<":authority">>, <<"127.0.0.1">>},
        {<<"content-type">>, <<"application/json">>}
        | ExtraHeaders
    ],
    {ok, {Block, NewContext}} = hpack:encode(Headers, Context),
    {Block, NewContext}.

h2_header_frame(StreamId, Block, EndStream) ->
    Flags = case EndStream of
        true -> 5;
        false -> 4
    end,
    <<
        (byte_size(Block)):24,
        1:8,
        Flags:8,
        0:1,
        StreamId:31,
        Block/binary
    >>.

h2_data_frame(StreamId, Body, EndStream) ->
    Flags = case EndStream of
        true -> 1;
        false -> 0
    end,
    <<
        (byte_size(Body)):24,
        0:8,
        Flags:8,
        0:1,
        StreamId:31,
        Body/binary
    >>.

h2_window_update_frame(StreamId, Increment) ->
    <<
        4:24,
        8:8,
        0:8,
        0:1,
        StreamId:31,
        0:1,
        Increment:31
    >>.

%% Send an HTTP/2 prior-knowledge handshake plus one POST request on stream 1
%% using HPACK and optional DATA body. ExtraHeaders is a list of
%% `{Name :: binary(), Value :: binary()}` produced from Gleam tuples.
%% Returns `{ResponseBytes, Closed}`.
send_h2_request(Port, ExtraHeaders, Body)
        when is_integer(Port), is_list(ExtraHeaders), is_binary(Body) ->
    {ok, Sock} = gen_tcp:connect(
        {127, 0, 0, 1}, Port, [binary, {active, false}, {packet, raw}], 5000
    ),
    send_h2_handshake(Sock),
    {Block, _Context} = encode_h2_headers(
        hpack:new_context(4096), ExtraHeaders
    ),
    Frames = case byte_size(Body) of
        0 ->
            h2_header_frame(1, Block, true);
        _ ->
            <<
                (h2_header_frame(1, Block, false))/binary,
                (h2_data_frame(1, Body, true))/binary
            >>
    end,
    ok = gen_tcp:send(Sock, Frames),
    {Resp, Closed} = recv_until_closed(Sock, <<>>, 1000),
    gen_tcp:close(Sock),
    {Resp, Closed}.

%% On one compliant HTTP/2 connection, send a duplicate-framing stream 1 with
%% in-flight DATA plus a WINDOW_UPDATE for that reset stream, followed by a
%% valid POST on stream 3. Returns `{ResponseBytes, Closed}`.
send_h2_reset_then_valid_request(
    Port,
    DuplicateHeaders,
    FirstBody,
    ValidHeaders,
    SecondBody
) when
    is_integer(Port),
    is_list(DuplicateHeaders),
    is_binary(FirstBody),
    is_list(ValidHeaders),
    is_binary(SecondBody)
->
    {ok, Sock} = gen_tcp:connect(
        {127, 0, 0, 1}, Port, [binary, {active, false}, {packet, raw}], 5000
    ),
    send_h2_handshake(Sock),
    Context0 = hpack:new_context(4096),
    {Block1, Context1} = encode_h2_headers(Context0, DuplicateHeaders),
    {Block2, _Context2} = encode_h2_headers(Context1, ValidHeaders),
    Frames = <<
        (h2_header_frame(1, Block1, false))/binary,
        (h2_data_frame(1, FirstBody, true))/binary,
        (h2_window_update_frame(1, 1))/binary,
        (h2_header_frame(3, Block2, false))/binary,
        (h2_data_frame(3, SecondBody, true))/binary
    >>,
    ok = gen_tcp:send(Sock, Frames),
    {Resp, Closed} = recv_until_closed(Sock, <<>>, 1000),
    gen_tcp:close(Sock),
    {Resp, Closed}.

%% Send an HTTP/2 handshake plus a DATA frame for a stream that was never
%% opened (used to verify unknown streams are still protocol errors).
send_h2_data_on_stream(Port, StreamId, Body)
        when is_integer(Port), is_integer(StreamId), is_binary(Body) ->
    {ok, Sock} = gen_tcp:connect(
        {127, 0, 0, 1}, Port, [binary, {active, false}, {packet, raw}], 5000
    ),
    send_h2_handshake(Sock),
    ok = gen_tcp:send(Sock, h2_data_frame(StreamId, Body, true)),
    {Resp, Closed} = recv_until_closed(Sock, <<>>, 1000),
    gen_tcp:close(Sock),
    {Resp, Closed}.

%% Scan HTTP/2 frames in Response for a RST_STREAM (type 3, length 4) on
%% StreamId with ErrorCode (PROTOCOL_ERROR = 1).
h2_has_rst_stream(
    <<4:24, 3:8, _Flags:8, 0:1, StreamId:31, ErrorCode:32, _Rest/binary>>,
    StreamId,
    ExpectedError
) ->
    ErrorCode =:= ExpectedError;
h2_has_rst_stream(
    <<Length:24, _Type:8, _Flags:8, 0:1, _Id:31, _Payload:Length/binary,
        Rest/binary>>,
    StreamId,
    ExpectedError
) ->
    h2_has_rst_stream(Rest, StreamId, ExpectedError);
h2_has_rst_stream(_, _, _) ->
    false.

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
