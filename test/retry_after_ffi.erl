-module(retry_after_ffi).
-export([start/0, start/1, request_count/1, stop/1]).

%% Local HTTP/1.1 test server for Retry-After delivery tests.
%%
%% Binds 127.0.0.1:0 (kernel-assigned port), then answers each accepted
%% connection exactly once and closes it. start/0 is the F1 regression
%% scenario (503 + Retry-After: 1 once, then 200). start/1 selects a named
%% scenario; response()/2 below maps the name to a canned response body.
%%
%% httpc (inets) transparently retries a 503 with a parseable Retry-After
%% once unless {autoretry, 0} is set, so a retrying client produces two
%% connections. request_count/1 reports how many requests arrived; stop/1
%% closes the listener.

-define(TAB, retry_after_ffi_tab).
-define(ACCEPT_TIMEOUT, 1000).

%% F1 regression: 1st request gets 503 + Retry-After: 1, later ones 200.
start() ->
    start(<<"f1_503">>).

start(Scenario) when is_binary(Scenario) ->
    ok = ensure_table(),
    {ok, Listen} = gen_tcp:listen(
        0,
        [binary, {active, false}, {reuseaddr, true}, {ip, {127, 0, 0, 1}}]
    ),
    {ok, Port} = inet:port(Listen),
    Pid = spawn(fun() -> loop(Listen, Scenario, 0) end),
    true = ets:insert(?TAB, {Port, Pid}),
    Port.

stop(Port) when is_integer(Port) ->
    case ets:lookup(?TAB, Port) of
        [{Port, Pid}] ->
            ets:delete(?TAB, Port),
            exit(Pid, kill),
            ok;
        [] ->
            ok
    end.

request_count(Port) when is_integer(Port) ->
    case ets:lookup(?TAB, Port) of
        [{Port, Pid}] ->
            Pid ! {count, self()},
            receive
                {count_resp, Count} -> Count
            after 2000 ->
                    -1
            end;
        [] ->
            -1
    end.

ensure_table() ->
    case ets:info(?TAB) of
        undefined ->
            _ = ets:new(?TAB, [named_table, public, set]),
            ok;
        _ ->
            ok
    end.

loop(Listen, Scenario, Count) ->
    receive
        {count, From} ->
            From ! {count_resp, Count},
            loop(Listen, Scenario, Count)
    after 0 ->
            case gen_tcp:accept(Listen, ?ACCEPT_TIMEOUT) of
                {ok, Sock} ->
                    _ = read_request(Sock),
                    ok = gen_tcp:send(Sock, response(Scenario, Count)),
                    gen_tcp:close(Sock),
                    loop(Listen, Scenario, Count + 1);
                {error, timeout} ->
                    loop(Listen, Scenario, Count);
                {error, closed} ->
                    ok
            end
    end.

%% Response bodies per scenario (one connection each; f1_503 switches to
%% 200 after the first request).
response(<<"f1_503">>, 0) ->
    <<"HTTP/1.1 503 Service Unavailable\r\n"
      "Retry-After: 1\r\n"
      "Content-Length: 0\r\n"
      "Connection: close\r\n"
      "\r\n">>;
response(<<"f1_503">>, _) ->
    ok_response(<<"200 OK">>);
response(<<"ra2">>, _) ->
    <<"HTTP/1.1 429 Too Many Requests\r\n"
      "Retry-After: 2\r\n"
      "Content-Length: 0\r\n"
      "Connection: close\r\n"
      "\r\n">>;
response(<<"malformed">>, _) ->
    <<"HTTP/1.1 429 Too Many Requests\r\n"
      "Retry-After: not-a-date\r\n"
      "Content-Length: 0\r\n"
      "Connection: close\r\n"
      "\r\n">>;
response(<<"past_date">>, _) ->
    %% 固定の過去 GMT 日時。TZ に依存しない。
    <<"HTTP/1.1 429 Too Many Requests\r\n"
      "Retry-After: Wed, 21 Oct 2015 07:28:00 GMT\r\n"
      "Content-Length: 0\r\n"
      "Connection: close\r\n"
      "\r\n">>;
response(<<"future_date">>, _) ->
    %% 2 分後の HTTP-date。UTC の universal time から直接 RFC 1123 形式を
    %% 組み立てるため、ホストの TZ (httpd_util:rfc1123_date/1 の
    %% ローカル時刻変換) に依存しない。
    TargetSec = erlang:system_time(second) + 120,
    Future = rfc1123_utc(TargetSec),
    <<"HTTP/1.1 429 Too Many Requests\r\n"
      "Retry-After: ", Future/binary, "\r\n"
      "Content-Length: 0\r\n"
      "Connection: close\r\n"
      "\r\n">>;
response(<<"empty">>, _) ->
    <<"HTTP/1.1 429 Too Many Requests\r\n"
      "Retry-After:\r\n"
      "Content-Length: 0\r\n"
      "Connection: close\r\n"
      "\r\n">>;
response(<<"whitespace">>, _) ->
    <<"HTTP/1.1 429 Too Many Requests\r\n"
      "Retry-After: \t   \r\n"
      "Content-Length: 0\r\n"
      "Connection: close\r\n"
      "\r\n">>;
response(<<"mixed_case">>, _) ->
    <<"HTTP/1.1 503 Service Unavailable\r\n"
      "rEtRy-AfTeR: 3\r\n"
      "Content-Length: 0\r\n"
      "Connection: close\r\n"
      "\r\n">>;
response(<<"invalid_header_name">>, _) ->
    <<"HTTP/1.1 429 Too Many Requests\r\n"
      "X-", 255, ": bad\r\n"
      "Content-Length: 0\r\n"
      "Connection: close\r\n"
      "\r\n">>;
response(<<"invalid_header_before_ra">>, _) ->
    <<"HTTP/1.1 429 Too Many Requests\r\n"
      "X-", 255, ": bad\r\n"
      "Retry-After: 2\r\n"
      "Content-Length: 0\r\n"
      "Connection: close\r\n"
      "\r\n">>;
response(<<"rfc850_past">>, _) ->
    %% obsolete RFC 850 形式 (2 桁年)。RFC 9110 では 50 年超の未来は
    %% 直近の過去年 (1994) として解釈する。
    <<"HTTP/1.1 429 Too Many Requests\r\n"
      "Retry-After: Sunday, 06-Nov-94 08:49:37 GMT\r\n"
      "Content-Length: 0\r\n"
      "Connection: close\r\n"
      "\r\n">>;
response(<<"asctime_past">>, _) ->
    %% obsolete asctime 形式。1994 年は過去なので即時 (0ms)。
    <<"HTTP/1.1 429 Too Many Requests\r\n"
      "Retry-After: Sun Nov  6 08:49:37 1994\r\n"
      "Content-Length: 0\r\n"
      "Connection: close\r\n"
      "\r\n">>;
response(<<"huge">>, _) ->
    %% 999_999_999_999 秒 (24h 上限を大きく超過)。
    <<"HTTP/1.1 429 Too Many Requests\r\n"
      "Retry-After: 999999999999\r\n"
      "Content-Length: 0\r\n"
      "Connection: close\r\n"
      "\r\n">>;
response(<<"ok200">>, _) ->
    ok_response(<<"200 OK">>);
response(<<"bad400">>, _) ->
    ok_response(<<"400 Bad Request">>).

ok_response(ReasonPhrase) ->
    <<"HTTP/1.1 ", ReasonPhrase/binary, "\r\n"
      "Content-Length: 0\r\n"
      "Connection: close\r\n"
      "\r\n">>.

%% Unix 秒を UTC の IMF-fixdate (RFC 1123) に変換する。ホストの TZ に
%% 依存しない (httpd_util:rfc1123_date/1 はローカル時刻を GMT に変換する)。
rfc1123_utc(Secs) ->
    {{Year, Month, Day}, {Hour, Minute, Second}} =
        calendar:system_time_to_universal_time(Secs, second),
    DayName = element(
        calendar:day_of_the_week({Year, Month, Day}),
        {"Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"}
    ),
    MonthName = element(Month, {
        "Jan", "Feb", "Mar", "Apr", "May", "Jun",
        "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"
    }),
    iolist_to_binary([
        DayName, ", ", pad2(Day), " ", MonthName, " ",
        integer_to_list(Year), " ", pad2(Hour), ":", pad2(Minute), ":",
        pad2(Second), " GMT"
    ]).

pad2(N) when N < 10 ->
    [$0, $0 + N];
pad2(N) ->
    integer_to_list(N).

%% Read until the request head plus any Content-Length body has arrived, so
%% the response is not sent while the client is still writing. gen_tcp:recv
%% with length 0 returns whatever is buffered (head and body may share one
%% chunk), so the total accumulated size is what counts.
read_request(Sock) ->
    recv_until_complete(Sock, <<>>).

recv_until_complete(Sock, Acc) ->
    case request_complete(Acc) of
        true ->
            ok;
        false ->
            case gen_tcp:recv(Sock, 0, 5000) of
                {ok, Data} -> recv_until_complete(Sock, <<Acc/binary, Data/binary>>);
                {error, _} -> ok
            end
    end.

request_complete(Acc) ->
    case binary:match(Acc, <<"\r\n\r\n">>) of
        nomatch ->
            false;
        {_, HeadEnd} ->
            case content_length(binary:part(Acc, 0, HeadEnd)) of
                error -> true;
                {ok, Len} -> byte_size(Acc) >= HeadEnd + 4 + Len
            end
    end.

content_length(Head) ->
    Lines = binary:split(Head, <<"\r\n">>, [global]),
    content_length(Lines, error).

content_length([], Acc) ->
    Acc;
content_length([Line | Rest], Acc) ->
    case binary:split(Line, <<":">>) of
        [Name, Value] ->
            case string:lowercase(Name) of
                <<"content-length">> ->
                    case catch binary_to_integer(string:trim(Value)) of
                        Len when is_integer(Len) -> {ok, Len};
                        _ -> content_length(Rest, Acc)
                    end;
                _ ->
                    content_length(Rest, Acc)
            end;
        _ ->
            content_length(Rest, Acc)
    end.
