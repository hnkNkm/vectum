-module(vectum_httpc_ffi).
-export([post/5, tls_options/1]).

%% One-shot HTTP POST via inets httpc for vectum/delivery.gleam.
%%
%% gleam_httpc は per-request HTTP options を [autoredirect, timeout] しか
%% 渡せないため、OTP の httpc 既定 (autoretry = infinity) がそのまま効き、
%% 503 + Retry-After に対してタイムアウト内に透過的に 1 回再送される (F1)。
%% vectum のリトライ勘定から隠れる再送を防ぐため {autoretry, 0} を明示し、
%% 503 はそのまま呼び出し元に返す。リダイレクト追従も gleam_httpc と
%% 同じく無効 ({autoredirect, false})。
%%
%% https はサーバ証明書をシステム CA ストアに対して検証する
%% (verify_peer + cacerts + ホスト名チェック) ことを明示する。
%%
%% 戻り値: {ok, {Status, RetryAfterHint}} | {error, Reason}
%% (Reason は詳細文字列バイナリ)。RetryAfterHint は gleam 側の
%% Option(Int) 表現で、408 / 429 / 5xx の応答に有効な Retry-After が
%% あった場合 {some, DelayMs}、それ以外は none を返す (#37)。
%% DelayMs は「今から待つべきミリ秒」(クランプ前・jitter なし)。
%% クランプと backoff との優先順位は gleam 側 (retry.gleam) が決める。

post(Url, Headers, ContentType, Body, TimeoutMs)
when is_binary(Url), is_list(Headers), is_binary(ContentType),
     is_binary(Body), is_integer(TimeoutMs) ->
    ok = ensure_started(inets),
    ok = ensure_httpc_profile(),
    UrlList = unicode:characters_to_list(Url),
    ErlHeaders = [
        {unicode:characters_to_list(K), unicode:characters_to_list(V)}
     || {K, V} <- Headers
    ],
    HttpOptions = [
        {autoretry, 0},
        {timeout, TimeoutMs},
        {autoredirect, false}
        | tls_options(UrlList)
    ],
    Request = {
        UrlList,
        ErlHeaders,
        unicode:characters_to_list(ContentType),
        Body
    },
    Options = [{body_format, binary}],
    case httpc:request(post, Request, HttpOptions, Options) of
        {ok, {{_, Status, _}, RespHeaders, _}} when is_integer(Status) ->
            {ok, {Status, retry_after_hint(Status, RespHeaders)}};
        {error, timeout} ->
            {error, <<"timeout">>};
        {error, {failed_connect, FailedOpts}} ->
            {error, iolist_to_binary(gleam_stdlib:inspect(failed_connect(FailedOpts)))};
        {error, Other} ->
            {error, iolist_to_binary(gleam_stdlib:inspect({httpc_error, Other}))}
    end.

%% vectum の retry 対象 (408 / 429 / 5xx) の応答でのみ Retry-After ヘッダを
%% 読む。それ以外のステータスは常に none。ヘッダ名の照合は
%% 大文字小文字を区別しない (RFC 9110 のフィールド名)。
retry_after_hint(Status, RespHeaders)
when Status =:= 408; Status =:= 429; Status >= 500, Status =< 599 ->
    case header_value(<<"retry-after">>, RespHeaders) of
        false ->
            none;
        Value ->
            parse_retry_after(Value)
    end;
retry_after_hint(_, _) ->
    none.

header_value(Name, Headers) ->
    header_value(Name, Headers, false).

header_value(_Name, [], Acc) ->
    Acc;
header_value(Name, [{Field, Value} | Rest], _Acc) ->
    case header_name_matches(Name, Field) of
        true ->
            case safe_binary(Value) of
                {ok, Bin} -> Bin;
                error -> header_value(Name, Rest, false)
            end;
        false ->
            header_value(Name, Rest, false)
    end.

%% HTTP field names are ASCII tokens; compare case-insensitively on bytes
%% without calling Unicode lowercase (which raises on invalid UTF-8 names).
header_name_matches(Name, Field) when is_binary(Name) ->
    try ascii_lower(iolist_to_binary(Field)) of
        Name -> true;
        _ -> false
    catch
        _:_ -> false
    end.

safe_binary(Value) ->
    try
        {ok, iolist_to_binary(Value)}
    catch
        _:_ -> error
    end.

ascii_lower(Bin) when is_binary(Bin) ->
    << <<(lower_ascii_byte(C))>> || <<C>> <= Bin >>.

lower_ascii_byte(C) when C >= $A, C =< $Z -> C + ($a - $A);
lower_ascii_byte(C) -> C.

%% Retry-After (RFC 9110) は delta-seconds または HTTP-date。
%% - delta-seconds: 数字のみ (前後空白は許容)。そのまま 1000 倍して ms にする。
%% - HTTP-date: inets の httpd_util:convert_request_date/1 でパースし、
%%   現在時刻からの経過 ms に換算する。過去日時は 0 ms (即時) にする。
%%   obsolete な RFC 850 形式の 2 桁年は RFC 9110 5.6.7 に従い、現在より
%%   50 年を超えて未来に見える場合は同じ下 2 桁の直近過去年として解釈する。
%% どちらでも無い値 (空・空白のみ・malformed) は none を返し、vectum の
%% exponential backoff にフォールバックさせる。parse 全体を try/catch で
%% 包み、binary_to_integer を含むどんな不正入力でもクラッシュさせない。
parse_retry_after(Value) ->
    try
        Trimmed = string:trim(Value),
        case Trimmed of
            <<>> ->
                none;
            _ ->
                case is_all_digits(Trimmed) of
                    true ->
                        {some, binary_to_integer(Trimmed) * 1000};
                    false ->
                        parse_http_date(Trimmed)
                end
        end
    catch
        _:_ -> none
    end.

parse_http_date(Value) ->
    Parsed = httpd_util:convert_request_date(
        unicode:characters_to_list(Value)
    ),
    DateTime = normalize_rfc850_year(Value, Parsed),
    EpochMs = calendar:datetime_to_gregorian_seconds(DateTime)
        * 1000 - 62167219200000,
    case EpochMs - erlang:system_time(millisecond) of
        DelayMs when DelayMs > 0 -> {some, DelayMs};
        _ -> {some, 0}
    end.

%% RFC 850 の rfc850-date は 2 桁年を使う。httpd_util は 2 桁年を現在の
%% 世紀 (2000 年代) として解釈するため、RFC 9110 5.6.7 の「50 年を超えて
%% 未来なら直近の過去年」に合わせて 100 年引く。IMF-fixdate / asctime は
%% 4 桁年なので対象外。
normalize_rfc850_year(Value, {{Year, Month, Day}, Time}) ->
    case is_rfc850_date(Value) andalso Year > current_utc_year() + 50 of
        true -> {{Year - 100, Month, Day}, Time};
        false -> {{Year, Month, Day}, Time}
    end;
normalize_rfc850_year(_Value, Parsed) ->
    Parsed.

is_rfc850_date(Value) ->
    case re:run(
        Value,
        <<"^[A-Za-z]+,[ ]*[0-9]{1,2}-[A-Za-z]{3}-[0-9]{2}[ ]">>,
        [{capture, none}]
    ) of
        match -> true;
        nomatch -> false
    end.

current_utc_year() ->
    {{Year, _, _}, _} = calendar:system_time_to_universal_time(
        erlang:system_time(second),
        second
    ),
    Year.

is_all_digits(<<>>) ->
    false;
is_all_digits(Bin) ->
    is_all_digits_loop(Bin).

is_all_digits_loop(<<>>) ->
    true;
is_all_digits_loop(<<C, Rest/binary>>) when C >= $0, C =< $9 ->
    is_all_digits_loop(Rest);
is_all_digits_loop(_) ->
    false.

%% https のみ SSL アプリを起動し、検証オプションを明示する。http の場合は
%% ssl オプションを渡さない(ssl アプリの起動も不要)。
%% URI スキームは大小文字を区別しないため、HTTPS:// も lowercase して照合する。
tls_options(Url) when is_binary(Url) ->
    tls_options(unicode:characters_to_list(Url));
tls_options(UrlList) ->
    case uri_string:parse(UrlList) of
        #{scheme := Scheme} ->
            case string:lowercase(unicode:characters_to_list(Scheme)) of
                "https" ->
                    ok = ensure_started(ssl),
                    [
                        {ssl, [
                            {verify, verify_peer},
                            {cacerts, cacerts_or_empty()},
                            {depth, 3},
                            {customize_hostname_check, [
                                {match_fun, public_key:pkix_verify_hostname_match_fun(https)}
                            ]}
                        ]}
                    ];
                _ ->
                    []
            end;
        _ ->
            []
    end.

%% Missing/invalid OS CA stores must map to a normal httpc connect failure,
%% not an uncaught exception out of post/5 (which would crash a delivery
%% worker). An empty list leaves verify_peer + hostname checking enabled and
%% fails certificate verification normally.
cacerts_or_empty() ->
    try public_key:cacerts_get() of
        Certs when is_list(Certs) -> Certs;
        _ -> []
    catch
        _:_ -> []
    end.

%% gleam_httpc と同じエラー表現 (FailedToConnect(Posix|TlsAlert, ...)) を
%% gleam_stdlib:inspect で描画して、従来と同じ詳細度の文字列にする。
%% 片方の IP ファミリの試行記録が無い形は gleam_httpc では panic になるが、
%% ここでは not_attempted として詳細を捨てずに残す。
failed_connect(FailedOpts) ->
    {failed_to_connect,
        ip_error(lists:keyfind(inet, 1, FailedOpts)),
        ip_error(lists:keyfind(inet6, 1, FailedOpts))}.

ip_error(false) ->
    {posix, <<"not_attempted">>};
ip_error({_, _, Reason}) ->
    normalise_ip_error(Reason).

normalise_ip_error({tls_alert, {Alert, Desc}}) when is_atom(Alert) ->
    {tls_alert, atom_to_binary(Alert), unicode:characters_to_binary(Desc)};
normalise_ip_error(Code) when is_atom(Code) ->
    {posix, atom_to_binary(Code)};
normalise_ip_error(Other) ->
    {posix, iolist_to_binary(io_lib:format("~0p", [Other]))}.

ensure_started(App) ->
    Key = {?MODULE, App},
    case persistent_term:get(Key, false) of
        true ->
            ok;
        false ->
            {ok, _} = application:ensure_all_started(App),
            persistent_term:put(Key, true),
            ok
    end.

%% per-request の `socket_opts` を渡すと OTP httpc は persistent connection を
%% 無効化して `Connection: close` を送る。そのため ipfamily はプロファイル
%% 設定に移し、初回だけ適用する。max_sessions は dispatcher の既定並列度 8 を
%% 賄えるよう 1 ホスト 16 接続(既定 2)にしておく。
ensure_httpc_profile() ->
    Key = {?MODULE, httpc_profile},
    case persistent_term:get(Key, false) of
        true ->
            ok;
        false ->
            ok = httpc:set_options([
                {ipfamily, inet6fb4},
                {max_sessions, 16}
            ]),
            persistent_term:put(Key, true),
            ok
    end.
