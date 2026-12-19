-module(vectum_signal_handler).
-behaviour(gen_event).

%% erl_signal_server に登録するシグナルハンドラ。
%% SIGTERM / SIGINT を graceful shutdown シーケンスへ、SIGHUP を設定 reload へ
%% 委譲する。SIGHUP は再起動不要で、reload 失敗時も旧設定のまま稼働を継続する。

-export([init/1, handle_event/2, handle_call/2, handle_info/2, terminate/2]).

init([ShutdownFun, ReloadFun]) ->
    {ok, #{
        shutdown => ShutdownFun,
        reload => ReloadFun,
        shutting_down => false
    }}.

%% OTP 既定の erl_signal_handler を外した後も SIGUSR1 / SIGQUIT の
%% 標準挙動(それぞれ crash dump 付き halt / 通常 halt)を維持する。
%% erl_signal_handler.erl と同じく erlang:halt("Received SIGUSR1") は
%% "Received SIGUSR1" をスローガンに持つ crash dump を書き出す。
handle_event(sigusr1, State) ->
    erlang:halt("Received SIGUSR1"),
    {ok, State};
handle_event(sigquit, State) ->
    erlang:halt(),
    {ok, State};
%% 二重配送でも shutdown シーケンスは一度だけ走らせる。
%% 完了後は halt するため、生存中の重複は無視でよい。
handle_event(Signal, State = #{shutting_down := false, shutdown := Fun})
  when Signal =:= sigterm; Signal =:= sigint ->
    _ = spawn(fun() -> Fun() end),
    {ok, State#{shutting_down => true}};
handle_event(Signal, State) when Signal =:= sigterm; Signal =:= sigint ->
    {ok, State};
%% SIGHUP は設定 reload。複数回受信しても各回を処理する。
%% shutdown 開始後の SIGHUP は無害に無視する。
handle_event(sighup, State = #{shutting_down := false, reload := Fun}) ->
    _ = spawn(fun() -> Fun() end),
    {ok, State};
handle_event(sighup, State) ->
    {ok, State};
handle_event(_Other, State) ->
    {ok, State}.

handle_call(_Request, State) ->
    {ok, ok, State}.

handle_info(_Info, State) ->
    {ok, State}.

terminate(_Reason, _State) ->
    ok.
