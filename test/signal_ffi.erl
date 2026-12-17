-module(signal_ffi).
-export([
    send_sighup/0,
    notify_sigterm/0,
    notify_sighup/0,
    restore_default_handler/0
]).

%% SIGHUP を自分自身の OS プロセスへ送る。シグナルハンドラ導入後の
%% 実シグナル経路をテストするためのヘルパー。
send_sighup() ->
    OsPid = os:getpid(),
    _ = os:cmd("kill -HUP " ++ OsPid),
    nil.

%% OS シグナルを送らず erl_signal_server へ直接イベントを届ける。
%% sync_notify なのでハンドラの処理完了後に戻る。
notify_sigterm() ->
    ok = gen_event:sync_notify(erl_signal_server, sigterm),
    nil.

notify_sighup() ->
    ok = gen_event:sync_notify(erl_signal_server, sighup),
    nil.

%% テストで差し替えたシグナルハンドラを OTP 既定へ戻す。
restore_default_handler() ->
    _ = gen_event:delete_handler(erl_signal_server, vectum_signal_handler, []),
    _ = gen_event:delete_handler(erl_signal_server, erl_signal_handler, []),
    _ = gen_event:add_handler(erl_signal_server, erl_signal_handler, []),
    _ = catch os:set_signal(sighup, ignore),
    nil.
