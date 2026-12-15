-module(fs_ffi).
-export([chmod/2]).

%% chmod wrapper for read-only permission tests.
chmod(Path, Mode) when is_binary(Path), is_integer(Mode) ->
    case file:change_mode(unicode:characters_to_list(Path), Mode) of
        ok -> {ok, nil};
        {error, Reason} -> {error, atom_to_binary(Reason, utf8)}
    end.
