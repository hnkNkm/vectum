-module(mqtt_test_ffi).
-export([
    encode_rl_hex/1,
    decode_rl_hex/1,
    encode_publish_hex/6,
    decode_packet_hex/1,
    hex_to_bin/1,
    receive_event/2,
    flush_events/0
]).

%% Test-only helpers around vectum_mqtt_ffi pure functions and owner event
%% mailbox, keeping Gleam test signatures simple and type-safe.

encode_rl_hex(N) when is_integer(N) ->
    hex(vectum_mqtt_ffi:encode_remaining_length(N)).

decode_rl_hex(Hex) when is_binary(Hex) ->
    Bin = binary:decode_hex(Hex),
    case vectum_mqtt_ffi:decode_remaining_length(Bin) of
        {ok, Len, Rest} ->
            {<<"ok">>, Len, hex(Rest)};
        {error, incomplete} ->
            {<<"incomplete">>, 0, <<>>};
        {error, _} ->
            {<<"malformed">>, 0, <<>>}
    end.

encode_publish_hex(Topic, Payload, Qos, Retain, PacketId, Dup) ->
    hex(
        vectum_mqtt_ffi:encode_publish(Topic, Payload, Qos, Retain,
                                       PacketId, Dup)
    ).

decode_packet_hex(Hex) when is_binary(Hex) ->
    Bin = binary:decode_hex(Hex),
    case vectum_mqtt_ffi:decode_packet(Bin) of
        {ok, Type, Flags, Body, Rest} ->
            {<<"ok">>, Type, Flags,
             hex(Body), hex(Rest)};
        {more} ->
            {<<"more">>, 0, 0, <<>>, <<>>};
        {error, _Reason} ->
            {<<"error">>, 0, 0, <<>>, <<>>}
    end.

hex_to_bin(Hex) when is_binary(Hex) ->
    binary:decode_hex(Hex).

hex(Bin) ->
    string:lowercase(binary:encode_hex(Bin)).

receive_event(Wanted, TimeoutMs) when is_binary(Wanted),
                                      is_integer(TimeoutMs) ->
    Deadline = erlang:monotonic_time(millisecond) + TimeoutMs,
    receive_event_loop(Wanted, Deadline).

receive_event_loop(Wanted, Deadline) ->
    Rem = Deadline - erlang:monotonic_time(millisecond),
    case Rem =< 0 of
        true ->
            {<<"timeout">>, <<>>, <<>>, 0, 0, 0, 0, 0};
        false ->
            receive
                {mqtt_event, Type, A, B, C, D, E, F, G} ->
                    case Wanted =:= <<"any">> orelse Wanted =:= Type of
                        true ->
                            {Type, A, B, C, D, E, F, G};
                        false ->
                            receive_event_loop(Wanted, Deadline)
                    end
            after Rem ->
                {<<"timeout">>, <<>>, <<>>, 0, 0, 0, 0, 0}
            end
    end.

flush_events() ->
    receive
        {mqtt_event, _, _, _, _, _, _, _, _} ->
            flush_events()
    after 0 ->
        ok
    end.
