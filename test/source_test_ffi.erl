-module(source_test_ffi).
-export([bytes/1, mqtt_publish_packet/6]).

%% Test-only helpers for adapter source tests (raw invalid UTF-8 payloads and
%% raw frame construction).

bytes(Bytes) when is_list(Bytes) ->
    list_to_binary(Bytes).

mqtt_publish_packet(Topic, Payload, Qos, Retain, PacketId, Dup) ->
    vectum_mqtt_ffi:encode_publish(Topic, Payload, Qos, Retain, PacketId, Dup).
