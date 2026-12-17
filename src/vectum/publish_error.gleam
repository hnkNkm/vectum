//// NATS / MQTT publish FFI が返す型付きエラー。
////
//// FFI 側 (`vectum_nats_ffi:publish` / `vectum_mqtt_ffi:publish`) は
//// `{error, timeout}` / `{error, {permanent, Reason}}` /
//// `{error, {retryable, Reason}}` を返し、Gleam の表現と直接対応する。
//// `Permanent` の Reason は "permanent: " 接頭辞を含まない本文で、
//// ログと last_error の旧来の文言は delivery 側で復元する。

pub type PublishError {
  Timeout
  Permanent(String)
  Retryable(String)
}
