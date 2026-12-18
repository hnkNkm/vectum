//// NATS / MQTT の `source_start` FFI が返す型付きエラー。
////
//// Erlang FFI は従来どおりバイナリの理由を返し、Gleam 側の薄いラッパーで
//// 既知の失敗理由を型付きコンストラクタへデコードする。未知の理由は
//// `Other` として原文を保持し、ログ文言を失わない。

pub type SourceError {
  InvalidArguments
  InvalidBrokerUrl
  InvalidBrokerPort
  UnsupportedBrokerScheme
  Other(reason: String)
}

/// FFI が返した理由バイナリを型付きエラーへ変換する。
pub fn decode(reason: String) -> SourceError {
  case reason {
    "invalid arguments" -> InvalidArguments
    "invalid broker url" -> InvalidBrokerUrl
    "invalid broker port" -> InvalidBrokerPort
    "unsupported broker scheme" -> UnsupportedBrokerScheme
    _ -> Other(reason)
  }
}

/// 既存のログ・reason 文字列と完全に同じ文言を返す。
pub fn message(error: SourceError) -> String {
  case error {
    InvalidArguments -> "invalid arguments"
    InvalidBrokerUrl -> "invalid broker url"
    InvalidBrokerPort -> "invalid broker port"
    UnsupportedBrokerScheme -> "unsupported broker scheme"
    Other(reason) -> reason
  }
}
