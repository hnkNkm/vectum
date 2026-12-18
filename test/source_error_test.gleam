import gleam/list
import vectum/source_error

pub fn source_error_decode_and_message_round_trip_test() {
  let cases = [
    #("invalid arguments", source_error.InvalidArguments),
    #("invalid broker url", source_error.InvalidBrokerUrl),
    #("invalid broker port", source_error.InvalidBrokerPort),
    #("unsupported broker scheme", source_error.UnsupportedBrokerScheme),
  ]
  list.each(cases, fn(entry) {
    let #(reason, expected) = entry
    assert source_error.decode(reason) == expected
    assert source_error.message(expected) == reason
  })
}

pub fn source_error_unknown_reason_is_preserved_test() {
  let error = source_error.decode("connection refused")
  assert error == source_error.Other("connection refused")
  assert source_error.message(error) == "connection refused"
}
