@external(erlang, "signal_ffi", "probe_signal")
fn probe_signal(signal: String) -> Result(#(Int, Bool, Bool), String)

/// OTP 既定の erl_signal_handler を外しても、SIGQUIT は crash dump なしで
/// 通常 halt(exit status 0)する。
pub fn sigquit_halts_normally_test() {
  let assert Ok(#(status, dump_exists, _slogan)) = probe_signal("sigquit")
  assert status == 0
  assert !dump_exists
}

/// OTP 既定と同じく SIGUSR1 は "Received SIGUSR1" をスローガンに持つ
/// crash dump を書き出して halt(exit status 1)する。
pub fn sigusr1_writes_crash_dump_and_halts_test() {
  let assert Ok(#(status, dump_exists, slogan_matches)) =
    probe_signal("sigusr1")
  assert status == 1
  assert dump_exists
  assert slogan_matches
}
