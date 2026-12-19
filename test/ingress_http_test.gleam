//// HTTP-level ingress tests (#45): raw TCP through a real mist server.
//// Proves chunked bodies cannot bypass `max_body_bytes`.
////
//// 固定ポートではなく port 0 (OS 割り当て) に bind し、実ポートを
//// mist の after_start 経由で受け取る。複数テストランの並行実行で
//// ポートが衝突しない。

import gleam/bit_array
import gleam/erlang/process
import gleam/int
import gleam/list
import gleam/option.{None}
import gleam/string
import mist
import mist/internal/http as mist_http
import simplifile
import sqlight
import vectum/config
import vectum/config_store
import vectum/ingress
import vectum/metrics
import vectum/registry
import vectum/shutdown
import vectum/storage

@external(erlang, "http_ffi", "send_raw")
fn send_raw(port: Int, packet: BitArray) -> BitArray

@external(erlang, "http_ffi", "send_raw_fast")
fn send_raw_fast(port: Int, packet: BitArray) -> BitArray

@external(erlang, "http_ffi", "send_raw_split")
fn send_raw_split(port: Int, headers: BitArray, body: BitArray) -> BitArray

@external(erlang, "http_ffi", "send_raw_late")
fn send_raw_late(
  port: Int,
  first: BitArray,
  second: BitArray,
  delay_ms: Int,
) -> #(BitArray, Bool)

@external(erlang, "http_ffi", "send_h2_request")
fn send_h2_request(
  port: Int,
  headers: List(#(String, String)),
  body: BitArray,
) -> #(BitArray, Bool)

@external(erlang, "http_ffi", "h2_has_rst_stream")
fn h2_has_rst_stream(
  response: BitArray,
  stream_id: Int,
  expected_error: Int,
) -> Bool

@external(erlang, "http_ffi", "send_h2_reset_then_valid_request")
fn send_h2_reset_then_valid_request(
  port: Int,
  duplicate_headers: List(#(String, String)),
  first_body: BitArray,
  valid_headers: List(#(String, String)),
  second_body: BitArray,
) -> #(BitArray, Bool)

@external(erlang, "http_ffi", "send_h2_data_on_stream")
fn send_h2_data_on_stream(
  port: Int,
  stream_id: Int,
  body: BitArray,
) -> #(BitArray, Bool)

const toml = "
[server]
host = \"127.0.0.1\"
max_body_bytes = 32

[storage]
path = \":memory:\"

[[sources]]
name = \"internal\"
type_from_json = \"type\"

[[destinations]]
name = \"audit\"
url = \"http://127.0.0.1:9/events\"

[[routes]]
name = \"all\"
source = \"internal\"
event = \"*\"
destinations = [\"audit\"]

[delivery]
jitter = false
"

/// mist を port 0 で起動し、実際に割り当てられたポートを返す。
/// after_start は listen 完了後に呼ばれるため、readiness の確認を兼ねる。
fn started_server() -> Int {
  started_server_with(toml)
}

/// 任意の TOML で mist を port 0 (OS 割り当て) で起動し、
/// after_start が通知する実際のポートを返す。
fn started_server_with(toml: String) -> Int {
  let #(port, _store, _m, _server) = started_server_full(toml)
  port
}

/// store / metrics / server pid も返すテスト用起動ヘルパー。
/// 永続化されていないことの確認と後始末に使う。
fn started_server_full(
  toml: String,
) -> #(Int, storage.Store, metrics.Metrics, process.Pid) {
  let assert Ok(parsed) = config.parse_with(toml, fn(_) { Error(Nil) })
  let assert Ok(store) = storage.start(":memory:")
  let assert Ok(m) = metrics.start()
  let port_subject = process.new_subject()
  let assert Ok(started) =
    ingress.service(parsed, store, m)
    |> mist.new
    |> mist.after_start(fn(port, _scheme, _address) {
      process.send(port_subject, port)
      Nil
    })
    |> mist.bind("127.0.0.1")
    |> mist.port(0)
    |> mist.start
  // after_start が実ポートを送ってくる(上限付きで待つ)
  let assert Ok(port) = process.receive(port_subject, 5000)
  #(port, store, m, started.pid)
}

fn event_count(store: storage.Store) -> Int {
  case storage.call_list_events(store, None, None, 100) {
    Ok(events) -> list.length(events)
    Error(_) -> -1
  }
}

fn stop_test_server(
  server: process.Pid,
  store: storage.Store,
  m: metrics.Metrics,
) -> Nil {
  process.unlink(server)
  process.kill(server)
  kill_subject(store.subject)
  kill_subject(m.subject)
  Nil
}

fn response_text(response: BitArray) -> String {
  case bit_array.to_string(response) {
    Ok(text) -> text
    Error(_) -> ""
  }
}

fn status_line(response: BitArray) -> String {
  let text = response_text(response)
  case string.split(text, "\r\n") {
    [first, ..] -> first
    [] -> text
  }
}

fn assert_connection_close_header(response: BitArray) -> Nil {
  let text = string.lowercase(response_text(response))
  assert string.contains(text, "connection: close")
  assert !string.contains(text, "connection: keep-alive")
  Nil
}

fn chunked_packet(body: String) -> BitArray {
  bit_array.from_string(
    "POST /events/internal HTTP/1.1\r\n"
    <> "host: 127.0.0.1\r\n"
    <> "content-type: application/json\r\n"
    <> "transfer-encoding: chunked\r\n"
    <> "connection: close\r\n"
    <> "\r\n"
    // 64 bytes
    <> "40\r\n"
    <> body
    <> "\r\n0\r\n\r\n",
  )
}

fn content_length_packet(body: String) -> BitArray {
  content_length_packet_to("/events/internal", body)
}

fn content_length_packet_to(path: String, body: String) -> BitArray {
  bit_array.from_string(
    "POST "
    <> path
    <> " HTTP/1.1\r\n"
    <> "host: 127.0.0.1\r\n"
    <> "content-type: application/json\r\n"
    <> "content-length: "
    <> int.to_string(string.byte_size(body))
    <> "\r\n"
    <> "connection: close\r\n"
    <> "\r\n"
    <> body,
  )
}

fn raw_post_headers_with_connection(
  headers: List(#(String, String)),
  connection: String,
) -> BitArray {
  let extra =
    list.fold(headers, "", fn(acc, header) {
      acc <> header.0 <> ": " <> header.1 <> "\r\n"
    })
  bit_array.from_string(
    "POST /events/internal HTTP/1.1\r\n"
    <> "host: 127.0.0.1\r\n"
    <> "content-type: application/json\r\n"
    <> extra
    <> "connection: "
    <> connection
    <> "\r\n"
    <> "\r\n",
  )
}

fn raw_post_headers(headers: List(#(String, String))) -> BitArray {
  raw_post_headers_with_connection(headers, "close")
}

fn raw_post_packet(headers: List(#(String, String)), body: String) -> BitArray {
  bit_array.append(raw_post_headers(headers), bit_array.from_string(body))
}

// Task C: sources.path をそのまま受信パスとして照合する。
const custom_toml = "
[server]
host = \"127.0.0.1\"
max_body_bytes = 1024

[storage]
path = \":memory:\"

[[sources]]
name = \"webhook\"
path = \"/hooks/github\"
type_from_json = \"type\"

[[sources]]
name = \"defaulted\"
type_from_json = \"type\"

[[destinations]]
name = \"audit\"
url = \"http://127.0.0.1:9/events\"

[[routes]]
name = \"webhook-all\"
source = \"webhook\"
event = \"*\"
destinations = [\"audit\"]

[[routes]]
name = \"defaulted-all\"
source = \"defaulted\"
event = \"*\"
destinations = [\"audit\"]

[delivery]
jitter = false
"

pub fn chunked_body_over_limit_is_rejected_test() {
  let port = started_server()
  // 64 bytes of chunked body against max_body_bytes = 32
  let body = string.join(list.repeat("x", 64), "")
  let response = send_raw(port, chunked_packet(body))
  assert string.starts_with(status_line(response), "HTTP/1.1 413")
  assert_connection_close_header(response)
}

pub fn content_length_over_limit_is_rejected_test() {
  let port = started_server()
  let body = string.join(list.repeat("x", 64), "")
  let response = send_raw(port, content_length_packet(body))
  assert string.starts_with(status_line(response), "HTTP/1.1 413")
  assert_connection_close_header(response)
}

pub fn small_body_is_accepted_test() {
  let port = started_server()
  let body = "{\"type\":\"ping\"}"
  let response = send_raw(port, content_length_packet(body))
  assert string.starts_with(status_line(response), "HTTP/1.1 202")
}

// ---- Content-Length framing / max_body_bytes enforcement ----

const ping_body = "{\"type\":\"ping\"}"

fn big_ping_body() -> String {
  "{\"type\":\"ping\",\"data\":\""
  <> string.join(list.repeat("x", 64), "")
  <> "\"}"
}

pub fn validate_content_length_headers_test() {
  assert ingress.validate_content_length([], 32)
    == Error(ingress.MissingContentLength)
  assert ingress.validate_content_length([#("content-length", "15")], 32)
    == Ok(15)
  // ヘッダ名の大文字小文字と前後空白を許容する。
  assert ingress.validate_content_length([#("Content-Length", " 15 ")], 32)
    == Ok(15)
  assert ingress.validate_content_length([#("content-length", "")], 32)
    == Error(ingress.InvalidContentLength)
  assert ingress.validate_content_length([#("content-length", "0")], 32)
    == Error(ingress.InvalidContentLength)
  assert ingress.validate_content_length([#("content-length", "abc")], 32)
    == Error(ingress.InvalidContentLength)
  assert ingress.validate_content_length([#("content-length", "-1")], 32)
    == Error(ingress.InvalidContentLength)
  assert ingress.validate_content_length([#("content-length", "+1")], 32)
    == Error(ingress.InvalidContentLength)
  assert ingress.validate_content_length([#("content-length", "33")], 32)
    == Error(ingress.ExcessContentLength)
  // 複数ヘッダ・カンマ区切りの複数値は保守的に拒否する。
  assert ingress.validate_content_length(
      [#("content-length", "15"), #("Content-Length", "15")],
      32,
    )
    == Error(ingress.InvalidContentLength)
  assert ingress.validate_content_length(
      [#("content-length", "15"), #("content-length", "abc")],
      32,
    )
    == Error(ingress.InvalidContentLength)
  assert ingress.validate_content_length([#("content-length", "15, 15")], 32)
    == Error(ingress.InvalidContentLength)
}

pub fn stream_body_reader_is_bounded_and_handles_chunks_test() {
  let body = "{\"type\":\"ping\"}"
  let first_chunk = "{\"type\":"
  let second_chunk = "\"ping\"}"

  // HTTP/2 Stream 経路: 複数チャンクを宣言長ちょうどまで結合する。
  let chunks = process.new_subject()
  let selector = process.new_selector() |> process.select(chunks)
  process.send(chunks, bit_array.from_string(first_chunk))
  process.send(chunks, bit_array.from_string(second_chunk))
  assert ingress.read_stream_body(selector, <<>>, string.byte_size(body))
    == Ok(bit_array.from_string(body))

  // 既受信データと残りチャンクを連結する。
  let chunks2 = process.new_subject()
  let selector2 = process.new_selector() |> process.select(chunks2)
  process.send(chunks2, bit_array.from_string(second_chunk))
  assert ingress.read_stream_body(
      selector2,
      bit_array.from_string(first_chunk),
      string.byte_size(body),
    )
    == Ok(bit_array.from_string(body))

  // 宣言長を超えるチャンクは拒否する。
  let chunks3 = process.new_subject()
  let selector3 = process.new_selector() |> process.select(chunks3)
  process.send(chunks3, bit_array.from_string(body <> "x"))
  assert ingress.read_stream_body(selector3, <<>>, string.byte_size(body))
    == Error(ingress.InvalidContentLength)

  // 既受信データが宣言長を超える場合は selector を読まずに拒否する。
  assert ingress.read_stream_body(
      process.new_selector(),
      bit_array.from_string(body <> "x"),
      string.byte_size(body),
    )
    == Error(ingress.InvalidContentLength)

  // 既受信データが宣言長ちょうどならそのまま返す。
  assert ingress.read_stream_body(
      process.new_selector(),
      bit_array.from_string(body),
      string.byte_size(body),
    )
    == Ok(bit_array.from_string(body))
}

pub fn missing_content_length_is_rejected_without_persist_test() {
  let #(port, store, m, server) = started_server_full(toml)
  let response = send_raw_fast(port, raw_post_packet([], ping_body))
  assert string.starts_with(status_line(response), "HTTP/1.1 411")
  assert_connection_close_header(response)
  assert event_count(store) == 0
  stop_test_server(server, store, m)
}

pub fn zero_content_length_is_rejected_without_persist_test() {
  let #(port, store, m, server) = started_server_full(toml)
  let response =
    send_raw_fast(port, raw_post_packet([#("Content-Length", "0")], ping_body))
  assert string.starts_with(status_line(response), "HTTP/1.1 400")
  assert_connection_close_header(response)
  assert event_count(store) == 0
  stop_test_server(server, store, m)
}

pub fn non_numeric_content_length_is_rejected_without_persist_test() {
  let #(port, store, m, server) = started_server_full(toml)
  let response =
    send_raw_fast(
      port,
      raw_post_packet([#("content-length", "abc")], ping_body),
    )
  assert string.starts_with(status_line(response), "HTTP/1.1 400")
  assert !string.contains(status_line(response), "500")
  assert_connection_close_header(response)
  assert event_count(store) == 0
  stop_test_server(server, store, m)
}

pub fn negative_content_length_is_rejected_without_persist_test() {
  let #(port, store, m, server) = started_server_full(toml)
  let response =
    send_raw_fast(port, raw_post_packet([#("content-length", "-1")], ping_body))
  assert string.starts_with(status_line(response), "HTTP/1.1 400")
  assert !string.contains(status_line(response), "500")
  assert_connection_close_header(response)
  assert event_count(store) == 0
  stop_test_server(server, store, m)
}

pub fn shorter_content_length_is_rejected_without_500_test() {
  // 15-byte body に対して Content-Length: 5。バッファに余剰があるケース。
  let #(port, store, m, server) = started_server_full(toml)
  let response =
    send_raw_fast(port, raw_post_packet([#("content-length", "5")], ping_body))
  assert string.starts_with(status_line(response), "HTTP/1.1 400")
  assert !string.contains(status_line(response), "500")
  assert_connection_close_header(response)
  assert event_count(store) == 0
  stop_test_server(server, store, m)
}

pub fn content_length_over_max_rejects_oversized_event_without_persist_test() {
  let #(port, store, m, server) = started_server_full(toml)
  let body = big_ping_body()
  let response =
    send_raw_fast(
      port,
      raw_post_packet(
        [#("content-length", int.to_string(string.byte_size(body)))],
        body,
      ),
    )
  assert string.starts_with(status_line(response), "HTTP/1.1 413")
  assert_connection_close_header(response)
  assert event_count(store) == 0
  stop_test_server(server, store, m)
}

pub fn valid_content_length_coalesced_body_is_accepted_and_persisted_test() {
  let #(port, store, m, server) = started_server_full(toml)
  let response =
    send_raw_fast(
      port,
      raw_post_packet(
        [#("Content-Length", int.to_string(string.byte_size(ping_body)))],
        ping_body,
      ),
    )
  assert string.starts_with(status_line(response), "HTTP/1.1 202")
  assert !string.contains(
    string.lowercase(response_text(response)),
    "connection: close",
  )
  assert event_count(store) == 1
  stop_test_server(server, store, m)
}

pub fn split_headers_and_body_are_accepted_test() {
  let #(port, store, m, server) = started_server_full(toml)
  let response =
    send_raw_split(
      port,
      raw_post_headers([
        #("content-length", int.to_string(string.byte_size(ping_body))),
      ]),
      bit_array.from_string(ping_body),
    )
  assert string.starts_with(status_line(response), "HTTP/1.1 202")
  assert !string.contains(
    string.lowercase(response_text(response)),
    "connection: close",
  )
  assert event_count(store) == 1
  stop_test_server(server, store, m)
}

pub fn split_headers_and_shorter_content_length_is_rejected_without_500_test() {
  let #(port, store, m, server) = started_server_full(toml)
  let response =
    send_raw_split(
      port,
      raw_post_headers([#("content-length", "5")]),
      bit_array.from_string(ping_body),
    )
  assert string.starts_with(status_line(response), "HTTP/1.1 400")
  assert !string.contains(status_line(response), "500")
  assert event_count(store) == 0
  stop_test_server(server, store, m)
}

pub fn multiple_content_length_values_in_one_header_are_rejected_test() {
  let #(port, store, m, server) = started_server_full(toml)
  let response =
    send_raw_fast(
      port,
      raw_post_packet([#("content-length", "15, 15")], ping_body),
    )
  assert string.starts_with(status_line(response), "HTTP/1.1 400")
  assert_connection_close_header(response)
  assert event_count(store) == 0
  stop_test_server(server, store, m)
}

pub fn duplicate_content_length_headers_do_not_500_test() {
  // vendor した Mist の parse_headers が重複 Content-Length を解析段階で
  // 拒否する(不正値・等値・衝突値すべて 400 + connection: close、ボディ未読)。
  let #(port, store, m, server) = started_server_full(toml)
  let response =
    send_raw_fast(
      port,
      raw_post_packet(
        [#("content-length", "15"), #("Content-Length", "abc")],
        ping_body,
      ),
    )
  assert string.starts_with(status_line(response), "HTTP/1.1 400")
  assert !string.contains(status_line(response), "500")
  assert_connection_close_header(response)
  assert event_count(store) == 0
  stop_test_server(server, store, m)
}

pub fn equal_duplicate_content_length_headers_are_rejected_test() {
  // vendor した Mist の parse_headers が、等しい重複 Content-Length も
  // Dict で潰す前に解析段階で拒否する。ingress は呼ばれず 400 + close。
  let #(port, store, m, server) = started_server_full(toml)
  let response =
    send_raw_fast(
      port,
      raw_post_packet(
        [#("content-length", "15"), #("Content-Length", "15")],
        ping_body,
      ),
    )
  assert string.starts_with(status_line(response), "HTTP/1.1 400")
  assert_connection_close_header(response)
  assert !string.contains(response_text(response), "202 Accepted")
  assert event_count(store) == 0
  stop_test_server(server, store, m)
}

pub fn conflicting_duplicate_content_length_headers_are_rejected_test() {
  // 最後の値がボディ長と一致する衝突重複 Content-Length も、Mist の
  // parse_headers が解析段階で拒否し 400 + close とする。
  let #(port, store, m, server) = started_server_full(toml)
  let response =
    send_raw_fast(
      port,
      raw_post_packet(
        [#("content-length", "5"), #("content-length", "15")],
        ping_body,
      ),
    )
  assert string.starts_with(status_line(response), "HTTP/1.1 400")
  assert_connection_close_header(response)
  assert !string.contains(response_text(response), "202 Accepted")
  assert event_count(store) == 0
  stop_test_server(server, store, m)
}

pub fn duplicate_transfer_encoding_headers_are_rejected_test() {
  // vendor した Mist の parse_headers は重複 Transfer-Encoding を
  // 解析段階で拒否する(同一値も異なる値も 400 + connection: close)。
  let #(port, store, m, server) = started_server_full(toml)
  let chunked_response =
    send_raw_fast(
      port,
      raw_post_packet(
        [#("transfer-encoding", "chunked"), #("Transfer-Encoding", "chunked")],
        ping_body,
      ),
    )
  assert string.starts_with(status_line(chunked_response), "HTTP/1.1 400")
  assert_connection_close_header(chunked_response)

  let hidden_chunked_response =
    send_raw_fast(
      port,
      raw_post_packet(
        [#("transfer-encoding", "chunked"), #("transfer-encoding", "identity")],
        ping_body,
      ),
    )
  assert string.starts_with(
    status_line(hidden_chunked_response),
    "HTTP/1.1 400",
  )
  assert_connection_close_header(hidden_chunked_response)
  assert event_count(store) == 0
  stop_test_server(server, store, m)
}

pub fn has_duplicate_framing_headers_detects_case_insensitive_duplicates_test() {
  assert !mist_http.has_duplicate_framing_headers([])
  assert !mist_http.has_duplicate_framing_headers([#("content-length", "15")])
  assert !mist_http.has_duplicate_framing_headers([
    #("content-length", "15"),
    #("transfer-encoding", "chunked"),
  ])
  assert mist_http.has_duplicate_framing_headers([
    #("content-length", "15"),
    #("Content-Length", "15"),
  ])
  assert mist_http.has_duplicate_framing_headers([
    #("content-length", "5"),
    #("content-length", "15"),
  ])
  assert mist_http.has_duplicate_framing_headers([
    #("transfer-encoding", "chunked"),
    #("Transfer-Encoding", "identity"),
  ])
}

pub fn duplicate_framing_headers_are_rejected_over_http2_test() {
  let #(port, store, m, server) = started_server_full(toml)
  let body = bit_array.from_string(ping_body)
  let cases: List(List(#(String, String))) = [
    [#("content-length", "15"), #("content-length", "15")],
    [#("content-length", "5"), #("content-length", "15")],
    [#("transfer-encoding", "chunked"), #("transfer-encoding", "chunked")],
    [#("transfer-encoding", "chunked"), #("transfer-encoding", "identity")],
  ]
  list.each(cases, fn(headers) {
    let #(response, _closed) = send_h2_request(port, headers, body)
    // RST_STREAM (type 3, length 4), stream 1, PROTOCOL_ERROR (1).
    assert h2_has_rst_stream(response, 1, 1)
  })
  assert event_count(store) == 0
  stop_test_server(server, store, m)
}

pub fn reset_stream_ignores_late_frames_and_keeps_connection_usable_test() {
  let #(port, store, m, server) = started_server_full(toml)
  let body = bit_array.from_string(ping_body)
  let #(response, closed) =
    send_h2_reset_then_valid_request(
      port,
      [#("content-length", "15"), #("content-length", "15")],
      body,
      [#("content-length", int.to_string(string.byte_size(ping_body)))],
      body,
    )
  // stream 1 の重複ヘッダは RST_STREAM で拒否され、その後続 DATA と
  // WINDOW_UPDATE は接続を壊さず無視される。同じ接続の stream 3 は
  // 正常に受理・永続化され、接続も開いたままになる。
  assert h2_has_rst_stream(response, 1, 1)
  assert !closed
  assert wait_until(fn() { event_count(store) == 1 }, 3000)
  stop_test_server(server, store, m)
}

pub fn unknown_http2_stream_data_still_errors_connection_test() {
  let #(port, store, m, server) = started_server_full(toml)
  let #(_response, closed) =
    send_h2_data_on_stream(port, 7, bit_array.from_string(ping_body))
  // ローカルで RST_STREAM していない未知ストリームへの DATA は従来どおり
  // プロトコルエラーとして接続を閉じる。
  assert closed
  assert event_count(store) == 0
  stop_test_server(server, store, m)
}

pub fn framing_errors_close_connection_and_ignore_delayed_pipelined_request_test() {
  // フレーミングエラーのヘッダだけを先に送り、後から body を装った有効な
  // 次リクエストを送る。connection: close で切断されるため、次リクエストは
  // 処理されずイベントも永続化されない。
  let #(port, store, m, server) = started_server_full(toml)
  let big_len = int.to_string(string.byte_size(big_ping_body()))
  let cases: List(#(List(#(String, String)), String)) = [
    #([], "HTTP/1.1 411"),
    #([#("content-length", "abc")], "HTTP/1.1 400"),
    #([#("content-length", "0")], "HTTP/1.1 400"),
    #([#("content-length", "-1")], "HTTP/1.1 400"),
    #([#("content-length", big_len)], "HTTP/1.1 413"),
    #([#("transfer-encoding", "chunked")], "HTTP/1.1 413"),
    #([#("transfer-encoding", "gzip")], "HTTP/1.1 400"),
    #([#("content-length", "15"), #("Content-Length", "15")], "HTTP/1.1 400"),
    #([#("content-length", "5"), #("content-length", "15")], "HTTP/1.1 400"),
    #(
      [#("transfer-encoding", "chunked"), #("transfer-encoding", "chunked")],
      "HTTP/1.1 400",
    ),
    #(
      [#("transfer-encoding", "chunked"), #("transfer-encoding", "identity")],
      "HTTP/1.1 400",
    ),
  ]
  list.each(cases, fn(test_case) {
    let #(headers, expected_status) = test_case
    let first = raw_post_headers_with_connection(headers, "keep-alive")
    let second = content_length_packet(ping_body)
    let #(response, closed) = send_raw_late(port, first, second, 30)
    assert string.starts_with(status_line(response), expected_status)
    assert_connection_close_header(response)
    assert !string.contains(response_text(response), "202 Accepted")
    assert closed
  })
  assert event_count(store) == 0
  stop_test_server(server, store, m)
}

// --- Task C: custom sources.path routing (#39) ---

pub fn custom_path_receives_post_is_202_test() {
  let port = started_server_with(custom_toml)
  let body = "{\"type\":\"push\"}"
  let response = send_raw(port, content_length_packet_to("/hooks/github", body))
  assert string.starts_with(status_line(response), "HTTP/1.1 202")
}

pub fn default_path_source_still_works_test() {
  // path 未設定の source は引き続き POST /events/<name> で受ける。
  let port = started_server_with(custom_toml)
  let body = "{\"type\":\"push\"}"
  let response =
    send_raw(port, content_length_packet_to("/events/defaulted", body))
  assert string.starts_with(status_line(response), "HTTP/1.1 202")
}

pub fn unknown_path_is_404_test() {
  let port = started_server_with(custom_toml)
  let body = "{\"type\":\"push\"}"
  let response = send_raw(port, content_length_packet_to("/nope", body))
  assert string.starts_with(status_line(response), "HTTP/1.1 404")
}

pub fn custom_source_default_path_is_not_routed_test() {
  // custom path source は既定 /events/<name> では受け付けない。
  let port = started_server_with(custom_toml)
  let body = "{\"type\":\"push\"}"
  let response =
    send_raw(port, content_length_packet_to("/events/webhook", body))
  assert string.starts_with(status_line(response), "HTTP/1.1 404")
}

// ---- #35: transform 失敗は受理時に 422 で拒否する ----

const transform_failure_toml = "
[server]
host = \"127.0.0.1\"
max_body_bytes = 1024

[storage]
path = \":memory:\"

[[sources]]
name = \"internal\"
type_from_json = \"type\"

[[destinations]]
name = \"audit\"
url = \"http://127.0.0.1:9/events\"

[[routes]]
name = \"all\"
source = \"internal\"
event = \"*\"
destinations = [\"audit\"]

[routes.transform]
rename.\"a\" = \"b\"

[delivery]
jitter = false
"

pub fn transform_failure_returns_422_test() {
  let port = started_server_with(transform_failure_toml)
  let body = "{\"type\":\"ping\",\"a\":\"1\",\"b\":\"2\"}"
  let response = send_raw(port, content_length_packet(body))
  assert string.starts_with(status_line(response), "HTTP/1.1 422")
}

// ---- concurrent HTTP ingress / group commit ----

@external(erlang, "source_test_ffi", "range")
fn int_range(from: Int, to: Int) -> List(Int)

@external(erlang, "source_test_ffi", "queue_len")
fn queue_len(pid: process.Pid) -> Int

@external(erlang, "source_test_ffi", "suspend")
fn suspend(pid: process.Pid) -> Nil

@external(erlang, "source_test_ffi", "resume")
fn resume(pid: process.Pid) -> Nil

@external(erlang, "trace_ffi", "start_exec_trace")
fn trace_start(pid: process.Pid) -> process.Pid

@external(erlang, "trace_ffi", "stop_exec_trace")
fn trace_stop(target: process.Pid, collector: process.Pid) -> Nil

@external(erlang, "trace_ffi", "exec_counts")
fn trace_counts(collector: process.Pid) -> #(Int, Int, Int, Int)

@external(erlang, "trace_ffi", "wait_exec_count")
fn trace_wait(
  collector: process.Pid,
  which: String,
  min: Int,
  timeout_ms: Int,
) -> Bool

fn start_mist(
  cfg: config.Config,
  store: storage.Store,
  m: metrics.Metrics,
) -> Int {
  let port_subject = process.new_subject()
  let assert Ok(_) =
    ingress.service(cfg, store, m)
    |> mist.new
    |> mist.after_start(fn(port, _scheme, _address) {
      process.send(port_subject, port)
      Nil
    })
    |> mist.bind("127.0.0.1")
    |> mist.port(0)
    |> mist.start
  let assert Ok(port) = process.receive(port_subject, 5000)
  port
}

fn kill_subject(subject: process.Subject(a)) -> Nil {
  case process.subject_owner(subject) {
    Ok(pid) -> {
      process.unlink(pid)
      process.kill(pid)
    }
    Error(_) -> Nil
  }
  Nil
}

fn remove_db(path: String) -> Nil {
  let _ = simplifile.delete(path)
  let _ = simplifile.delete(path <> "-wal")
  let _ = simplifile.delete(path <> "-shm")
  let _ = simplifile.delete(path <> "-journal")
  Nil
}

fn wait_until(cond: fn() -> Bool, timeout_ms: Int) -> Bool {
  case cond() {
    True -> True
    False ->
      case timeout_ms <= 0 {
        True -> False
        False -> {
          process.sleep(10)
          wait_until(cond, timeout_ms - 10)
        }
      }
  }
}

pub fn concurrent_posts_accepted_with_error_isolation_test() {
  let assert Ok(cfg) = config.parse_with(toml, fn(_) { Error(Nil) })
  let assert Ok(store) = storage.start(":memory:")
  let assert Ok(m) = metrics.start()
  let port = start_mist(cfg, store, m)
  let assert Ok(store_pid) = process.subject_owner(store.subject)
  let collector = trace_start(store_pid)
  suspend(store_pid)
  let replies = process.new_subject()
  let total_valid = 16
  list.each(int_range(1, total_valid), fn(n) {
    let _ =
      process.spawn_unlinked(fn() {
        let body = "{\"type\":\"ping\",\"n\":" <> int.to_string(n) <> "}"
        let response = send_raw_fast(port, content_length_packet(body))
        process.send(replies, status_line(response))
        Nil
      })
    Nil
  })
  list.each(int_range(1, 2), fn(_) {
    let _ =
      process.spawn_unlinked(fn() {
        let response = send_raw_fast(port, content_length_packet("{invalid"))
        process.send(replies, status_line(response))
        Nil
      })
    Nil
  })
  // 16 件の valid POST が storage actor の mailbox に Accept として並ぶまで待つ。
  assert wait_until(fn() { queue_len(store_pid) >= total_valid }, 3000)
  resume(store_pid)
  let statuses =
    list.fold(int_range(1, total_valid + 2), [], fn(acc, _) {
      case process.receive(replies, 5000) {
        Ok(line) -> [line, ..acc]
        Error(_) -> acc
      }
    })
  assert list.length(statuses) == total_valid + 2
  let accepted =
    list.filter(statuses, fn(line) { string.starts_with(line, "HTTP/1.1 202") })
  let bad =
    list.filter(statuses, fn(line) { string.starts_with(line, "HTTP/1.1 400") })
  assert list.length(accepted) == total_valid
  assert list.length(bad) == 2
  assert wait_until(
    fn() {
      case storage.call_list_events(store, None, None, 100) {
        Ok(events) -> list.length(events) == total_valid
        Error(_) -> False
      }
    },
    3000,
  )
  assert wait_until(
    fn() {
      case metrics.snapshot(m) {
        Ok(snap) ->
          snap.events_received == total_valid && snap.events_rejected == 2
        Error(_) -> False
      }
    },
    3000,
  )
  assert trace_wait(collector, "commit", 1, 2000)
  process.sleep(40)
  let #(begins, commits, rollbacks, _) = trace_counts(collector)
  assert begins == 1
  assert commits == 1
  assert rollbacks == 0
  trace_stop(store_pid, collector)
  kill_subject(store.subject)
  kill_subject(m.subject)
  Nil
}

pub fn shutdown_rejects_new_post_and_drains_inflight_accept_test() {
  let saved_shutdown = shutdown.is_shutting_down()
  shutdown.set_shutting_down(False)
  let path = "tmp/vectum-ingress-shutdown-batch-test.db"
  let _ = simplifile.create_directory("tmp")
  remove_db(path)
  let assert Ok(conn) = storage.connect(path)
  let assert Ok(Nil) = storage.migrate(conn)
  let assert Ok(Nil) = sqlight.close(conn)
  let assert Ok(cfg) = config.parse_with(toml, fn(_) { Error(Nil) })
  let assert Ok(store) = storage.start(path)
  let assert Ok(store_pid) = process.subject_owner(store.subject)
  let assert Ok(m) = metrics.start()
  let port = start_mist(cfg, store, m)
  let writer = case storage.connect(path) {
    Ok(conn) -> conn
    Error(_) -> panic as "writer connect failed"
  }
  let assert Ok(Nil) = sqlight.exec("begin immediate", writer)
  let base_accepts = shutdown.active_accepts()
  let first_reply = process.new_subject()
  let _ =
    process.spawn_unlinked(fn() {
      let response =
        send_raw_fast(port, content_length_packet("{\"type\":\"ping\"}"))
      process.send(first_reply, status_line(response))
      Nil
    })
  assert wait_until(fn() { shutdown.active_accepts() > base_accepts }, 3000)
  shutdown.set_shutting_down(True)
  let rejected =
    send_raw_fast(port, content_length_packet("{\"type\":\"ping\"}"))
  assert string.starts_with(status_line(rejected), "HTTP/1.1 503")
  let assert Ok(Nil) = sqlight.exec("rollback", writer)
  let assert Ok(first_line) = process.receive(first_reply, 5000)
  assert string.starts_with(first_line, "HTTP/1.1 202")
  assert wait_until(fn() { shutdown.active_accepts() == base_accepts }, 3000)
  shutdown.set_shutting_down(saved_shutdown)
  let assert Ok(Nil) = sqlight.close(writer)
  process.unlink(store_pid)
  process.kill(store_pid)
  kill_subject(m.subject)
  remove_db(path)
  Nil
}

fn get_packet(path: String) -> BitArray {
  bit_array.from_string(
    "GET "
    <> path
    <> " HTTP/1.1\r\n"
    <> "host: 127.0.0.1\r\n"
    <> "connection: close\r\n\r\n",
  )
}

type SavedGlobals {
  SavedGlobals(
    live: Result(config.Config, Nil),
    store: Result(storage.Store, Nil),
    metrics: Result(metrics.Metrics, Nil),
    shutdown: Bool,
  )
}

fn save_globals() -> SavedGlobals {
  let saved_shutdown = shutdown.is_shutting_down()
  shutdown.set_shutting_down(False)
  SavedGlobals(
    live: config_store.current(),
    store: registry.get_store(),
    metrics: registry.get_metrics(),
    shutdown: saved_shutdown,
  )
}

fn restore_globals(saved: SavedGlobals) -> Nil {
  case saved.live {
    Ok(live) -> config_store.publish(live)
    Error(_) -> config_store.clear()
  }
  case saved.store {
    Ok(store) -> registry.put_store(store)
    Error(_) -> Nil
  }
  case saved.metrics {
    Ok(m) -> registry.put_metrics(m)
    Error(_) -> Nil
  }
  shutdown.set_shutting_down(saved.shutdown)
  Nil
}

fn registry_store_alive() -> Bool {
  case registry.get_store_alive() {
    Ok(_) -> True
    Error(_) -> False
  }
}

fn registry_metrics_alive() -> Bool {
  case registry.get_metrics_alive() {
    Ok(_) -> True
    Error(_) -> False
  }
}

fn start_registry_mist() -> #(Int, process.Pid) {
  let port_subject = process.new_subject()
  let assert Ok(started) =
    ingress.service_from_registry()
    |> mist.new
    |> mist.after_start(fn(port, _scheme, _address) {
      process.send(port_subject, port)
      Nil
    })
    |> mist.bind("127.0.0.1")
    |> mist.port(0)
    |> mist.start
  let assert Ok(port) = process.receive(port_subject, 5000)
  #(port, started.pid)
}

/// `/health` はプロセス生存のみ、`/ready` は shutdown と live Store のみで
/// 判定する。Metrics 停止・config snapshot 不在・Store 障害でも health は 200、
/// ready は Store と shutdown に応じて 200/503 になる。
pub fn health_and_ready_ignore_metrics_and_config_test() {
  let saved = save_globals()
  let assert Ok(store) = storage.start(":memory:")
  let assert Ok(m) = metrics.start()
  registry.put_store(store)
  registry.put_metrics(m)
  // config snapshot が解決できない状態でも health/ready は動く。
  config_store.clear()

  let #(port, server) = start_registry_mist()

  // Metrics actor だけ停止: health 200、ready は live Store のみで 200。
  kill_subject(m.subject)
  assert wait_until(fn() { !registry_metrics_alive() }, 2000)
  let health_dead_metrics = send_raw_fast(port, get_packet("/health"))
  assert string.starts_with(status_line(health_dead_metrics), "HTTP/1.1 200")
  let ready_dead_metrics = send_raw_fast(port, get_packet("/ready"))
  assert string.starts_with(status_line(ready_dead_metrics), "HTTP/1.1 200")

  // Store も停止: health は 200 のまま、ready は 503。
  kill_subject(store.subject)
  assert wait_until(fn() { !registry_store_alive() }, 2000)
  let health_dead_store = send_raw_fast(port, get_packet("/health"))
  assert string.starts_with(status_line(health_dead_store), "HTTP/1.1 200")
  let ready_dead_store = send_raw_fast(port, get_packet("/ready"))
  assert string.starts_with(status_line(ready_dead_store), "HTTP/1.1 503")

  // Store が復旧しても shutdown 中は ready 503。
  let assert Ok(store2) = storage.start(":memory:")
  registry.put_store(store2)
  assert wait_until(fn() { registry_store_alive() }, 2000)
  let ready_live = send_raw_fast(port, get_packet("/ready"))
  assert string.starts_with(status_line(ready_live), "HTTP/1.1 200")
  shutdown.set_shutting_down(True)
  let ready_shutting_down = send_raw_fast(port, get_packet("/ready"))
  assert string.starts_with(status_line(ready_shutting_down), "HTTP/1.1 503")

  process.unlink(server)
  process.kill(server)
  kill_subject(store2.subject)
  restore_globals(saved)
  Nil
}
