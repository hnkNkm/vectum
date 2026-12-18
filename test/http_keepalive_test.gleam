import gleam/erlang/process
import gleam/int
import gleam/list
import gleam/option.{None, Some}
import vectum/delivery
import vectum/retry

@external(erlang, "http_keepalive_ffi", "start")
fn server_start(scenario: String) -> Int

@external(erlang, "http_keepalive_ffi", "stop")
fn server_stop(port: Int) -> Nil

@external(erlang, "http_keepalive_ffi", "connection_count")
fn connection_count(port: Int) -> Int

@external(erlang, "http_keepalive_ffi", "request_count")
fn request_count(port: Int) -> Int

@external(erlang, "http_keepalive_ffi", "requests")
fn captured_requests(
  port: Int,
) -> List(#(String, String, List(#(String, String)), String))

@external(erlang, "http_keepalive_ffi", "profile_configured")
fn profile_configured() -> Bool

fn outgoing(port: Int, body: String) -> delivery.Outgoing {
  delivery.HttpOutgoing(
    url: "http://127.0.0.1:" <> int.to_string(port) <> "/events",
    headers: [
      #("content-type", "application/json"),
      #("user-agent", "vectum/0.1.0"),
      #("x-event-id", "evt-" <> body),
      #("idempotency-key", "evt-" <> body),
    ],
    body:,
    timeout_ms: 5000,
  )
}

fn ok_result(result: delivery.SendResult) -> Bool {
  result == delivery.Status(200, None)
}

/// 逐次 POST が 1 本の persistent connection を再利用し、メソッド・
/// ヘッダ・ボディがそのままサーバに届く。
pub fn sequential_posts_reuse_one_persistent_connection_test() {
  let port = server_start("ok")
  let results =
    list.map(["one", "two", "three", "four"], fn(body) {
      delivery.send_http(outgoing(port, body))
    })
  let connections = connection_count(port)
  let requests = request_count(port)
  let captured = captured_requests(port)
  let profile_ok = profile_configured()
  server_stop(port)

  assert list.all(results, ok_result)
  assert requests == 4
  assert connections < requests
  assert connections == 1
  assert profile_ok == True

  assert list.length(captured) == 4
  let assert [first, second, ..] = captured
  let #(method, target, headers, body) = first
  assert method == "POST"
  assert target == "/events"
  assert body == "one"
  assert list.key_find(headers, "content-type") == Ok("application/json")
  assert list.key_find(headers, "user-agent") == Ok("vectum/0.1.0")
  assert list.key_find(headers, "x-event-id") == Ok("evt-one")
  assert list.key_find(headers, "idempotency-key") == Ok("evt-one")
  let #(_, _, _, second_body) = second
  assert second_body == "two"
}

fn worker(
  port: Int,
  worker_id: Int,
  done: process.Subject(List(delivery.SendResult)),
) -> Nil {
  let results =
    list.map([1, 2, 3, 4], fn(i) {
      let body = "w" <> int.to_string(worker_id) <> "-" <> int.to_string(i)
      delivery.send_http(outgoing(port, body))
    })
  process.send(done, results)
  Nil
}

fn collect_results(
  done: process.Subject(List(delivery.SendResult)),
  remaining: Int,
  acc: List(List(delivery.SendResult)),
) -> List(List(delivery.SendResult)) {
  case remaining {
    0 -> acc
    _ -> {
      let assert Ok(results) = process.receive(done, 10_000)
      collect_results(done, remaining - 1, [results, ..acc])
    }
  }
}

/// 並列度 8 の複数リクエストでも接続プールが再利用され、全リクエストが
/// 欠落なく完了する。
pub fn concurrent_posts_reuse_pooled_connections_test() {
  let port = server_start("ok")
  let done = process.new_subject()
  list.each([1, 2, 3, 4, 5, 6, 7, 8], fn(worker_id) {
    let _ = process.spawn_unlinked(fn() { worker(port, worker_id, done) })
  })
  let all_results = collect_results(done, 8, [])
  let connections = connection_count(port)
  let requests = request_count(port)
  let captured = captured_requests(port)
  server_stop(port)

  let results = list.flatten(all_results)
  assert list.length(results) == 32
  assert list.all(results, ok_result)
  assert requests == 32
  assert connections >= 1
  assert connections <= 8
  assert connections < requests

  let bodies =
    list.map(captured, fn(request) {
      let #(_, _, _, body) = request
      body
    })
  assert list.length(bodies) == 32
  assert list.length(list.unique(bodies)) == 32
}

/// サーバが `Connection: close` を返して切断する場合は毎回新しい接続を
/// 使い、それでも全リクエストが成功する。
pub fn server_connection_close_is_respected_test() {
  let port = server_start("close")
  let results =
    list.map(["a", "b", "c"], fn(body) {
      delivery.send_http(outgoing(port, body))
    })
  let connections = connection_count(port)
  let requests = request_count(port)
  server_stop(port)

  assert list.all(results, ok_result)
  assert requests == 3
  assert connections == 3
}

/// persistent connection 上でも 429 + Retry-After のステータス・ヒントが
/// そのまま返り、次のリクエストで同じ接続が再利用される。
pub fn keepalive_preserves_status_and_retry_after_test() {
  let port = server_start("first_429")
  let first = delivery.send_http(outgoing(port, "first"))
  let second = delivery.send_http(outgoing(port, "second"))
  let connections = connection_count(port)
  let requests = request_count(port)
  let captured = captured_requests(port)
  server_stop(port)

  assert first == delivery.Status(429, Some(2000))
  assert second == delivery.Status(200, None)
  assert requests == 2
  assert connections == 1
  let assert delivery.RetryScheduled(1, 2000, "http 429") =
    delivery.decide(
      retry.Policy(8, 1000, 60_000, 10_000, False),
      0,
      first,
      0,
      0.0,
    )
  let bodies =
    list.map(captured, fn(request) {
      let #(_, _, _, body) = request
      body
    })
  assert bodies == ["first", "second"]
}
