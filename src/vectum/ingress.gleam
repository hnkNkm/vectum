import gleam/bit_array
import gleam/bytes_tree
import gleam/dict
import gleam/erlang/process
import gleam/http
import gleam/http/request.{type Request}
import gleam/http/response.{type Response}
import gleam/int
import gleam/json
import gleam/list
import gleam/result
import gleam/string
import mist.{type Connection, type ResponseData}
import mist/internal/buffer as mist_buffer
import mist/internal/http as mist_http
import vectum/accept
import vectum/clock
import vectum/config.{type Config}
import vectum/config_store
import vectum/id
import vectum/ingest
import vectum/metrics.{type Metrics}
import vectum/registry
import vectum/shutdown
import vectum/storage.{type Store}

pub fn service(
  config: Config,
  store: Store,
  metrics: Metrics,
) -> fn(Request(Connection)) -> Response(ResponseData) {
  fn(req) { handle_connection(config, store, metrics, req) }
}

/// Supervisor 配下で使うサービス。
/// `/health` はプロセス生存のみ(liveness)なので config/store/metrics を解決せず
/// 常に 200 を返す。`/ready` は shutdown フラグと live Store のみで判定し、
/// Metrics や config snapshot の再起動・再読込に依存しない。その他のパスは
/// 従来どおり config / store / metrics を毎リクエスト冒頭で 1 回ずつ読み出す。
pub fn service_from_registry() -> fn(Request(Connection)) ->
  Response(ResponseData) {
  fn(req: Request(Connection)) {
    case req.method, req.path {
      http.Get, "/health" -> text(200, "ok\n")
      http.Get, "/ready" -> ready_from_registry()
      _, _ ->
        case
          config_store.current(),
          registry.get_store_alive(),
          registry.get_metrics_alive()
        {
          Ok(config), Ok(store), Ok(metrics) ->
            handle_connection(config, store, metrics, req)
          _, _, _ -> starting()
        }
    }
  }
}

fn ready_from_registry() -> Response(ResponseData) {
  case registry.get_store_alive() {
    Ok(store) -> ready(store)
    Error(_) -> text(503, "not ready\n")
  }
}

fn starting() -> Response(ResponseData) {
  response.new(503)
  |> response.set_header("content-type", "text/plain")
  |> response.set_body(mist.Bytes(bytes_tree.from_string("starting\n")))
}

pub fn handle_connection(
  config: Config,
  store: Store,
  metrics: Metrics,
  req: Request(Connection),
) -> Response(ResponseData) {
  case req.method, req.path {
    http.Get, "/health" -> text(200, "ok\n")
    http.Get, "/ready" -> ready(store)
    http.Get, "/metrics" -> metrics_response(store, metrics)
    // POST は設定された `sources.path` (既定 `/events/<name>`) と完全一致で
    // Source を解決する。未知パスは 404。
    http.Post, _ -> post_to_path(config, store, metrics, req)
    _, _ -> json_error(404, "not found")
  }
}

fn post_to_path(
  config: Config,
  store: Store,
  metrics: Metrics,
  req: Request(Connection),
) -> Response(ResponseData) {
  case source_paths(config) |> dict.get(req.path) {
    Ok(source) -> post_event(config, store, metrics, source, req)
    Error(_) -> json_error(404, "not found")
  }
}

/// `sources.path` → source 名。config 検証で重複・予約衝突は排除済みなので、
/// 最初の登録を優先する必要はなく、末尾上書きで十分。
fn source_paths(config: Config) -> dict.Dict(String, String) {
  list.fold(
    list.filter(config.sources, config.source_is_http),
    dict.new(),
    fn(acc, source) { dict.insert(acc, source.path, source.name) },
  )
}

fn post_event(
  config: Config,
  store: Store,
  metrics: Metrics,
  source: String,
  req: Request(Connection),
) -> Response(ResponseData) {
  // 受付判定は guard を取った後に停止フラグを読む。guard 取得を先にする
  // ことで、shutdown が flag を立てた後に active_accepts 0 を観測して
  // 終了する直前にこのリクエストが受付処理を始める競合を防ぐ。
  // panic 時も枠は返し、例外は再送出して振る舞いを変えない。
  shutdown.with_accept_guard(fn() {
    case shutdown.is_shutting_down() {
      True -> json_error(503, "shutting down")
      False -> read_and_persist(config, store, metrics, source, req)
    }
  })
}

fn read_and_persist(
  config: Config,
  store: Store,
  metrics: Metrics,
  source: String,
  req: Request(Connection),
) -> Response(ResponseData) {
  case is_chunked(req.headers) {
    True -> rejection_response(metrics, 413, "payload size exceeded")
    False ->
      case has_transfer_encoding(req.headers) {
        True -> rejection_response(metrics, 400, "invalid transfer-encoding")
        False ->
          case
            validate_content_length(req.headers, config.server.max_body_bytes)
          {
            Error(error) -> body_error_response(metrics, error)
            Ok(content_length) ->
              case read_body_exact(req, content_length) {
                Error(error) -> body_error_response(metrics, error)
                Ok(body_bits) ->
                  case bit_array.to_string(body_bits) {
                    Error(_) -> body_error_response(metrics, MalformedBody)
                    Ok(body) -> {
                      let content_type =
                        request.get_header(req, "content-type")
                        |> result.unwrap("")
                      persist_admitted(
                        config,
                        store,
                        metrics,
                        source,
                        content_type,
                        req.headers,
                        body,
                      )
                    }
                  }
              }
          }
      }
  }
}

pub type BodyError {
  MissingContentLength
  InvalidContentLength
  ExcessContentLength
  MalformedBody
}

fn body_error_response(
  metrics: Metrics,
  error: BodyError,
) -> Response(ResponseData) {
  metrics.record_rejected(metrics)
  case error {
    MissingContentLength -> framing_error_response(411, "length required")
    InvalidContentLength ->
      framing_error_response(400, "invalid content-length")
    ExcessContentLength -> framing_error_response(413, "payload size exceeded")
    MalformedBody -> framing_error_response(400, "invalid json")
  }
}

fn rejection_response(
  metrics: Metrics,
  status: Int,
  reason: String,
) -> Response(ResponseData) {
  metrics.record_rejected(metrics)
  framing_error_response(status, reason)
}

/// フレーミングエラー応答は未読ボディを残したまま接続を再利用しない。
/// Mist の HTTP/1.1 は response の `connection: close` を見て切断するため、
/// 後続のボディや pipelined リクエストが次リクエストとして解釈されない。
fn framing_error_response(
  status: Int,
  reason: String,
) -> Response(ResponseData) {
  json_error(status, reason)
  |> response.set_header("connection", "close")
}

/// mist 6 の read_body は Content-Length 無しを 0 とみなし、
/// chunked ボディを上限なしで読む。巨大 chunked でメモリ枯渇するため、
/// chunked を含む Transfer-Encoding は読み取り前に 413 で拒否する。
fn is_chunked(headers: List(#(String, String))) -> Bool {
  list.any(headers, fn(header) {
    string.lowercase(header.0) == "transfer-encoding"
    && string.contains(string.lowercase(header.1), "chunked")
  })
}

/// 任意の Transfer-Encoding ヘッダを検出する。重複した Transfer-Encoding は
/// vendor した Mist が HTTP/1 は parse_headers で 400、HTTP/2 は RST_STREAM
/// で拒否するが、単一の非 chunked Transfer-Encoding も未対応としてここで
/// 400 にする。
fn has_transfer_encoding(headers: List(#(String, String))) -> Bool {
  list.any(headers, fn(header) {
    string.lowercase(header.0) == "transfer-encoding"
  })
}

/// Content-Length ヘッダを検証してボディの正確なバイト数を返す。
/// 欠落は 411、複数・空・非数値・負数・0 は 400、max_body_bytes 超過は 413
/// に対応する。ヘッダ名は大文字小文字を区別せず、複数値は保守的に拒否する。
pub fn validate_content_length(
  headers: List(#(String, String)),
  max_body_bytes: Int,
) -> Result(Int, BodyError) {
  let values =
    headers
    |> list.filter(fn(header) { string.lowercase(header.0) == "content-length" })
    |> list.map(fn(header) { header.1 })
  case values {
    [] -> Error(MissingContentLength)
    [raw] ->
      case parse_content_length_value(raw) {
        Error(_) -> Error(InvalidContentLength)
        Ok(0) -> Error(InvalidContentLength)
        Ok(length) if length > max_body_bytes -> Error(ExcessContentLength)
        Ok(length) -> Ok(length)
      }
    [_, _, ..] -> Error(InvalidContentLength)
  }
}

fn parse_content_length_value(raw: String) -> Result(Int, Nil) {
  let value = string.trim(raw)
  case is_decimal_digits(value) {
    False -> Error(Nil)
    True -> int.parse(value) |> result.replace_error(Nil)
  }
}

fn is_decimal_digits(value: String) -> Bool {
  case value == "" {
    True -> False
    False ->
      list.all(string.to_graphemes(value), fn(char) {
        case char {
          "0" | "1" | "2" | "3" | "4" | "5" | "6" | "7" | "8" | "9" -> True
          _ -> False
        }
      })
  }
}

/// 検証済み Content-Length ちょうどのボディだけを読む有界リーダー。
/// 既にヘッダと一緒に届いているバッファが宣言長を超える場合は拒否し、
/// 不足分だけをソケットから正確に読む。HTTP/2 の Stream ボディも同様に
/// 宣言長までに制限して読む。Mist の `read_body` と違い、宣言長が
/// 実際のバッファより短い場合に負の remaining で 500 になる経路を通らない。
/// 公開 API では既受信バッファと宣言長の不一致を扱えないため、Mist の
/// Connection body (Initial / Stream) と socket を直接使う。
fn read_body_exact(
  req: Request(Connection),
  content_length: Int,
) -> Result(BitArray, BodyError) {
  case req.body.body {
    mist_http.Initial(rest) -> read_initial_body(req, rest, content_length)
    mist_http.Stream(selector:, data:, ..) ->
      read_stream_body(selector, data, content_length)
  }
}

const body_read_timeout_ms = 15_000

fn read_initial_body(
  req: Request(Connection),
  initial: BitArray,
  content_length: Int,
) -> Result(BitArray, BodyError) {
  let initial_size = bit_array.byte_size(initial)
  case initial_size > content_length {
    True -> Error(InvalidContentLength)
    False ->
      case initial_size == content_length {
        True -> Ok(initial)
        False -> {
          case
            mist_http.handle_continue(req)
            |> result.replace_error(MalformedBody)
          {
            Error(error) -> Error(error)
            Ok(_) -> {
              let remaining = content_length - initial_size
              mist_http.read_data(
                req.body.socket,
                req.body.transport,
                mist_buffer.Buffer(remaining:, data: initial),
                mist_http.InvalidBody,
              )
              |> result.replace_error(MalformedBody)
            }
          }
        }
      }
  }
}

/// HTTP/2 Stream ボディの有界読み取り (`read_body_exact` の Stream 分岐)。
/// Selector ベースの単体テスト境界として公開する。
pub fn read_stream_body(
  selector: process.Selector(BitArray),
  initial: BitArray,
  content_length: Int,
) -> Result(BitArray, BodyError) {
  let initial_size = bit_array.byte_size(initial)
  case initial_size > content_length {
    True -> Error(InvalidContentLength)
    False ->
      case initial_size == content_length {
        True -> Ok(initial)
        False ->
          read_stream_loop(
            selector,
            initial,
            content_length,
            body_read_timeout_ms,
          )
      }
  }
}

fn read_stream_loop(
  selector: process.Selector(BitArray),
  acc: BitArray,
  content_length: Int,
  timeout_ms: Int,
) -> Result(BitArray, BodyError) {
  case process.selector_receive(selector, timeout_ms) {
    Error(_) -> Error(MalformedBody)
    Ok(chunk) -> {
      let total = bit_array.byte_size(acc) + bit_array.byte_size(chunk)
      case total > content_length {
        True -> Error(InvalidContentLength)
        False ->
          case total == content_length {
            True -> Ok(bit_array.append(acc, chunk))
            False ->
              read_stream_loop(
                selector,
                bit_array.append(acc, chunk),
                content_length,
                timeout_ms,
              )
          }
      }
    }
  }
}

pub fn persist_event(
  config: Config,
  store: Store,
  metrics: Metrics,
  source: String,
  content_type: String,
  headers: List(#(String, String)),
  body: String,
) -> Response(ResponseData) {
  // persist_event も guard 取得後に停止フラグを確認する。guard 内で
  // 停止中なら 503 を返し、永続化しない。
  shutdown.with_accept_guard(fn() {
    case shutdown.is_shutting_down() {
      True -> json_error(503, "shutting down")
      False ->
        persist_admitted(
          config,
          store,
          metrics,
          source,
          content_type,
          headers,
          body,
        )
    }
  })
}

/// 受付済み in-flight の永続化。停止フラグを再確認しない。
/// HTTP 経路(post_event の guard 内)専用で、猶予内の commit を保証する。
/// 直接呼ぶ場合は persist_event を使うこと。
pub fn persist_admitted(
  config: Config,
  store: Store,
  metrics: Metrics,
  source: String,
  content_type: String,
  headers: List(#(String, String)),
  body: String,
) -> Response(ResponseData) {
  case
    accept.normalize(
      config,
      source,
      content_type,
      headers,
      body,
      clock.now_rfc3339(),
      id.event_id(),
    )
  {
    Error(accept.Reject(status, reason)) -> {
      let rejection = ingest.reject(metrics, source, status, reason)
      json_error(rejection.status, rejection.reason)
    }
    Ok(accepted_event) ->
      case ingest.persist(store, metrics, accepted_event) {
        Error(rejection) -> json_error(rejection.status, rejection.reason)
        Ok(outcome) -> accepted(outcome.event_id, outcome.deliveries)
      }
  }
}

fn ready(store: Store) -> Response(ResponseData) {
  let db_ok = case shutdown.is_shutting_down() {
    True -> False
    False -> storage.call_ping(store) |> result.is_ok
  }
  case db_ok {
    True -> text(200, "ready\n")
    False -> text(503, "not ready\n")
  }
}

fn metrics_response(store: Store, metrics: Metrics) -> Response(ResponseData) {
  // Storage / Metrics のどちらかが死んでいてもハンドラは落とさず 503。
  // Dispatcher と同じく次 request で復帰する。
  case storage.call_pending_count(store), metrics.snapshot(metrics) {
    Ok(pending), Ok(snap) -> {
      let body = metrics.prometheus(snap, pending)
      response.new(200)
      |> response.set_header("content-type", "text/plain; version=0.0.4")
      |> response.set_body(mist.Bytes(bytes_tree.from_string(body)))
    }
    _, _ -> text(503, "unavailable\n")
  }
}

fn accepted(event_id: String, deliveries: Int) -> Response(ResponseData) {
  let body =
    json.object([
      #("id", json.string(event_id)),
      #("accepted", json.bool(True)),
      #("deliveries", json.int(deliveries)),
    ])
    |> json.to_string
  response.new(202)
  |> response.set_header("content-type", "application/json")
  |> response.set_body(mist.Bytes(bytes_tree.from_string(body)))
}

fn json_error(status: Int, reason: String) -> Response(ResponseData) {
  let body =
    json.object([
      #("error", json.string(reason)),
      #("accepted", json.bool(False)),
    ])
    |> json.to_string
  response.new(status)
  |> response.set_header("content-type", "application/json")
  |> response.set_body(mist.Bytes(bytes_tree.from_string(body)))
}

fn text(status: Int, body: String) -> Response(ResponseData) {
  response.new(status)
  |> response.set_header("content-type", "text/plain")
  |> response.set_body(mist.Bytes(bytes_tree.from_string(body)))
}
