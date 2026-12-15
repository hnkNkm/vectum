import gleam/bit_array
import gleam/crypto
import gleam/list
import gleam/string

/// `Authorization: Bearer <token>` の検証。scheme は大小文字非依存
/// (RFC 7235) で解釈し、token 比較は定数時間。
///
/// `crypto.secure_compare` は長さが異なると即座に False を返すため、
/// 生トークン同士ではなく SHA-256 ダイジェスト(常に 32 バイト)同士を
/// 比較する。これで設定トークンの長さもタイミングに漏れない。
pub fn verify(token: String, provided: String) -> Bool {
  case extract_token(provided) {
    Error(_) -> False
    Ok(presented) -> crypto.secure_compare(digest(token), digest(presented))
  }
}

fn digest(value: String) -> BitArray {
  crypto.hash(crypto.Sha256, bit_array.from_string(value))
}

/// Authorization 値から `Bearer <token>` の token 部分を取り出す。
/// scheme と token の区切りは RFC 7235 の `1*SP` (1 つ以上の半角スペース)
/// を許容し、タブなど他の空白や token 内の空白は拒否する。token 自体の
/// 文字種は設定側で b64token に限定済みで、不一致は比較で False になる。
fn extract_token(value: String) -> Result(String, Nil) {
  let parts =
    value
    |> string.trim
    |> string.split(" ")
    |> list.filter(fn(part) { part != "" })
  case parts {
    [scheme, presented] ->
      case string.lowercase(scheme) == "bearer" {
        True -> Ok(presented)
        False -> Error(Nil)
      }
    _ -> Error(Nil)
  }
}
