import gleam/dict
import gleam/erlang/process
import gleam/list
import vectum/event
import vectum/filter.{Filter}

fn payment() -> event.EventValue {
  event.Object(
    dict.from_list([
      #("amount", event.Int(150_000)),
      #("currency", event.String("jpy")),
      #(
        "repository",
        event.Object(dict.from_list([#("name", event.String("backend"))])),
      ),
      #("tags", event.Array([event.String("vip"), event.String("eu")])),
    ]),
  )
}

pub fn eq_and_nested_path_test() {
  let f =
    Filter(
      path: "repository.name",
      op: filter.Eq,
      value: event.String("backend"),
    )
  assert filter.matches(f, payment())
}

pub fn neq_test() {
  let f = Filter(path: "currency", op: filter.Neq, value: event.String("usd"))
  assert filter.matches(f, payment())
}

pub fn gte_numeric_test() {
  let f = Filter(path: "amount", op: filter.Gte, value: event.Int(100_000))
  assert filter.matches(f, payment())
  let low = Filter(path: "amount", op: filter.Gte, value: event.Int(200_000))
  assert !filter.matches(low, payment())
}

pub fn contains_string_and_array_test() {
  let text =
    Filter(path: "currency", op: filter.Contains, value: event.String("jp"))
  assert filter.matches(text, payment())
  let item =
    Filter(path: "tags", op: filter.Contains, value: event.String("vip"))
  assert filter.matches(item, payment())
}

pub fn exists_and_not_exists_test() {
  let present = Filter(path: "amount", op: filter.Exists, value: event.Null)
  let missing = Filter(path: "nope", op: filter.NotExists, value: event.Null)
  let missing_fail =
    Filter(path: "amount", op: filter.NotExists, value: event.Null)
  assert filter.matches(present, payment())
  assert filter.matches(missing, payment())
  assert !filter.matches(missing_fail, payment())
}

pub fn and_combination_test() {
  let filters = [
    Filter(path: "amount", op: filter.Gte, value: event.Int(100_000)),
    Filter(path: "currency", op: filter.Eq, value: event.String("jpy")),
  ]
  assert filter.matches_all(filters, payment())
  let failing = [
    Filter(path: "amount", op: filter.Gte, value: event.Int(100_000)),
    Filter(path: "currency", op: filter.Eq, value: event.String("usd")),
  ]
  assert !filter.matches_all(failing, payment())
}

pub fn parse_op_rejects_unknown_test() {
  let assert Ok(filter.Eq) = filter.parse_op("EQ")
  let assert Error(_) = filter.parse_op("regex")
}

pub fn neq_missing_is_false_test() {
  let f = Filter(path: "nope", op: filter.Neq, value: event.String("x"))
  assert !filter.matches(f, payment())
}

pub fn int_comparison_is_exact_test() {
  // 2^62+1 は Float にすると 2^62 に丸められる。整数比較なら区別できる。
  let data =
    event.Object(
      dict.from_list([#("id", event.Int(4_611_686_018_427_387_905))]),
    )
  let f =
    Filter(
      path: "id",
      op: filter.Gt,
      value: event.Int(4_611_686_018_427_387_904),
    )
  assert filter.matches(f, data)
}

fn data_with(value: event.EventValue) -> event.EventValue {
  event.Object(dict.from_list([#("n", value)]))
}

fn range_matches(
  data_value: event.EventValue,
  op: filter.Op,
  filter_value: event.EventValue,
) -> Bool {
  filter.matches(
    Filter(path: "n", op:, value: filter_value),
    data_with(data_value),
  )
}

pub fn numeric_range_does_not_coerce_strings_test() {
  // Data の文字列は数値比較に参加しない。
  let data_string = data_with(event.String("5"))
  assert !filter.matches(
    Filter(path: "n", op: filter.Gt, value: event.Int(4)),
    data_string,
  )
  assert !filter.matches(
    Filter(path: "n", op: filter.Gte, value: event.Int(5)),
    data_string,
  )
  assert !filter.matches(
    Filter(path: "n", op: filter.Lt, value: event.Int(6)),
    data_string,
  )
  assert !filter.matches(
    Filter(path: "n", op: filter.Lte, value: event.Int(5)),
    data_string,
  )

  // filter value 側の文字列も数値比較に参加しない。
  assert !range_matches(event.Int(5), filter.Lt, event.String("4"))
  assert !range_matches(event.Int(5), filter.Gt, event.String("4"))
  assert !range_matches(event.Float(5.0), filter.Lte, event.String("4"))

  // eq / neq は従来どおり数値同士の等価と、異種型の非等価を保つ。
  assert !filter.matches(
    Filter(path: "n", op: filter.Eq, value: event.Int(5)),
    data_string,
  )
  assert filter.matches(
    Filter(path: "n", op: filter.Neq, value: event.Int(5)),
    data_string,
  )
  assert range_matches(event.Int(5), filter.Eq, event.Float(5.0))
  assert !range_matches(event.Int(5), filter.Neq, event.Float(5.0))
}

pub fn numeric_range_is_exact_beyond_2_53_test() {
  let two_53 = 9_007_199_254_740_992
  let odd = 9_007_199_254_740_993
  let float_two_53 = 9_007_199_254_740_992.0

  // Int(2^53+1) > Float(2^53) を Float 丸めなしで判定する。
  assert range_matches(event.Int(odd), filter.Gt, event.Float(float_two_53))
  assert range_matches(event.Int(odd), filter.Gte, event.Float(float_two_53))
  assert !range_matches(event.Int(odd), filter.Lt, event.Float(float_two_53))
  assert !range_matches(event.Int(odd), filter.Lte, event.Float(float_two_53))
  assert !range_matches(event.Int(odd), filter.Eq, event.Float(float_two_53))
  assert range_matches(event.Int(odd), filter.Neq, event.Float(float_two_53))

  // 逆方向: Float(2^53) < Int(2^53+1)。
  assert range_matches(event.Float(float_two_53), filter.Lt, event.Int(odd))
  assert range_matches(event.Float(float_two_53), filter.Lte, event.Int(odd))
  assert !range_matches(event.Float(float_two_53), filter.Gt, event.Int(odd))
  assert !range_matches(event.Float(float_two_53), filter.Gte, event.Int(odd))
  assert !range_matches(event.Float(float_two_53), filter.Eq, event.Int(odd))
  assert range_matches(event.Float(float_two_53), filter.Neq, event.Int(odd))

  // 2^53 ちょうどは正確に等しい。
  assert range_matches(event.Int(two_53), filter.Eq, event.Float(float_two_53))
  assert range_matches(event.Int(two_53), filter.Gte, event.Float(float_two_53))
  assert range_matches(event.Int(two_53), filter.Lte, event.Float(float_two_53))
  assert !range_matches(event.Int(two_53), filter.Gt, event.Float(float_two_53))
  assert !range_matches(event.Int(two_53), filter.Lt, event.Float(float_two_53))

  // 小数部と負値。
  assert range_matches(event.Int(5), filter.Lt, event.Float(5.5))
  assert range_matches(event.Int(5), filter.Gt, event.Float(4.5))
  assert range_matches(event.Int(-5), filter.Gt, event.Float(-5.5))
  assert range_matches(event.Int(-5), filter.Lt, event.Float(-4.5))
  assert range_matches(event.Float(-2.5), filter.Lt, event.Int(-2))
  assert range_matches(event.Float(-2.5), filter.Gt, event.Int(-3))
  assert range_matches(event.Float(2.5), filter.Gt, event.Int(2))
  assert range_matches(event.Float(2.5), filter.Lt, event.Int(3))
}

pub fn contains_array_uses_exact_numeric_equality_test() {
  let two_53 = 9_007_199_254_740_992
  let odd = 9_007_199_254_740_993
  let float_two_53 = 9_007_199_254_740_992.0

  let haystack = event.Array([event.Int(odd)])
  assert !range_matches(haystack, filter.Contains, event.Float(float_two_53))
  assert range_matches(haystack, filter.Contains, event.Int(odd))
  assert range_matches(
    event.Array([event.Int(two_53)]),
    filter.Contains,
    event.Float(float_two_53),
  )
}

// ---- Grouped condition(#36) ----

fn resolve_in(
  data: event.EventValue,
) -> fn(filter.Filter) -> Result(event.EventValue, Nil) {
  fn(f: filter.Filter) { event.get_path(data, f.path) }
}

fn amount(value: Int) -> filter.Filter {
  filter.Filter(path: "amount", op: filter.Gte, value: event.Int(value))
}

/// `A OR B`(root any): leaf のどれかがマッチすれば真。
pub fn condition_any_or_test() {
  let condition =
    filter.Condition(op: filter.Any, children: [
      filter.Leaf(amount(200_000)),
      filter.Leaf(filter.Filter(
        path: "currency",
        op: filter.Eq,
        value: event.String("jpy"),
      )),
    ])
  let resolve = resolve_in(payment())
  assert filter.matches_condition(condition, resolve)

  let no_match =
    filter.Condition(op: filter.Any, children: [
      filter.Leaf(amount(200_000)),
      filter.Leaf(filter.Filter(
        path: "currency",
        op: filter.Eq,
        value: event.String("usd"),
      )),
    ])
  assert !filter.matches_condition(no_match, resolve)
}

/// `(A AND B) OR C`: root any の子に all group を持つ。
pub fn condition_all_group_inside_any_test() {
  // (amount >= 100_000 AND currency == "jpy") OR repository.name == "docs"
  let condition =
    filter.Condition(op: filter.Any, children: [
      filter.Group(
        filter.Condition(op: filter.All, children: [
          filter.Leaf(amount(100_000)),
          filter.Leaf(filter.Filter(
            path: "currency",
            op: filter.Eq,
            value: event.String("jpy"),
          )),
        ]),
      ),
      filter.Leaf(filter.Filter(
        path: "repository.name",
        op: filter.Eq,
        value: event.String("docs"),
      )),
    ])
  // group 側がマッチ(payment: amount 150_000 / jpy / backend)
  assert filter.matches_condition(condition, resolve_in(payment()))
  // C 側だけマッチ: 1 要素 object にデータを差し替え
  let docs =
    event.Object(
      dict.from_list([
        #(
          "repository",
          event.Object(dict.from_list([#("name", event.String("docs"))])),
        ),
      ]),
    )
  assert filter.matches_condition(condition, resolve_in(docs))
  // どちらも偽
  let other =
    event.Object(
      dict.from_list([
        #(
          "repository",
          event.Object(dict.from_list([#("name", event.String("other"))])),
        ),
      ]),
    )
  assert !filter.matches_condition(condition, resolve_in(other))
}

/// exists / not_exists は group 内でも leaf として使える。
pub fn condition_exists_and_not_exists_test() {
  let present =
    filter.Condition(op: filter.All, children: [
      filter.Leaf(filter.Filter(
        path: "amount",
        op: filter.Exists,
        value: event.Null,
      )),
      filter.Leaf(filter.Filter(
        path: "nope",
        op: filter.NotExists,
        value: event.Null,
      )),
    ])
  assert filter.matches_condition(present, resolve_in(payment()))

  let missing =
    filter.Condition(op: filter.All, children: [
      filter.Leaf(filter.Filter(
        path: "nope",
        op: filter.Exists,
        value: event.Null,
      )),
    ])
  assert !filter.matches_condition(missing, resolve_in(payment()))
  // all は 1 つでも偽なら偽
  let one_false =
    filter.Condition(op: filter.All, children: [
      filter.Leaf(amount(100_000)),
      filter.Leaf(filter.Filter(
        path: "amount",
        op: filter.NotExists,
        value: event.Null,
      )),
    ])
  assert !filter.matches_condition(one_false, resolve_in(payment()))
}

pub fn parse_group_op_test() {
  let assert Ok(filter.All) = filter.parse_group_op("all")
  let assert Ok(filter.Any) = filter.parse_group_op("ANY")
  let assert Error(_) = filter.parse_group_op("xor")
}

pub fn group_op_to_string_test() {
  assert filter.group_op_to_string(filter.All) == "all"
  assert filter.group_op_to_string(filter.Any) == "any"
}

fn recording_resolve(
  data: event.EventValue,
  seen: process.Subject(String),
) -> fn(filter.Filter) -> Result(event.EventValue, Nil) {
  fn(f: filter.Filter) {
    process.send(seen, f.path)
    event.get_path(data, f.path)
  }
}

fn drain_paths(
  seen: process.Subject(String),
  acc: List(String),
) -> List(String) {
  case process.receive(seen, 0) {
    Ok(path) -> drain_paths(seen, [path, ..acc])
    Error(_) -> list.reverse(acc)
  }
}

/// #78: grouped condition は設定順 (ドキュメント順) に評価し、
/// `any` は最初の真、`all` は最初の偽で短絡する。評価された leaf の
/// パスを記録して順序と短絡を確認する。
pub fn condition_short_circuits_in_order_test() {
  let data = payment()

  // any: 1 つ目 (amount >= 200_000) は偽 → 2 つ目 (currency == jpy) が真で停止。
  // 3 つ目 (nope exists) は評価されない。
  let any_seen = process.new_subject()
  let any_condition =
    filter.Condition(op: filter.Any, children: [
      filter.Leaf(amount(200_000)),
      filter.Leaf(filter.Filter(
        path: "currency",
        op: filter.Eq,
        value: event.String("jpy"),
      )),
      filter.Leaf(filter.Filter(
        path: "nope",
        op: filter.Exists,
        value: event.Null,
      )),
    ])
  assert filter.matches_condition(
    any_condition,
    recording_resolve(data, any_seen),
  )
  assert drain_paths(any_seen, []) == ["amount", "currency"]

  // all: 1 つ目の偽で停止し、後続の leaf は評価されない。
  let all_seen = process.new_subject()
  let all_condition =
    filter.Condition(op: filter.All, children: [
      filter.Leaf(amount(200_000)),
      filter.Leaf(filter.Filter(
        path: "currency",
        op: filter.Eq,
        value: event.String("jpy"),
      )),
    ])
  assert !filter.matches_condition(
    all_condition,
    recording_resolve(data, all_seen),
  )
  assert drain_paths(all_seen, []) == ["amount"]
}
