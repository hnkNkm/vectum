import gleam/dict
import gleam/list
import gleam/option.{Some}
import gleam/string
import vectum/event
import vectum/transform

fn obj(fields: List(#(String, event.EventValue))) -> event.EventValue {
  event.Object(dict.from_list(fields))
}

fn base_data() -> event.EventValue {
  obj([
    #("orderNo", event.String("A-1")),
    #(
      "customer",
      obj([
        #("id", event.Int(7)),
        #("name", event.String("Ada")),
        #("empty", event.Null),
      ]),
    ),
    #("internal", obj([#("debug", event.Bool(True))])),
  ])
}

fn base_event(data: event.EventValue) -> event.Event {
  event.Event(
    id: "evt-1",
    source: "shop",
    event_type: "order.created",
    timestamp: "2026-01-01T00:00:00.000Z",
    data:,
    metadata: dict.from_list([#("x-source", "keep")]),
  )
}

fn contains_message(messages: List(String), part: String) -> Bool {
  list.any(messages, fn(message) { string.contains(message, part) })
}

pub fn rename_moves_dotted_path_and_keeps_metadata_test() {
  let rule =
    transform.Transform(..transform.empty(), rename: [
      #("customer.id", "customer_id"),
    ])
  let original = base_event(base_data())
  let assert Ok(transformed) = transform.apply(rule, original)
  assert event.get_path(transformed.data, "customer_id") == Ok(event.Int(7))
  assert event.get_path(transformed.data, "customer.id") == Error(Nil)
  assert event.get_path(transformed.data, "customer.name")
    == Ok(event.String("Ada"))
  // 入力 Event は変更しない(元 Event は SQLite に保持される)
  assert event.equal(original.data, base_data())
  assert original.metadata == dict.from_list([#("x-source", "keep")])
  assert transformed.metadata == original.metadata
  assert transformed.event_type == "order.created"
  assert transformed.id == "evt-1"
}

pub fn rename_missing_is_noop_and_null_value_moves_test() {
  let missing =
    transform.Transform(..transform.empty(), rename: [
      #("customer.missing", "x"),
    ])
  let original = base_event(base_data())
  let assert Ok(unchanged) = transform.apply(missing, original)
  assert event.get_path(unchanged.data, "x") == Error(Nil)
  assert event.equal(unchanged.data, base_data())

  let null_move =
    transform.Transform(..transform.empty(), rename: [
      #("customer.empty", "empty_flag"),
    ])
  let assert Ok(moved) = transform.apply(null_move, original)
  assert event.get_path(moved.data, "empty_flag") == Ok(event.Null)
  assert event.get_path(moved.data, "customer.empty") == Error(Nil)
}

pub fn rename_target_collision_is_error_test() {
  let data =
    obj([
      #("orderNo", event.String("A-1")),
      #("order_id", event.String("existing")),
    ])
  let rule =
    transform.Transform(..transform.empty(), rename: [#("orderNo", "order_id")])
  let assert Error(transform.TargetCollision("order_id")) =
    transform.apply(rule, base_event(data))
}

pub fn map_copies_source_and_creates_nested_target_test() {
  let rule =
    transform.Transform(..transform.empty(), map: [
      #("customer.name", "contact.name"),
    ])
  let original = base_event(base_data())
  let assert Ok(transformed) = transform.apply(rule, original)
  assert event.get_path(transformed.data, "customer.name")
    == Ok(event.String("Ada"))
  assert event.get_path(transformed.data, "contact.name")
    == Ok(event.String("Ada"))

  let noop =
    transform.Transform(..transform.empty(), map: [#("missing", "target")])
  let assert Ok(unchanged) = transform.apply(noop, original)
  assert event.get_path(unchanged.data, "target") == Error(Nil)
  assert event.equal(unchanged.data, base_data())

  let collision =
    transform.Transform(..transform.empty(), map: [
      #("orderNo", "customer.name"),
    ])
  let assert Error(transform.TargetCollision("customer.name")) =
    transform.apply(collision, original)
}

pub fn drop_removes_nested_and_prunes_empty_parent_test() {
  let rule = transform.Transform(..transform.empty(), drop: ["internal.debug"])
  let assert Ok(transformed) = transform.apply(rule, base_event(base_data()))
  assert event.get_path(transformed.data, "internal.debug") == Error(Nil)
  // 空になった祖先 Object も削除される
  assert event.get_path(transformed.data, "internal") == Error(Nil)
  assert event.get_path(transformed.data, "orderNo") == Ok(event.String("A-1"))

  let missing =
    transform.Transform(..transform.empty(), drop: ["customer.missing"])
  let assert Ok(unchanged) = transform.apply(missing, base_event(base_data()))
  assert event.equal(unchanged.data, base_data())
  assert event.get_path(unchanged.data, "customer.empty") == Ok(event.Null)
}

pub fn select_keeps_only_listed_paths_test() {
  let rule =
    transform.Transform(
      ..transform.empty(),
      select: Some(["orderNo", "customer.id", "customer.empty", "missing"]),
    )
  let assert Ok(selected) = transform.apply(rule, base_event(base_data()))
  assert event.equal(
    selected.data,
    obj([
      #("orderNo", event.String("A-1")),
      #(
        "customer",
        obj([
          #("id", event.Int(7)),
          #("empty", event.Null),
        ]),
      ),
    ]),
  )
  assert event.get_path(selected.data, "customer.name") == Error(Nil)

  let empty_rule = transform.Transform(..transform.empty(), select: Some([]))
  let assert Ok(empty) = transform.apply(empty_rule, base_event(base_data()))
  assert event.equal(empty.data, obj([]))
}

pub fn set_overwrites_and_creates_nested_paths_test() {
  let rule =
    transform.Transform(..transform.empty(), set: [
      #("channel", event.String("erp")),
      #("orderNo", event.String("B-2")),
      #("flags.priority", event.Int(5)),
      #("tags", event.Array([event.String("a"), event.String("b")])),
      #("extra", obj([#("enabled", event.Bool(True))])),
    ])
  let assert Ok(transformed) = transform.apply(rule, base_event(base_data()))
  assert event.get_path(transformed.data, "channel") == Ok(event.String("erp"))
  assert event.get_path(transformed.data, "orderNo") == Ok(event.String("B-2"))
  assert event.get_path(transformed.data, "flags.priority") == Ok(event.Int(5))
  assert event.get_path(transformed.data, "tags")
    == Ok(event.Array([event.String("a"), event.String("b")]))
  assert event.get_path(transformed.data, "extra.enabled")
    == Ok(event.Bool(True))

  let conflict =
    transform.Transform(..transform.empty(), set: [
      #("orderNo.child", event.Int(1)),
    ])
  let assert Error(transform.PathConflict("orderNo.child")) =
    transform.apply(conflict, base_event(base_data()))
}

pub fn type_override_allows_non_object_data_test() {
  let array_event = base_event(event.Array([event.Int(1)]))
  let rule =
    transform.Transform(..transform.empty(), event_type: Some("order.synced"))
  let assert Ok(mapped) = transform.apply(rule, array_event)
  assert mapped.event_type == "order.synced"
  assert mapped.data == array_event.data

  let data_rule = transform.Transform(..transform.empty(), drop: ["x"])
  let assert Error(transform.DataNotObject) =
    transform.apply(data_rule, array_event)
}

pub fn pipeline_applies_in_fixed_order_test() {
  let data =
    obj([
      #("keep", event.String("k")),
      #("dropped", event.String("d")),
      #("old", event.String("v")),
      #("src", obj([#("nested", event.Int(1)), #("other", event.Int(2))])),
    ])
  let rule =
    transform.Transform(
      rename: [#("src.nested", "moved")],
      map: [#("moved", "copied")],
      select: Some(["keep", "src", "old"]),
      drop: ["dropped", "src.other"],
      set: [#("keep", event.String("overridden")), #("added", event.Bool(True))],
      event_type: Some("mapped"),
    )
  assert transform.validate(rule, "route r transform") == []
  let assert Ok(result) = transform.apply(rule, base_event(data))
  assert result.event_type == "mapped"
  assert event.equal(
    result.data,
    obj([
      #("keep", event.String("overridden")),
      #("old", event.String("v")),
      #("moved", event.Int(1)),
      #("copied", event.Int(1)),
      #("added", event.Bool(True)),
    ]),
  )
}

pub fn validate_rejects_invalid_paths_types_and_conflicts_test() {
  let invalid =
    transform.Transform(
      rename: [#("a", "b")],
      map: [#("x", "b")],
      select: Some(["", "s", "s"]),
      drop: ["d..e", "d..e"],
      set: [#("b.c", event.Int(1))],
      event_type: Some("*"),
    )
  let messages = transform.validate(invalid, "route r transform")
  assert contains_message(
    messages,
    "select path \"\" is not a valid dotted path",
  )
  assert contains_message(messages, "duplicate select path \"s\"")
  assert contains_message(
    messages,
    "drop path \"d..e\" is not a valid dotted path",
  )
  assert contains_message(messages, "duplicate drop path \"d..e\"")
  assert contains_message(messages, "conflicting write targets \"b\"")
  assert contains_message(messages, "type must not be \"*\"")
  assert list.all(messages, fn(message) {
    string.starts_with(message, "route r transform: ")
  })

  let rename_conflict =
    transform.Transform(..transform.empty(), rename: [#("a", "a.b")])
  let rename_messages = transform.validate(rename_conflict, "route r transform")
  assert contains_message(
    rename_messages,
    "rename target \"a.b\" conflicts with source \"a\"",
  )

  let map_conflict =
    transform.Transform(..transform.empty(), map: [#("a", "b"), #("b", "c")])
  let map_messages = transform.validate(map_conflict, "route r transform")
  assert contains_message(
    map_messages,
    "map target \"b\" conflicts with source \"b\"",
  )

  let blank_type =
    transform.Transform(..transform.empty(), event_type: Some("  "))
  assert contains_message(
    transform.validate(blank_type, "route r transform"),
    "type must not be blank",
  )
}

pub fn validate_accepts_valid_full_rule_test() {
  let rule =
    transform.Transform(
      rename: [#("orderNo", "order_id"), #("customer.id", "customer_id")],
      map: [#("customer.email", "contact.email")],
      select: Some(["orderNo", "customer", "internal"]),
      drop: ["internal.debug"],
      set: [
        #("channel", event.String("erp")),
        #("flags.priority", event.Int(1)),
      ],
      event_type: Some("order.synced"),
    )
  assert transform.validate(rule, "route r transform") == []
  // 親子パスを別 target へ移すのはprefix衝突ではない
  let nested_ok =
    transform.Transform(..transform.empty(), map: [
      #("customer.id", "flat.id"),
      #("customer.name", "flat.name"),
    ])
  assert transform.validate(nested_ok, "route r transform") == []
}

pub fn non_object_select_set_and_primitive_type_override_test() {
  let primitive = base_event(event.String("raw"))
  let select_rule =
    transform.Transform(..transform.empty(), select: Some(["a"]))
  let assert Error(transform.DataNotObject) =
    transform.apply(select_rule, primitive)
  let set_rule =
    transform.Transform(..transform.empty(), set: [#("a", event.Int(1))])
  let assert Error(transform.DataNotObject) =
    transform.apply(set_rule, primitive)
  let map_rule = transform.Transform(..transform.empty(), map: [#("a", "b")])
  let assert Error(transform.DataNotObject) =
    transform.apply(map_rule, primitive)
  let rename_rule =
    transform.Transform(..transform.empty(), rename: [#("a", "b")])
  let assert Error(transform.DataNotObject) =
    transform.apply(rename_rule, primitive)

  // event_type only transforms do not require object data.
  let type_rule =
    transform.Transform(..transform.empty(), event_type: Some("renamed"))
  let assert Ok(mapped) = transform.apply(type_rule, primitive)
  assert mapped.event_type == "renamed"
  assert mapped.data == primitive.data
}

pub fn rename_and_map_through_scalar_are_path_conflicts_test() {
  let event =
    base_event(
      obj([
        #("scalar", event.String("x")),
        #("src", event.String("v")),
      ]),
    )
  let rename_rule =
    transform.Transform(..transform.empty(), rename: [
      #("src", "scalar.child"),
    ])
  let assert Error(transform.PathConflict("scalar.child")) =
    transform.apply(rename_rule, event)
  let map_rule =
    transform.Transform(..transform.empty(), map: [#("src", "scalar.child")])
  let assert Error(transform.PathConflict("scalar.child")) =
    transform.apply(map_rule, event)

  // The original input is never mutated on failure.
  assert event.get_path(event.data, "src") == Ok(event.String("v"))
  assert event.get_path(event.data, "scalar") == Ok(event.String("x"))
}
