import gleam/dict.{type Dict}
import gleam/list
import gleam/option.{type Option, None, Some}
import gleam/result
import gleam/set
import gleam/string
import vectum/event.{type Event, type EventValue, Event, Object}

/// 宣言的な Event Transformation(#35)。任意コードは実行しない。
///
/// 適用順は固定:
///   1. `select` — 指定した dotted path だけを残す(未指定なら変更しない)
///   2. `drop` — 指定 path を削除する
///   3. `rename` — source path の値を target path へ移動する(同時適用)
///   4. `map` — source path の値 target path へコピーする(同時適用)
///   5. `set` — 静的な値を target path へ書き込む(既存値は上書き)
///   6. `event_type` — Envelope の `type` を差し替える
///
/// 変換対象は Event `data`(JSON Object を要求)と Envelope `type` のみ。
/// `id` / `source` / `time` / `metadata` は変更しない。
pub type Transform {
  Transform(
    rename: List(#(String, String)),
    map: List(#(String, String)),
    select: Option(List(String)),
    drop: List(String),
    set: List(#(String, EventValue)),
    event_type: Option(String),
  )
}

pub type TransformError {
  DataNotObject
  TargetCollision(path: String)
  PathConflict(path: String)
}

pub fn empty() -> Transform {
  Transform(
    rename: [],
    map: [],
    select: None,
    drop: [],
    set: [],
    event_type: None,
  )
}

pub fn error_message(error: TransformError) -> String {
  case error {
    DataNotObject -> "transform requires event data to be a JSON object"
    TargetCollision(path) -> "transform target path already exists: " <> path
    PathConflict(path) ->
      "transform cannot write through a non-object value at path: " <> path
  }
}

/// dotted path は空でない segment を `.` で連結したもの。配列添字は扱わない。
pub fn valid_path(path: String) -> Bool {
  list.all(string.split(path, on: "."), fn(segment) { segment != "" })
}

/// `subject` はエラー文言の接頭辞(例: `route order transform`)。
pub fn validate(transform: Transform, subject: String) -> List(String) {
  let select_errors = case transform.select {
    Some(paths) -> validate_path_list(paths, "select", subject)
    None -> []
  }
  let drop_errors = validate_path_list(transform.drop, "drop", subject)
  let rename_source_errors =
    validate_path_list(
      list.map(transform.rename, fn(pair) { pair.0 }),
      "rename source",
      subject,
    )
  let rename_target_errors =
    validate_path_list(
      list.map(transform.rename, fn(pair) { pair.1 }),
      "rename target",
      subject,
    )
  let map_source_errors =
    validate_path_list(
      list.map(transform.map, fn(pair) { pair.0 }),
      "map source",
      subject,
    )
  let map_target_errors =
    validate_path_list(
      list.map(transform.map, fn(pair) { pair.1 }),
      "map target",
      subject,
    )
  let set_errors =
    validate_path_list(
      list.map(transform.set, fn(pair) { pair.0 }),
      "set target",
      subject,
    )
  let write_targets =
    list.map(transform.rename, fn(pair) { #("rename", pair.1) })
    |> list.append(list.map(transform.map, fn(pair) { #("map", pair.1) }))
    |> list.append(list.map(transform.set, fn(pair) { #("set", pair.0) }))
  let write_target_errors =
    pair_errors(
      list.filter(write_targets, fn(entry) { valid_path(entry.1) }),
      "write targets",
      subject,
    )
  let rename_conflicts =
    cross_errors(
      list.filter(
        list.map(transform.rename, fn(pair) { #("source", pair.0) }),
        fn(entry) { valid_path(entry.1) },
      ),
      list.filter(
        list.map(transform.rename, fn(pair) { #("target", pair.1) }),
        fn(entry) { valid_path(entry.1) },
      ),
      "rename target",
      subject,
    )
  let map_conflicts =
    cross_errors(
      list.filter(
        list.map(transform.map, fn(pair) { #("source", pair.0) }),
        fn(entry) { valid_path(entry.1) },
      ),
      list.filter(
        list.map(transform.map, fn(pair) { #("target", pair.1) }),
        fn(entry) { valid_path(entry.1) },
      ),
      "map target",
      subject,
    )
  let type_errors = case transform.event_type {
    None -> []
    Some(value) ->
      case string.trim(value) {
        "" -> [subject <> ": type must not be blank"]
        _ ->
          case value == "*" {
            True -> [subject <> ": type must not be \"*\""]
            False -> []
          }
      }
  }
  list.flatten([
    select_errors,
    drop_errors,
    rename_source_errors,
    rename_target_errors,
    map_source_errors,
    map_target_errors,
    set_errors,
    write_target_errors,
    rename_conflicts,
    map_conflicts,
    type_errors,
  ])
  |> dedupe_messages
}

fn validate_path_list(
  paths: List(String),
  kind: String,
  subject: String,
) -> List(String) {
  let invalid =
    list.filter_map(paths, fn(path) {
      case valid_path(path) {
        True -> Error(Nil)
        False ->
          Ok(
            subject
            <> ": "
            <> kind
            <> " path \""
            <> path
            <> "\" is not a valid dotted path",
          )
      }
    })
  let #(_seen, dups) =
    list.fold(paths, #(set.new(), []), fn(acc, path) {
      let #(seen, found) = acc
      case set.contains(seen, path) {
        True -> #(seen, list.append(found, [path]))
        False -> #(set.insert(seen, path), found)
      }
    })
  let duplicate_errors =
    list.map(dups, fn(path) {
      subject <> ": duplicate " <> kind <> " path \"" <> path <> "\""
    })
  list.append(invalid, duplicate_errors)
}

fn pair_errors(
  entries: List(#(String, String)),
  kind: String,
  subject: String,
) -> List(String) {
  case entries {
    [] -> []
    [first, ..rest] -> {
      let messages =
        list.filter_map(rest, fn(second) {
          case paths_conflict(first.1, second.1) {
            True ->
              Ok(
                subject
                <> ": conflicting "
                <> kind
                <> " \""
                <> first.1
                <> "\" ("
                <> first.0
                <> ") and \""
                <> second.1
                <> "\" ("
                <> second.0
                <> ")",
              )
            False -> Error(Nil)
          }
        })
      list.append(messages, pair_errors(rest, kind, subject))
    }
  }
}

fn cross_errors(
  lefts: List(#(String, String)),
  rights: List(#(String, String)),
  kind: String,
  subject: String,
) -> List(String) {
  list.flat_map(lefts, fn(left) {
    list.filter_map(rights, fn(right) {
      case paths_conflict(left.1, right.1) {
        True ->
          Ok(
            subject
            <> ": "
            <> kind
            <> " \""
            <> right.1
            <> "\" conflicts with "
            <> left.0
            <> " \""
            <> left.1
            <> "\"",
          )
        False -> Error(Nil)
      }
    })
  })
}

fn dedupe_messages(messages: List(String)) -> List(String) {
  let #(_seen, unique) =
    list.fold(messages, #(set.new(), []), fn(acc, message) {
      let #(seen, out) = acc
      case set.contains(seen, message) {
        True -> acc
        False -> #(set.insert(seen, message), list.append(out, [message]))
      }
    })
  unique
}

fn paths_conflict(left: String, right: String) -> Bool {
  segments_conflict(path_segments(left), path_segments(right))
}

fn path_segments(path: String) -> List(String) {
  string.split(path, on: ".")
}

/// segment 列の equality または prefix 関係を衝突とみなす。
fn segments_conflict(left: List(String), right: List(String)) -> Bool {
  case left, right {
    [], [] -> True
    [], _ | _, [] -> False
    [a, ..ar], [b, ..br] ->
      a == b && { ar == [] || br == [] || segments_conflict(ar, br) }
  }
}

/// パス変換を適用する。入力 Event は変更せず新しい Event を返す。
pub fn apply(
  transform: Transform,
  event: Event,
) -> Result(Event, TransformError) {
  let has_data_ops =
    transform.rename != []
    || transform.map != []
    || transform.drop != []
    || transform.set != []
    || case transform.select {
      Some(_) -> True
      None -> False
    }
  use data <- result.try(case has_data_ops {
    False -> Ok(event.data)
    True ->
      case event.data {
        Object(_) -> {
          use value <- result.try(apply_select(transform.select, event.data))
          use value <- result.try(apply_drop(transform.drop, value))
          use value <- result.try(apply_rename(transform.rename, value))
          use value <- result.try(apply_map(transform.map, value))
          apply_set(transform.set, value)
        }
        _ -> Error(DataNotObject)
      }
  })
  let event_type = case transform.event_type {
    Some(mapped) -> mapped
    None -> event.event_type
  }
  Ok(Event(..event, event_type:, data:))
}

fn apply_select(
  select: Option(List(String)),
  data: EventValue,
) -> Result(EventValue, TransformError) {
  case select {
    None -> Ok(data)
    Some(paths) -> {
      let selected =
        list.fold(
          list.sort(paths, by: string.compare),
          Ok(Object(dict.new())),
          fn(acc, path) {
            use out <- result.try(acc)
            case lookup(data, path_segments(path)) {
              Found(value) ->
                write_path(out, path_segments(path), value, True, path)
              _ -> Ok(out)
            }
          },
        )
      selected
    }
  }
}

fn apply_drop(
  paths: List(String),
  data: EventValue,
) -> Result(EventValue, TransformError) {
  let result =
    list.fold(list.sort(paths, by: string.compare), data, fn(acc, path) {
      remove_path(acc, path_segments(path))
    })
  Ok(result)
}

fn apply_rename(
  pairs: List(#(String, String)),
  data: EventValue,
) -> Result(EventValue, TransformError) {
  let sorted = list.sort(pairs, by: fn(a, b) { string.compare(a.0, b.0) })
  let found =
    list.filter_map(sorted, fn(pair) {
      let #(source, target) = pair
      case lookup(data, path_segments(source)) {
        Found(value) -> Ok(#(source, target, value))
        _ -> Error(Nil)
      }
    })
  let without_sources =
    list.fold(found, data, fn(acc, entry) {
      let #(source, _target, _value) = entry
      remove_path(acc, path_segments(source))
    })
  let written =
    list.fold(found, Ok(without_sources), fn(acc, entry) {
      use out <- result.try(acc)
      let #(_source, target, value) = entry
      write_path(out, path_segments(target), value, False, target)
    })
  // rename は移動なので source が無い場合 target も書かない。
  written
}

fn apply_map(
  pairs: List(#(String, String)),
  data: EventValue,
) -> Result(EventValue, TransformError) {
  let sorted = list.sort(pairs, by: fn(a, b) { string.compare(a.0, b.0) })
  let found =
    list.filter_map(sorted, fn(pair) {
      let #(source, target) = pair
      case lookup(data, path_segments(source)) {
        Found(value) -> Ok(#(target, value))
        _ -> Error(Nil)
      }
    })
  list.fold(found, Ok(data), fn(acc, entry) {
    use out <- result.try(acc)
    let #(target, value) = entry
    write_path(out, path_segments(target), value, False, target)
  })
}

fn apply_set(
  entries: List(#(String, EventValue)),
  data: EventValue,
) -> Result(EventValue, TransformError) {
  let sorted = list.sort(entries, by: fn(a, b) { string.compare(a.0, b.0) })
  list.fold(sorted, Ok(data), fn(acc, entry) {
    use out <- result.try(acc)
    let #(path, value) = entry
    write_path(out, path_segments(path), value, True, path)
  })
}

type Lookup {
  Found(EventValue)
  Missing
  Blocked
}

fn lookup(root: EventValue, segments: List(String)) -> Lookup {
  case segments {
    [] -> Found(root)
    _ ->
      case root {
        Object(fields) -> walk_lookup(fields, segments)
        _ -> Blocked
      }
  }
}

fn walk_lookup(
  fields: Dict(String, EventValue),
  segments: List(String),
) -> Lookup {
  case segments {
    [] -> Found(Object(fields))
    [key] ->
      case dict.get(fields, key) {
        Ok(value) -> Found(value)
        Error(_) -> Missing
      }
    [key, ..rest] ->
      case dict.get(fields, key) {
        Error(_) -> Missing
        Ok(Object(inner)) -> walk_lookup(inner, rest)
        Ok(_) -> Blocked
      }
  }
}

/// 指定 path の値を削除する。空になった祖先 Object は連鎖的に削除する
/// (root の Object 自体は残す)。
fn remove_path(root: EventValue, segments: List(String)) -> EventValue {
  case root, segments {
    Object(fields), [key] ->
      case dict.has_key(fields, key) {
        True -> Object(dict.delete(fields, key))
        False -> Object(fields)
      }
    Object(fields), [key, ..rest] ->
      case dict.get(fields, key) {
        Ok(Object(inner)) ->
          case remove_path(Object(inner), rest) {
            Object(new_fields) ->
              case dict.size(new_fields) == 0 {
                True -> Object(dict.delete(fields, key))
                False -> Object(dict.insert(fields, key, Object(new_fields)))
              }
            other -> Object(dict.insert(fields, key, other))
          }
        _ -> Object(fields)
      }
    _, _ -> root
  }
}

fn write_path(
  root: EventValue,
  segments: List(String),
  value: EventValue,
  overwrite: Bool,
  full_path: String,
) -> Result(EventValue, TransformError) {
  case root, segments {
    Object(fields), [key] -> {
      let exists = dict.has_key(fields, key)
      case exists, overwrite {
        True, False -> Error(TargetCollision(full_path))
        _, _ -> Ok(Object(dict.insert(fields, key, value)))
      }
    }
    Object(fields), [key, ..rest] ->
      case dict.get(fields, key) {
        Error(_) -> {
          use inner <- result.try(write_path(
            Object(dict.new()),
            rest,
            value,
            overwrite,
            full_path,
          ))
          Ok(Object(dict.insert(fields, key, inner)))
        }
        Ok(Object(inner_fields)) -> {
          use new_inner <- result.try(write_path(
            Object(inner_fields),
            rest,
            value,
            overwrite,
            full_path,
          ))
          Ok(Object(dict.insert(fields, key, new_inner)))
        }
        Ok(_) -> Error(PathConflict(full_path))
      }
    _, _ -> Error(PathConflict(full_path))
  }
}
