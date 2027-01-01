# Row transforms

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

[Prepare a contact list](#prepare-a-contact-list) · [Select and rename columns](#select-and-rename-columns) · [Work with strings](#work-with-strings) · [Extract typed values from JSON](#extract-typed-values-from-json) · [Validate incoming data](#validate-incoming-data) · [Preserve change events](#preserve-change-events)

Use `transform` between the source and the sink to shape each row. Stages run in the order shown for a
linear job. Use `plugin_output` and `plugin_input` to name and connect branches.

## Prepare a contact list

This job keeps current records, splits a full name, and selects two fields for the output. It prints
`{"id":7,"surname":"van Dijk"}`.

```hocon
source {
  FakeSource {
    schema { fields { id = int, name = string } }
    rows = [
      { kind = INSERT, fields = [7, "Sam van Dijk"] },
      { kind = DELETE, fields = [8, "Chris Lee"] }
    ]
  }
}
transform {
  FilterRowKind { include_kinds = [INSERT, UPDATE_AFTER] }
  Split {
    split_field = name
    separator = " "
    output_fields = [first, last]
  }
  FieldMapper { field_mapper = { id = id, last = surname } }
}
sink { Console {} }
```

## Select and rename columns

| Transform     | Options and behavior                                                                                                                         |
| ------------- | -------------------------------------------------------------------------------------------------------------------------------------------- |
| `FieldMapper` | `field_mapper = { name = full_name, id = id }` selects fields in mapping order. Keys are input names and values are output names.            |
| `Filter`      | Choose `include_fields = [name, id]` for a projection in list order or `exclude_fields = [raw]` to keep the remaining fields in input order. |
| `Copy`        | `fields = { backup = name }` adds an independent copy. Keys are destinations. All copies read the input row, so two fields can swap values.  |
| `FieldRename` | `convert_case` accepts `UPPER` or `LOWER`. Use `prefix` and `suffix` for common affixes.                                                     |

For `FieldRename`, an entry in `specific` such as `{ field_name = id, target_name = customer_id }` takes
priority over every other rule. For the remaining names, the last matching rule in `replacements_with_regex`
wins. Each rule takes `replace_from`, `replace_to` and an optional `is_regex` (default `true`). Use `false`
for exact names. Case conversion applies to the text outside matches, and affixes are added last.

## Work with strings

Regular expressions use JavaScript syntax. In a quoted HOCON or JSON string, write `"\\d+"` to match digits.

- **Replace** takes `replace_fields`, `pattern` and `replacement`. It replaces all literal matches by
  default. Set `is_regex = true` for capture references like `$1`, and add `replace_first = true` for a
  single regex match. The legacy `replace_field` accepts one field name.
- **Split** takes `split_field`, a regex `separator`, and `output_fields`. The last field keeps the
  remaining text. Missing parts become null and a trailing separator produces an empty string.
- **RegexExtract** searches `source_field` with `regex_pattern` and writes each capture group to the
  corresponding entry in `output_fields`. Use an equally sized `default_values` list for null input or a
  failed match. The default is null.

## Extract typed values from JSON

Add this block inside `transform` for a row that carries an event object, JSON text or UTF-8 bytes in
`event`. A single path defaults to `STRING`. For batch extraction use equal-length arrays of paths, names
and types.

```hocon
JsonPath {
  columns = [{
    src_field = event
    path = ["$.customer.id", "$.items[*].sku"]
    dest_field = [customer_id, products]
    dest_type = [BIGINT, "ARRAY<STRING>"]
  }]
}
```

Start paths with `$`. Select fields with `.name` or `['a.b']`, index arrays with `[0]`, and use `[*]` or
`.*` to collect multiple values. Set `column_error_handle_way` to `SKIP` for a null result, `SKIP_ROW` to
drop the row, or `FAIL` to surface an error. A column policy takes precedence over `row_error_handle_way`,
which accepts `FAIL` (default) or `SKIP`.

## Validate incoming data

`DataValidator` checks every rule and reports all failed checks together. Choose
`row_error_handle_way = SKIP` to keep valid rows. The default is `FAIL`.

```hocon
DataValidator {
  field_rules = [
    { field_name = quantity, rules = [
      { rule_type = NOT_NULL },
      { rule_type = RANGE, min_value = 1, max_value = 500 }
    ] },
    { field_name = sku, rule_type = REGEX, pattern = "[A-Z]{3}[0-9]{4}" }
  ]
}
```

Each rule accepts `custom_message`. Use `NOT_NULL` for required values. Other rules accept null.

- `RANGE` takes `min_value`, `max_value` or both. Both bounds are inclusive by default. Adjust with
  `min_inclusive` and `max_inclusive`. Numeric values use decimal comparisons, other values use text order.
- `LENGTH` accepts `exact_length`, `min_length` and `max_length` for strings, arrays and bytes.
- `REGEX` matches the entire value. Use `case_sensitive = false` for case-insensitive matches.

## Preserve change events

`FilterRowKind` accepts either `include_kinds` or `exclude_kinds`. `RowKindExtractor` saves the original
kind in `row_kind`, then emits an `INSERT` event. Choose a fresh name with `custom_field_name`.

| `transform_type = FULL` | `transform_type = SHORT` (default) |
| ----------------------- | ---------------------------------- |
| `INSERT`                | `+I`                               |
| `UPDATE_BEFORE`         | `-U`                               |
| `UPDATE_AFTER`          | `+U`                               |
| `DELETE`                | `-D`                               |

See Apache SeaTunnel’s [transform reference](https://seatunnel.apache.org/docs/transforms/common-options/)
for upstream examples and wiring conventions.
