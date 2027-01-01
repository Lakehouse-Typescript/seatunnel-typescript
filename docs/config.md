# Job configuration

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

Use a HOCON file for a hand-written job or JSON for a generated job. Both follow the
[SeaTunnel configuration model](https://seatunnel.apache.org/docs/introduction/concepts/config/). Start with
a source and a sink. Add `env` for job settings and `transform` for intermediate steps.

## Write a HOCON job

Save this as `users.conf`. The first Console receives two IDs. The second receives the original rows.

```hocon
env {
  job.mode = BATCH
  parallelism = 1
}
source {
  FakeSource {
    plugin_output = users
    row.num = ${count:2}
    schema {
      fields {
        id = int
        name = string
      }
    }
  }
}
transform {
  Filter {
    plugin_input = users
    plugin_output = ids
    include_fields = [id]
  }
}
sink {
  Console { plugin_input = ids }
  Console { plugin_input = users }
}
```

The parser accepts named blocks, `key = value`, `key: value`, line comments with `#` or `//`, arrays, and
double-quoted strings with JSON escapes. Use `"""` around multiline SQL. Separate array items with commas or
line breaks. Quote values containing spaces, URLs, or punctuation, such as `"decimal(12,2)"`. A dot belongs
to the key in `row.num`. An arrow creates a nested path, so `schema->fields->id = int` defines the same
field as `schema { fields { id = int } }`.

## Supply variables

```ts
import { readFile } from 'node:fs/promises';
import { parseConfig } from 'seatunnel-typescript';

const text = await readFile('users.conf', 'utf8');
const config = parseConfig(text, { variables: { count: '3' } });
console.log(config.source[0]?.['row.num']); // 3
```

HOCON expands each placeholder once, using the keys you pass in `variables`. Use `${count}` for a required
value, `${count:2}` for a default, or `${suffix:}` for an empty default. A quoted placeholder always
produces text. A placeholder occupying an entire unquoted value can supply a number, boolean, `null`, JSON
array or JSON object. A missing required value raises a `CONFIG` error with its line and column.

## Generate JSON

Use ordered arrays with a `plugin_name` for each entry. This JSON describes the example with its default
count. Use `parseConfig(text, { format: 'json' })` to require JSON syntax and keep every string literal.

```json
{
  "env": { "job.mode": "BATCH", "parallelism": 1 },
  "source": [
    {
      "plugin_name": "FakeSource",
      "plugin_output": "users",
      "row.num": 2,
      "schema": { "fields": { "id": "int", "name": "string" } }
    }
  ],
  "transform": [
    {
      "plugin_name": "Filter",
      "plugin_input": "users",
      "plugin_output": "ids",
      "include_fields": ["id"]
    }
  ],
  "sink": [
    { "plugin_name": "Console", "plugin_input": "ids" },
    { "plugin_name": "Console", "plugin_input": "users" }
  ]
}
```

`normalizeConfig(value)` accepts an in-memory job with these arrays or named maps such as
`{ sink: { Console: {} } }`. It returns ordered plugin arrays and translates `source_table_name` to
`plugin_input` and `result_table_name` to `plugin_output`. Choose one spelling per option. Use an array for
repeated plugins and a list of input names for a sink that combines several datasets.

Both text formats preserve integer tokens beyond JavaScript's safe range as `bigint`. Use quoted strings for
exact decimal values. Each job is self-contained, with a nesting limit of 128 levels.
