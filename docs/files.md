# Local files

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

[Convert a CSV file to JSON Lines](#convert-a-csv-file-to-json-lines) · [Read a dataset](#read-a-dataset) · [Exchange Arrow IPC streams](#exchange-arrow-ipc-streams) · [Stream Parquet](#stream-parquet) · [Write and rerun](#write-and-rerun) · [Publishing a result](#publishing-a-result)

Use `LocalFile` to read files and directory trees. Choose UTF-8 CSV, text, JSON Lines, Apache Arrow IPC
streams or Apache Parquet. A local path resolves against the job's base directory. A `file:` URL identifies
an absolute path.

## Convert a CSV file to JSON Lines

Save these rows in `people.csv`.

```csv
name,id,city
"Ada, Jr.",1,London
Lee,2,Taipei
```

Run this job from the same directory. A second run replaces the result with the same two rows.

```hocon
env { job.mode = BATCH }
source {
  LocalFile {
    path = "people.csv"
    file_format_type = "csv"
    csv_use_header_line = true
    schema.fields = { id = int, name = string }
  }
}
sink {
  LocalFile {
    path = "people.jsonl"
    file_format_type = "json"
    data_save_mode = "DROP_DATA"
  }
}
```

The first line of `people.jsonl` is `{"id":1,"name":"Ada, Jr."}`. The header maps names to values and the
schema sets field order and types. Use `schema.columns` for defaults and nullability.

## Read a dataset

- The reader walks directories recursively in sorted name order, skipping hidden entries, symbolic links
  within the tree and `_SUCCESS`. Set `recursive_file_scan = false` for direct children. Filter by
  `filename_extension = "csv"` or use a regular expression in `file_filter_pattern` for the filename.
- A directory such as `region=west` contributes `region` with string value `west`. Use distinct names for
  file fields and partition keys, or set `parse_partition_from_path = false` to keep just the file fields.
- `read_columns` projects named fields in the requested order. The reader adds partition keys after
  projection.
- CSV defaults to commas, double quotes and doubled quotes for escapes. Quoted fields can span lines.
  Customize `quote_char` and `escape_char`. Set `skip_header_row_number` to the number of physical preamble
  lines before the header or data. With `csv_use_header_line = true`, the reader can also infer string
  fields directly from the header. For parsed CSV records, an unquoted empty field represents null and a
  quoted empty field represents the empty string. A blank line in a single-column dataset represents one
  null record.
- Text defaults to the Hive field separator U+0001. Set `field_delimiter` and `row_delimiter` for a custom
  layout. CSV and text with a schema read fields in schema order. With both schema and CSV header inference
  omitted, a line becomes a single `content` field.
- JSON Lines uses one object per line. An optional schema selects fields and converts values. Use decimal
  strings for exact decimal values. Integer literals retain full precision. The writer stores Node.js
  Buffers and Uint8Arrays as Base64 strings. Use a `bytes` field to read them back as Uint8Arrays.

## Exchange Arrow IPC streams

Install the Arrow peer for jobs that exchange record batches with other tools.

```sh
npm install arrow-typescript
```

This job writes a single IPC stream to `orders.arrows`. Run it again to replace the previous stream.

```hocon
source {
  Memory {
    rows = [
      { id = "9007199254740993", amount = "1234567890123456.7890", city = "Zürich" },
      { id = "9007199254740994", amount = "-23.0001", city = null }
    ]
  }
}
sink {
  LocalFile {
    path = "orders.arrows"
    data_save_mode = "DROP_DATA"
    schema.fields = { id = bigint, amount = "decimal(20,4)", city = string }
    arrow_batch_rows = 1
    row_kind_column = "_change"
  }
}
```

The sink uses `schema.fields` or `schema.columns` to set the wire types. Each file has one schema, record
batches of up to `arrow_batch_rows` rows (4096 by default) and an end marker. The writer waits for the
staged file between batches. Choose `none` (default), `lz4` or `zstd` for `compress_codec`.

Read the result with this second job. The Arrow reader infers types and compression from the stream.
`read_columns` selects fields in the requested order. Supply a source schema to apply SeaTunnel conversions
and defaults before projection.

```hocon
source {
  LocalFile {
    path = "orders.arrows"
    read_columns = ["id", "amount"]
    row_kind_column = "_change"
  }
}
transform { RowKindExtractor { transform_type = "FULL" } }
sink { Console {} }
```

For change data capture, set `row_kind_column` on both ends. Reserve a distinct field outside the data
schema. The sink adds a required UTF-8 column containing `INSERT`, `UPDATE_BEFORE`, `UPDATE_AFTER` or
`DELETE`. The reader restores that value as event metadata, including when projecting data columns.
`RowKindExtractor` in this example makes the change visible in the console.

For a mixed JSON Lines and Arrow feed, use a `bigint` field on the Arrow sink to keep every ID in the same
physical type, from zero through the signed 64-bit limits. Both decimal integer strings and integer literals
work as input. Use `int` for smaller counters such as a revision number.

Arrow `int64` maps to JavaScript `bigint`, decimals to exact strings and binary to `Uint8Array`. Arrays,
nested rows and string-keyed maps retain their structure and nulls. Use `timestamp` for local wall time and
`timestamp_tz` for instants normalized to UTC. Times and timestamps default to microseconds. Set
`arrow_timestamp_unit = "nanos"` for nanosecond precision within the signed 64-bit range.

For directories, set `file_format_type = "arrow"` on both ends. Each appended part is an independent stream.
Each file holds exactly one stream. SeaTunnel checks that the end marker coincides with the end of the file
before committing downstream files, including when using earlier Arrow peers.

## Stream Parquet

Install the optional Parquet peer in the application running the job.

```sh
npm install parquet-typescript
```

Use the JSON Lines result from the first job as the source for this conversion.

```hocon
source { LocalFile { path = "people.jsonl" } }
sink {
  LocalFile {
    path = "people.parquet"
    schema.fields = { id = int, name = string }
    data_save_mode = "DROP_DATA"
  }
}
```

The Parquet reader infers schema from file metadata and reads byte ranges as needed. Supply `read_columns`
to select top-level fields at read time with the inferred schema. An explicit source schema converts the
decoded values before projection.

Every Parquet sink uses an explicit `schema.fields` or `schema.columns`. Supported types include `boolean`,
`tinyint`, `smallint`, `int`, `bigint`, `float`, `double`, `decimal(p,s)`, `string`, `bytes`, `date`,
`time`, `timestamp`, `timestamp_tz`, arrays, nested rows and string-keyed maps. The writer uses microsecond
precision by default and stores `timestamp_tz` as UTC. Integers of 64 bits map to JavaScript `bigint` and
decimals map to fixed-scale strings.

For event histories with several changes in a microsecond, set `parquet_timestamp_unit = "nanos"` on the
sink. This selects nanoseconds for every `timestamp` and `timestamp_tz` field, including nested fields. Use
dates from 1677-09-21T00:12:43.145224192 through 2262-04-11T23:47:16.854775807 at this precision. The
default `"micros"` supports a wider date range. Time-of-day fields use microseconds for writes. The reader
follows each file's units, including nanosecond times with a peer that supports `time_ns`.

The default `parquet_batch_rows` is 4096. Smaller batches can reduce memory use for wide records. The writer
keeps an encoding batch and footer metadata, and waits for each chunk to reach the staged file before
accepting the next batch. The default `compress_codec` is `snappy`. Other choices are `none`, `gzip`,
`brotli`, `zstd` and `lz4_raw`.

## Write and rerun

A directory receives one new `part-<uuid>.<extension>` file per nonempty run. Use `filename_extension` to
set its suffix. A path ending in `.csv`, `.txt`, `.text`, `.json`, `.jsonl`, `.ndjson` `.arrows`,
`.arrowstream` or `.parquet` selects a single file and infers its format. Set `path_type` to `file` or
`directory` to override that choice. `file_format_type` overrides format inference and defaults to CSV for
other paths.

| `data_save_mode`         | File                                              | Directory                                                                               |
| ------------------------ | ------------------------------------------------- | --------------------------------------------------------------------------------------- |
| `APPEND_DATA`            | Stage a copy and append records.                  | Add a part file.                                                                        |
| `DROP_DATA`              | Replace the file, including with an empty result. | Replace all generated parts. Use a dedicated directory containing only generated parts. |
| `ERROR_WHEN_DATA_EXISTS` | Require an absent or empty file.                  | Require an absent or empty directory.                                                   |

Directories and text-based files default to `APPEND_DATA`. A single Arrow stream or Parquet file defaults to
`ERROR_WHEN_DATA_EXISTS`. Use `DROP_DATA` to refresh that file or a directory to append complete parts.

Use `schema_save_mode = "ERROR_WHEN_SCHEMA_NOT_EXIST"` to require an existing destination. The default
creates directories as needed. Set `create_empty_file_when_no_data = true` to produce an empty file for an
empty input.

Choose `sink_columns` to set the output fields and their order. For CSV or text,
`enable_header_write = true` writes a header and checks it when appending to an existing file. Set
`null_format` on both ends to a distinct token such as `"NULL"` to preserve nulls. CSV uses minimal quoting
by default and accepts `csv_string_quote_mode = "ALL"`. Choose CSV when values can include field or row
delimiters.

## Publishing a result

The writer reserves a private sibling directory named `.<destination>.seatunnel-stage`. It buffers rows,
flushes and syncs the data, and publishes after all writers prepare. An exact file is published in one
filesystem operation. Directory replacement moves individual part files. Earlier versions stay in staging
until all sinks commit, so a later sink failure can restore them. Use a local filesystem supporting hard
links and same-filesystem renames. Assign a distinct destination to each concurrent writer.

For recovery after a process interruption, first confirm the writer has stopped. Inspect the output
alongside the staging directory. Its `data` entry contains staged rows, and `original` or part files hold
prior versions when present. Move the staging directory aside before retrying. Use `DROP_DATA` for
repeatable full refreshes.
