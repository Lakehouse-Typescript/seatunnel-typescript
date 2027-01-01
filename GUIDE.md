# Run a pipeline

[Project overview](README.md) · [Quick start](README.md#quick-start) · [CLI](README.md#command-line) · [Features](FEATURES.md)

[Configure a graph](#configure-a-graph) · [Choose how to run](#choose-how-to-run) · [Declare types](#declare-types) · [Resume an incremental job](#resume-an-incremental-job) · [Extend the runner](#extend-the-runner)

## Configure a graph

A job has an optional `env`, one or more sources, optional transforms and one or more sinks. The parser
keeps repeated HOCON plugins in order. For a generated job, use the equivalent ordered arrays in
[JSON](docs/config.md).

A source or transform names its dataset with `plugin_output`. A transform or sink chooses upstream datasets
with `plugin_input`. Omit the input for a linear pipeline. The runner connects it to the most recent source
or transform. Each sink on the same branch receives its own copy. A list of inputs merges records from all
the listed datasets.

This job keeps an original order and a compact receipt in separate outputs.

```ts
import { runJob } from 'seatunnel-typescript';

const result = await runJob({
  env: { 'job.name': 'Receipts' },
  source: { Memory: { plugin_output: 'orders', rows: [{ id: 1, cents: 500, region: 'EU' }] } },
  transform: {
    Filter: { plugin_input: 'orders', plugin_output: 'receipts', include_fields: ['id', 'cents'] },
  },
  sink: [
    { plugin_name: 'Memory', name: 'audit', plugin_input: 'orders' },
    { plugin_name: 'Memory', name: 'published', plugin_input: 'receipts' },
  ],
});

console.log(result.outputs.published); // [{ id: 1, cents: 500 }]
console.log(result.rowsRead, result.rowsWritten); // 1 2
```

Use `planJob(config, options)` to check the wiring, connector options and SQL syntax. Declare each input
before its consumers, choose unique output names and connect every dataset to a sink. The returned plan
lists stage identifiers and connections. Readers and writers open when you call `runJob`. Schema conversion
and dynamic field lookups also check incoming values at runtime.

## Choose how to run

- `job.mode = BATCH` is the default. It processes sources in declaration order.
- `job.mode = STREAMING` runs concurrent readers and serializes delivery. Each reader waits for its row to
  reach every downstream sink before sending the next one. Built-in sources finish after reading their
  records. Supply an async iterable for live events.
- `parallelism` defaults to one. The local runner uses it to set the number of logical FakeSource readers.
  File, HTTP and database readers each scan their input once. All execution stays in the Node.js process.
- Pass `{ baseDir, signal }` to `runJob` for relative file paths and cancellation. The library defaults to
  the working directory. The CLI uses the config directory, or the working directory for standard input.

The report counts source rows read, replayed rows, sink deliveries, completed checkpoints and elapsed
milliseconds. `metrics` holds each stage's received, emitted and dropped counts. A row sent to two sinks
counts as two deliveries. The `Memory` sink collects its output under `result.outputs.result` by default.
Choose a unique `name` for each additional Memory sink. For bounded memory use a file, database or streaming
consumer. Console writes JSON Lines by default. Set `log.print.data = false` for a counting sink.

## Declare types

Use `schema.fields` for a named type map or `schema.columns` for per-column defaults and nullability.
`parseSchema` also accepts these forms directly. Missing fields receive their default value, or null for
nullable fields. Explicit null stays null. Set `nullable = false` to require a value. Positional rows follow
schema order.

| SeaTunnel type                                  | Value in TypeScript                                                           |
| ----------------------------------------------- | ----------------------------------------------------------------------------- |
| `tinyint`, `smallint`, `int`, `float`, `double` | Finite number, with signed integer bounds or floating-point precision applied |
| `bigint`                                        | Signed 64-bit `bigint`                                                        |
| `decimal(p,s)`                                  | Fixed-scale string with up to 38 digits                                       |
| `date`, `time`, `timestamp`, `timestamp_tz`     | ISO-style string, including an offset for `timestamp_tz`                      |
| `string`, `boolean`, `null`, `bytes`            | String, boolean, null or `Uint8Array`                                         |
| `array<T>`, `map<K,V>`, nested field maps       | Arrays and objects with recursive conversion                                  |

Use quoted strings for decimal input. Supply bytes as base64 or a byte array. `parseJson` and
`stringifyJson` preserve large integer literals as JSON numbers. Applications that consume these numbers
should also use a lossless parser.

### Generate test data

`FakeSource` takes a schema and either explicit `rows` or a generated `row.num` per reader (default five).
Explicit rows use `fields` in schema order and an optional `kind`. The default kind is `INSERT`. Use the
[change transforms](docs/transforms.md#preserve-change-events) for updates and deletes.

For repeatable data, set `seed`, `string.length`, `bytes.length`, `array.size` or `map.size`. Numeric types
accept `<type>.min` and `<type>.max`. Numeric and string fields can draw from a list with
`<type>.fake.mode = template` and `<type>.template`. For consecutive IDs, set
`auto.increment.enabled = true`, `auto.increment.start` and `schema.primaryKey.columnNames`.

## Resume an incremental job

For a consistent local checkpoint, use one ordered, replayable source, stateless transforms and a
transactional sink. SQLite stores the position, a digest of the input prefix and the changes in the same
transaction. Use a distinct `job.name` for each input and destination pair.

```hocon
env {
  job.name = "order-import"
  job.mode = STREAMING
  checkpoint.rows = 1000
  checkpoint.interval = 30000
}
source {
  LocalFile {
    path = "orders.jsonl"
    schema.fields { id = bigint, cents = int }
  }
}
sink {
  Jdbc {
    url = "jdbc:sqlite:shop.db"
    table = orders
    primary_keys = [id]
  }
}
```

Append records to the end of the input and run the same job again. On startup the reader scans and verifies
the saved prefix, then sends only new rows downstream. A changed prefix, shorter input or changed job
signature produces a `CHECKPOINT` error. Keep the output table and checkpoint metadata together. Replaying a
long prefix takes time proportional to the rows already processed and uses constant memory.

The typed checkpoint format tracks value types in source rows and plugin settings. Keep the same input field
order across restarts. When upgrading from the earlier JSON format, replay into a fresh destination under a
new job name. See [SQLite recovery and upgrades](docs/jdbc.md#upgrade-a-checkpointed-job).

The engine checks the elapsed interval in milliseconds after each input row. The local `checkpoint.rows`
option adds a row-count threshold. Either threshold and the end of input publish pending progress. A failure
rolls back the active interval. For a single transaction over a full refresh, omit both options.

## Extend the runner

Register factories in `plugins.sources`, `plugins.transforms` and `plugins.sinks`. Factories validate
options during planning. Put I/O in the returned reader or writer. This source and transform run inside the
same engine as configured connectors.

```ts
import { Change, runJob, type Plugins } from 'seatunnel-typescript';

const plugins: Plugins = {
  sources: {
    Updates: () =>
      async function* ({ signal }) {
        signal.throwIfAborted();
        yield new Change({ id: 1, stock: 4 }, 'UPDATE_AFTER');
      },
  },
  transforms: {
    Ready: () => (row, context) => (context.kind === 'UPDATE_AFTER' ? row : null),
  },
};

const result = await runJob(
  { source: { Updates: {} }, transform: { Ready: {} }, sink: { Memory: {} } },
  { plugins },
);
console.log(result.outputs.result); // [{ id: 1, stock: 4 }]
```

A source yields row objects or `Change` events. Each transform receives the row and a context with the
stage, source name, row number, row kind and abort signal. Returning null drops that row. Each writer
implements `write` and can implement `prepare`, `commit`, `abort` and `close`. The runner prepares all
writers, commits the SQLite writer last, and closes in reverse order. On error it asks writers to undo
their work, including any completed file publications. Console messages and other immediate side effects
remain visible. Use a writer's `restore` and `checkpoint` hooks for custom transactional recovery.

Pass the abort signal through blocking calls. The engine waits for readers to finish cleanup before closing
writers. Catch `SeaTunnelError` and inspect `code` for the category and `cause` for the original
error.
