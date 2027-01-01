# Stream Airbyte records into SQLite

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

Use `checkpointDestination` from `airbyte-typescript` with `airbyteRows` to run a pipeline for each interval
of records. Airbyte reads at the pace of the sink and saves its cursor after SQLite commits.

Put these two lines in `orders.jsonl`. Strings carry the full precision of large IDs and decimal amounts.

```jsonl
{"id":"9223372036854775807","amount":"10000000000000000.01","paid":true}
{"id":"2","amount":"12.00","paid":false}
```

```ts
import { checkpointDestination, FileStateStore, JsonlFileSource, runLocalSync } from 'airbyte-typescript';
import { airbyteRows, parseSchema, pipeline } from 'seatunnel-typescript';

const source = new JsonlFileSource();
const sourceConfig = { path: 'orders.jsonl', stream_name: 'orders', checkpoint_interval: 100 };
const [stream] = (await source.discover(sourceConfig)).streams;
if (!stream) throw new Error('Expected the orders stream');
const schema = parseSchema({
  fields: { id: 'bigint', amount: 'decimal(38,2)', paid: 'boolean', origin: 'string' },
});
const destination = checkpointDestination((records, signal) =>
  pipeline(airbyteRows(records, { schema, metadata: { stream: 'origin' } }))
    .filter((order) => order.paid === true)
    .write(
      {
        plugin_name: 'Jdbc',
        url: 'jdbc:sqlite:shop.db',
        table: 'paid_orders',
        primary_keys: ['origin', 'id'],
      },
      { signal },
    ),
);

await runLocalSync({
  source,
  sourceConfig,
  destination,
  destinationConfig: {},
  catalog: { streams: [{ stream, sync_mode: 'incremental', destination_sync_mode: 'append' }] },
  stateStore: new FileStateStore('orders.state.jsonl'),
});
```

The table contains one paid order. Append more lines and run the same job again to continue. SQLite upserts
by the configured keys, so replay after a commit and before the cursor save updates the same rows. Keep the
input, output database and state file at separate paths.

## Row and commit semantics

- `airbyteRows` accepts record payloads from the callback. Airbyte handles protocol messages and
  checkpoints. Use `metadata` to add `stream`, `namespace` or `emitted_at` under fresh column names. A
  missing namespace becomes `null`. The optional [schema](../GUIDE.md#declare-types) converts the combined
  row.
- An interval can contain several streams. Use a stable key that includes the stream and tenant when IDs
  overlap. Each stream cursor advances independently. A stream can replay rows committed while another
  stream advanced.
- The pipeline commits the final records at end of input. Empty checkpoints advance the cursor directly. A
  failed pipeline leaves the last saved cursor in place. Pass the supplied signal to `.write()` to roll back
  a cancelled interval.
- Choose a sink that retains earlier intervals, such as [SQLite with upsert](jdbc.md#change-events). The
  example counts Airbyte input records before the paid-order filter.
