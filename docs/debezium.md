# Stream Debezium changes

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

Use `debeziumChanges` to feed a SeaTunnel pipeline from a table topic. It accepts an array, an iterable or
an async iterable. Pass Debezium Connect source records, engine events, plain row envelopes, or Kafka
records with JSON values. JSON input can be text or UTF-8 bytes, with or without a Connect schema.

## Read a table topic

```ts
import { debeziumChanges, parseSchema, pipeline } from 'seatunnel-typescript';

const records = [
  {
    topic: 'shop.orders',
    key: { id: 9007199254740993n },
    value: {
      op: 'u',
      before: { id: 9007199254740993n, paid: false },
      after: { id: 9007199254740993n, paid: true },
      source: { lsn: 12345n },
    },
  },
];

const changes = debeziumChanges(records, {
  metadata: { op: 'operation', 'source.lsn': 'position' },
  schema: parseSchema({
    fields: { id: 'bigint', paid: 'boolean', operation: 'string', position: 'bigint' },
  }),
});

await pipeline(changes).write((row, { kind }) => {
  console.log(kind, row.id, row.paid, row.position);
});
// UPDATE_BEFORE 9007199254740993n false 12345n
// UPDATE_AFTER 9007199254740993n true 12345n
```

The optional `schema` projects and converts the image and metadata together. Include each metadata alias
once and choose distinct names for data and metadata. The default keeps every image field. For exact integer
keys, supply native `bigint` values or pass the original JSON text or bytes.

## Apply changes in order

| Debezium operation              | SeaTunnel changes                                                      |
| ------------------------------- | ---------------------------------------------------------------------- |
| Create `c` or snapshot read `r` | `INSERT` with the current image                                        |
| Update `u`                      | `UPDATE_BEFORE` when the prior image is available, then `UPDATE_AFTER` |
| Delete `d`                      | `DELETE` with the prior image, falling back to the record key          |
| Kafka tombstone                 | Skipped after the corresponding delete                                 |

For a keyed destination, use the [Jdbc sink](jdbc.md#change-events) with `primary_keys`. Include each key in
the output schema and keep non-key fields nullable for key-only delete records. A source key change emitted
as a delete, tombstone and create becomes a delete followed by an insert.

Use `metadata` to select `op`, `topic`, `ts_ms`, `ts_us`, `ts_ns`, or fields such as `source.snapshot`,
`source.change_id` and `transaction.id`. Missing metadata becomes null. Engine events use their native
source record. Keep schema changes and heartbeat topics on separate routes.

The adapter retains input order and repeated deliveries. It validates both images of an update before
emitting either one. A row error includes the input record number, counting from one. An array can be
replayed by running the same pipeline again. For a live feed, a consumer finishing early closes its
iterator.
