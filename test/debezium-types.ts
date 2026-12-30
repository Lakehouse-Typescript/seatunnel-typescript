import {
  type Change,
  type DebeziumOptions,
  type Pipeline,
  type Row,
  debeziumChanges,
  parseSchema,
  pipeline,
} from 'seatunnel-typescript';

const options: DebeziumOptions = {
  schema: parseSchema({ fields: { id: 'bigint', position: 'bigint' } }),
  metadata: { 'source.lsn': 'position' },
};
const input = [{ topic: 'stock.inventory', key: null, value: { op: 'r', after: { id: 1n } } }];
const sync: Iterable<Change> = debeziumChanges(input, options);
const stream: AsyncIterable<Change> = debeziumChanges(
  (async function* () {
    yield* input;
  })(),
  options,
);
const job: Pipeline<Row> = pipeline(stream);
void [sync, job];
// @ts-expect-error Metadata fields use Debezium names.
debeziumChanges(input, { metadata: { unknown: 'op' } });
