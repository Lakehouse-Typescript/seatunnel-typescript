import {
  Change,
  SeaTunnelError,
  airbyteRows,
  normalizeConfig,
  parseConfig,
  parseSchema,
  pipeline,
  planJob,
  runJob,
  type AirbyteRecord,
  type AirbyteRowOptions,
  type Consumer,
  type JobConfig,
  type JobPlan,
  type JobResult,
  type Pipeline,
  type PipelineSource,
  type Plugins,
  type Row,
  type RowKind,
  type RunOptions,
  type Schema,
  type Writer,
} from 'seatunnel-typescript';
import { SeaTunnelError as ExportedError } from 'seatunnel-typescript/errors';

interface Order {
  id: bigint;
  cents: number;
  paid: boolean;
}

const orders: PipelineSource<Order> = async function* ({ signal }) {
  signal.throwIfAborted();
  yield { id: 25n, cents: 1700, paid: true };
};

const receipts = pipeline(orders)
  .filter(async (order) => order.paid)
  .map(async ({ id, cents }, { rowNumber }) => ({
    reference: id.toString(),
    amount: cents / 100,
    rowNumber,
  }));

type Receipt = { reference: string; amount: number; rowNumber: number };
const typed: Pipeline<Receipt> = receipts;
const collect: Promise<Receipt[]> = typed.collect();
const consume: Consumer<Receipt> = (receipt, context) => {
  receipt.amount.toFixed(2);
  context.signal.throwIfAborted();
};
const report: Promise<JobResult> = receipts.write(consume);
const changes: Pipeline<Row> = pipeline([new Change({ id: 1 }, 'UPDATE_AFTER')]);

const writer: Writer = {
  async write(row, { kind }) {
    const event: RowKind = kind;
    void [row, event];
  },
  async prepare() {},
  async commit() {},
  async abort(_reason: unknown) {},
  async close() {},
};
const plugins: Plugins = {
  sources: {
    Orders: (options) =>
      async function* ({ signal }) {
        signal.throwIfAborted();
        yield new Change({ id: options.id });
      },
  },
  transforms: { Keep: () => (row, context) => (context.kind === 'DELETE' ? null : row) },
  sinks: { Receipts: () => () => writer },
};

const job: JobConfig = normalizeConfig(parseConfig('source { Orders {} } sink { Receipts {} }'));
const options: RunOptions = { plugins, signal: new AbortController().signal };
const plan: JobPlan = planJob(job, options);
const result: Promise<JobResult> = runJob(job, options);
const schema: Schema = parseSchema({ fields: { id: 'bigint' } });
const input: AsyncIterable<AirbyteRecord> = (async function* () {
  yield { stream: 'orders', emitted_at: 1, data: { id: '9223372036854775807' } };
})();
const airbyteOptions: AirbyteRowOptions = { schema };
const imported: Pipeline<Row> = pipeline(airbyteRows(input, airbyteOptions));
// @ts-expect-error Checkpoint envelopes belong to the Airbyte destination.
airbyteRows([{ type: 'STATE', state: {} }]);
void imported;
const record: Row = schema.convert(['123']);
const error: ExportedError = new SeaTunnelError('FILE', 'Input unavailable');
void [collect, report, changes, plan, result, record, error.code];

// @ts-expect-error A map step replaces the incoming row shape.
receipts.map((row) => ({ value: row.cents }));
// @ts-expect-error Filter predicates produce booleans.
receipts.filter((row) => row.amount);
// @ts-expect-error A mapping returns a row object.
receipts.map((row) => row.reference);
// @ts-expect-error A configured sink requires a plugin name.
receipts.write({ path: 'receipts.jsonl' });
// @ts-expect-error Change kinds use the four CDC event names.
new Change({ id: 1 }, 'UPSERT');
// @ts-expect-error Array elements are rows.
pipeline([1, 2, 3]);

const named = { source: { Memory: { rows: [{ id: 1 }] } }, sink: [{ plugin_name: 'Console' }] } as const;
planJob(named);
// @ts-expect-error Jobs require a sink.
planJob({ source: { Memory: { rows: [] } } });
// @ts-expect-error Each ordered plugin has a name.
runJob({ source: [{ rows: [] }], sink: { Console: {} } });
