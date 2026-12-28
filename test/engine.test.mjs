import assert from 'node:assert/strict';
import { mkdtemp, readFile, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import { Change, pipeline, planJob, runJob, SeaTunnelError } from '../dist/index.js';

const source = { Memory: { rows: [{ id: 1 }, { id: 2 }] } };
const sink = { Memory: {} };
const named = (name, plugin_input) => ({ plugin_name: 'Memory', name, plugin_input });

test('implicit chaining and explicit fan-out route to the requested datasets', async () => {
  const job = {
    env: { 'job.name': 'receipts' },
    source: {
      Memory: {
        rows: [
          { id: 1, item: 'hat' },
          { id: 2, item: 'box' },
        ],
        plugin_output: 'raw',
      },
    },
    transform: [
      { plugin_name: 'Sql', query: 'SELECT * FROM raw WHERE id > 1' },
      { plugin_name: 'FieldMapper', field_mapper: { item: 'product' }, plugin_output: 'mapped' },
    ],
    sink: [named('original', 'raw'), named('new', 'mapped'), named('both', ['raw', 'mapped'])],
  };
  const plan = planJob(job);
  assert.equal(plan.mode, 'BATCH');
  assert.equal(plan.stages[2].inputs[0], plan.stages[1].output);
  const result = await runJob(job);
  assert.equal(result.name, 'receipts');
  assert.equal(result.rowsRead, 2);
  assert.equal(result.rowsWritten, 6);
  assert.deepEqual(result.outputs.new, [{ product: 'box' }]);
  assert.deepEqual(result.outputs.original, job.source.Memory.rows);
  assert.equal(result.outputs.both.length, 3);
  assert.deepEqual(result.metrics['transform[0].Sql'], { received: 2, dropped: 1, emitted: 1 });
  assert.deepEqual(result.metrics['sink[2].Memory'], { received: 3, dropped: 0, emitted: 3 });
});

test('batch union runs readers once, in declaration order', async () => {
  const job = {
    source: [
      { plugin_name: 'Memory', rows: [{ a: 1 }, { a: 2 }], plugin_output: 'a' },
      { plugin_name: 'Memory', rows: [{ a: 3 }], plugin_output: 'b' },
    ],
    sink: [named('union', ['b', 'a'])],
  };
  assert.deepEqual((await runJob(job)).outputs.union, [{ a: 1 }, { a: 2 }, { a: 3 }]);
});

test('source change events and mutable fields stay independent across branches', async () => {
  const seen = [];
  const plugins = {
    sources: {
      Events: () =>
        function* () {
          yield new Change({ id: 7, info: { value: 2 } }, 'DELETE');
        },
    },
    transforms: {
      Edit: () => async (row, ctx) => {
        row.info.value = 0;
        ctx.kind = 'INSERT';
        return row;
      },
    },
    sinks: {
      Log: () => () => ({
        write(row, ctx) {
          seen.push([row.info.value, ctx.kind, ctx.rowNumber, ctx.source]);
        },
      }),
    },
  };
  await runJob(
    {
      source: { Events: { plugin_output: 'events' } },
      transform: { Edit: { plugin_output: 'edited' } },
      sink: [
        { plugin_name: 'Log', plugin_input: 'edited' },
        { plugin_name: 'Log', plugin_input: 'events' },
      ],
    },
    { plugins },
  );
  assert.deepEqual(seen, [
    [0, 'INSERT', 1, 'events'],
    [2, 'DELETE', 1, 'events'],
  ]);
});

test('planning is free of connector I/O and catches broken graphs early', async () => {
  let calls = 0;
  const options = {
    plugins: {
      sinks: {
        Custom: () => () => {
          calls++;
          return { write() {} };
        },
      },
    },
  };
  const base = { source, sink: { Custom: {} } };
  assert.equal(planJob(base, options).stages.length, 2);
  for (const job of [
    { ...base, env: { parallelism: 0 } },
    { ...base, env: { 'job.mode': 'ETL' } },
    { ...base, env: { 'unknown-setting': true } },
    { ...base, source: { Missing: {} } },
    { ...base, source: { constructor: {} } },
    { ...base, transform: { Filter: {} } },
    {
      ...base,
      source: [
        { plugin_name: 'Memory', rows: [], plugin_output: 'ds' },
        { plugin_name: 'Memory', rows: [], plugin_output: 'ds' },
      ],
    },
    {
      ...base,
      source: [
        { plugin_name: 'Memory', rows: [], plugin_output: 'a' },
        { plugin_name: 'Memory', rows: [], plugin_output: 'b' },
      ],
    },
    { ...base, transform: { Sql: { plugin_input: 'later', query: 'SELECT * FROM later' } } },
    { ...base, sink: { Custom: { plugin_input: ['x', 'x'] } } },
    { ...base, sink: [{ plugin_name: 'Memory' }, { plugin_name: 'Memory' }] },
    {
      ...base,
      sink: [
        { plugin_name: 'LocalFile', path: 'out.csv' },
        { plugin_name: 'LocalFile', path: './out.csv' },
      ],
    },
    { ...base, sink: { Console: { 'log.print.data': 'maybe' } } },
  ])
    await assert.rejects(runJob(job, options), { code: 'CONFIG' });
  assert.equal(calls, 0);
  await assert.rejects(runJob(base, { plugins: { sources: { memory: () => () => [] } } }), /Conflicting/);
  await runJob(base, options);
  assert.equal(calls, 1);
});

test('lifecycle hooks prepare all, commit in order, abort and close in reverse order', async () => {
  for (const fail of ['', 'open', 'write', 'prepare', 'commit']) {
    const events = [];
    const plugins = {
      sinks: {
        Tx: ({ id }) => {
          function point(phase) {
            events.push(phase + id);
            if (id === 2 && phase === fail) throw new Error('deliberate failure');
          }
          return () => {
            point('open');
            return {
              write() {
                point('write');
              },
              prepare() {
                point('prepare');
              },
              commit() {
                point('commit');
              },
              abort() {
                point('abort');
              },
              close() {
                point('close');
              },
            };
          };
        },
      },
    };
    const job = {
      source: { Memory: { rows: [{}] } },
      sink: [1, 2].map((id) => ({ plugin_name: 'Tx', id })),
    };
    const output = runJob(job, { plugins });
    if (fail) await assert.rejects(output, /deliberate failure/);
    else await output;
    const phases = ['open', 'write', 'prepare', 'commit'];
    const count = fail ? phases.indexOf(fail) + 1 : phases.length;
    assert.deepEqual(events, [
      ...phases.slice(0, count).flatMap((phase) => [phase + '1', phase + '2']),
      ...(fail ? (fail === 'open' ? ['abort1'] : ['abort2', 'abort1']) : []),
      ...(fail === 'open' ? ['close1'] : ['close2', 'close1']),
    ]);
  }
});

test('failed cleanup surfaces the primary error and every cleanup error', async () => {
  const plugins = {
    sinks: {
      Tx: () => () => ({
        write() {
          throw new Error('primary');
        },
        abort() {
          throw new Error('rollback failed');
        },
        close() {
          throw new Error('close failed');
        },
      }),
    },
  };
  await assert.rejects(runJob({ source, sink: { Tx: {} } }, { plugins }), (error) => {
    assert.equal(error.code, 'CLEANUP');
    assert.match(error.message, /primary/);
    assert.equal(error.cause.errors.length, 3);
    return true;
  });
});

test('committed files roll back on a later writer failure, and a clean retry is repeatable', async (t) => {
  const baseDir = await mkdtemp(join(tmpdir(), 'seatunnel-run-'));
  t.after(() => rm(baseDir, { recursive: true, force: true }));
  const output = join(baseDir, 'out.jsonl');
  await writeFile(output, 'previous\n');
  const file = { plugin_name: 'LocalFile', path: 'out.jsonl', data_save_mode: 'DROP_DATA' };
  const plugins = {
    sinks: {
      Fail: () => () => ({
        write() {},
        commit() {
          throw new Error('commit rejected');
        },
      }),
    },
  };
  await assert.rejects(
    runJob({ source, sink: [file, { plugin_name: 'Fail' }] }, { baseDir, plugins }),
    /commit rejected/,
  );
  assert.equal(await readFile(output, 'utf8'), 'previous\n');
  assert.deepEqual(await readdir(baseDir), ['out.jsonl']);
  for (let n = 0; n < 2; n++) {
    await runJob({ source, sink: [file] }, { baseDir });
    assert.equal(await readFile(output, 'utf8'), '{"id":1}\n{"id":2}\n');
  }
  await writeFile(join(baseDir, 'bad.jsonl'), '{"id":3}\nmalformed\n');
  await assert.rejects(
    runJob({ source: { LocalFile: { path: 'bad.jsonl' } }, sink: [file] }, { baseDir }),
    { code: 'FILE' },
  );
  assert.equal(await readFile(output, 'utf8'), '{"id":1}\n{"id":2}\n');
});

test(
  'streaming fan-in makes progress across readers with serialized backpressure',
  { timeout: 3000 },
  async () => {
    let release;
    const ready = new Promise((resolve) => {
      release = resolve;
    });
    let active = 0;
    const received = [];
    const plugins = {
      sources: {
        Wait: () =>
          async function* () {
            await ready;
            yield { i: 1 };
          },
        Send: () =>
          async function* () {
            yield { i: 2 };
            release();
            yield { i: 3 };
          },
      },
      sinks: {
        Slow: () => () => ({
          async write({ i }) {
            assert.equal(++active, 1);
            await delay(2);
            received.push(i);
            active--;
          },
        }),
      },
    };
    const result = await runJob(
      {
        env: { 'job.mode': 'STREAMING' },
        source: { Wait: { plugin_output: 'a' }, Send: { plugin_output: 'b' } },
        sink: { Slow: { plugin_input: ['a', 'b'] } },
      },
      { plugins },
    );
    assert.equal(result.rowsWritten, 3);
    assert.equal(received[0], 2);
    assert.deepEqual(received.sort(), [1, 2, 3]);
  },
);

test('an error cancels peer readers before writers close', { timeout: 3000 }, async () => {
  const phases = [];
  const plugins = {
    sources: {
      Live: () =>
        async function* ({ signal }) {
          try {
            await delay(10000, null, { signal });
            yield {};
          } finally {
            phases.push('reader');
          }
        },
      Broken: () =>
        async function* () {
          yield {};
          throw new Error('reader failed');
        },
    },
    sinks: {
      Out: () => () => ({
        write() {},
        abort() {
          phases.push('abort');
        },
        close() {
          phases.push('close');
        },
      }),
    },
  };
  await assert.rejects(
    runJob(
      {
        env: { 'job.mode': 'STREAMING' },
        source: { Live: { plugin_output: 'live' }, Broken: { plugin_output: 'broken' } },
        sink: { Out: { plugin_input: ['live', 'broken'] } },
      },
      { plugins },
    ),
    /reader failed/,
  );
  assert.deepEqual(phases, ['reader', 'abort', 'close']);
});

test('cancellation stops readers and discards staged output', async () => {
  const controller = new AbortController();
  const seen = [];
  let closed = false;
  const feed = pipeline(async function* () {
    try {
      for (let i = 0; i < 10; i++) yield { i };
    } finally {
      closed = true;
    }
  });
  await assert.rejects(
    feed.write(
      ({ i }) => {
        seen.push(i);
        controller.abort();
      },
      { signal: controller.signal },
    ),
    { code: 'CANCELLED' },
  );
  assert.deepEqual(seen, [0]);
  assert.equal(closed, true);
  await assert.rejects(runJob({ source, sink }, { signal: AbortSignal.abort() }), { code: 'CANCELLED' });
});

test('the typed pipeline uses the same engine and supports reusable branches', async () => {
  const rows = pipeline([{ x: 1 }, { x: 2 }, { x: 3 }]);
  const selected = rows.filter(async ({ x }) => x % 2 === 1);
  assert.deepEqual(
    await selected.map(({ x }, ctx) => ({ square: x * x, index: ctx.rowNumber })).collect(),
    [
      { square: 1, index: 1 },
      { square: 9, index: 3 },
    ],
  );
  assert.equal((await rows.collect()).length, 3);
  const lines = [];
  await selected.write(
    { plugin_name: 'Console' },
    {
      print: (line) => {
        lines.push(line);
      },
    },
  );
  assert.deepEqual(lines, ['{"x":1}', '{"x":3}']);
  const err = await rows
    .map(() => {
      throw new Error('broken');
    })
    .collect()
    .catch((err) => err);
  assert.ok(err instanceof SeaTunnelError);
  assert.match(err.message, /PipelineStep0.*row 1.*broken/);
});

test('ordinary data field names remain usable as output names and row kinds', async () => {
  const report = await runJob({
    source: { Memory: { rows: [{ kind: 'DELETE', row: { x: 1 } }] } },
    sink: { Memory: { name: '__proto__' } },
  });
  assert.deepEqual(report.outputs.__proto__, [{ kind: 'DELETE', row: { x: 1 } }]);
});

test(
  'a failed write signals cancellation before awaiting iterator cleanup',
  { timeout: 1500 },
  async () => {
    for (const mode of ['BATCH', 'STREAMING']) {
      let closed = false;
      const plugins = {
        sources: {
          Wait: () =>
            async function* ({ signal }) {
              try {
                yield { x: 1 };
              } finally {
                if (!signal.aborted)
                  await new Promise((resolve) => signal.addEventListener('abort', resolve, { once: true }));
                closed = true;
              }
            },
        },
        sinks: {
          Reject: () => () => ({
            write() {
              throw new Error('write refused');
            },
          }),
        },
      };
      await assert.rejects(
        runJob({ env: { 'job.mode': mode }, source: { Wait: {} }, sink: { Reject: {} } }, { plugins }),
        /write refused/,
      );
      assert.ok(closed);
    }
  },
);

test('cancellation while committing the final sink triggers rollback', async () => {
  const controller = new AbortController();
  let aborted = false;
  const plugins = {
    sinks: {
      Final: () => () => ({
        write() {},
        commit() {
          controller.abort();
        },
        abort() {
          aborted = true;
        },
      }),
    },
  };
  await assert.rejects(runJob({ source, sink: { Final: {} } }, { plugins, signal: controller.signal }), {
    code: 'CANCELLED',
  });
  assert.ok(aborted);
});

test('Memory inputs and change metadata are isolated on each run', async () => {
  const records = [{ data: { n: 1 } }];
  const plugins = {
    transforms: {
      Mutate: () => (row) => {
        row.data.n++;
        return row;
      },
    },
  };
  const job = {
    source: { Memory: { rows: records, schema: { fields: { data: 'json' } } } },
    transform: { Mutate: {} },
    sink,
  };
  for (let n = 0; n < 2; n++)
    assert.deepEqual((await runJob(job, { plugins })).outputs.result, [{ data: { n: 2 } }]);
  assert.equal(records[0].data.n, 1);
  assert.deepEqual(
    await pipeline([new Change({ id: 4 }, 'DELETE')])
      .map((row, { kind }) => ({ ...row, kind }))
      .collect(),
    [{ id: 4, kind: 'DELETE' }],
  );
});

test('declared field references are validated for empty inputs before readers or writers open', () => {
  const declared = { Memory: { schema: { fields: { id: 'bigint', name: 'string' } }, rows: [] } };
  for (const transform of [
    { FieldMapper: { field_mapper: { typo: 'label' } } },
    { Copy: { fields: { label: 'typo' } } },
    { Filter: { exclude_fields: ['typo'] } },
    { Replace: { replace_field: 'typo', pattern: ' ', replacement: '_' } },
    { JsonPath: { columns: [{ src_field: 'typo', dest_field: 'nested', path: '$.id' }] } },
    { Split: { split_field: 'typo', separator: ' ', output_fields: ['first', 'last'] } },
    { DataValidator: { field_rules: [{ field_name: 'typo', rule_type: 'NOT_NULL' }] } },
    { Sql: { query: 'SELECT id FROM orders WHERE typo > 0' } },
    { Filter: { include_fields: ['name'] }, Sql: { query: 'SELECT id FROM orders' } },
  ])
    assert.throws(() => planJob({ source: declared, transform, sink }), { code: 'CONFIG' });
  assert.throws(
    () =>
      planJob({ source: declared, sink: { LocalFile: { path: 'unused.csv', sink_columns: ['typo'] } } }),
    /typo/,
  );
  assert.doesNotThrow(() =>
    planJob({
      source: declared,
      transform: {
        FieldMapper: { field_mapper: { name: 'label' } },
        Sql: { query: 'SELECT label FROM orders' },
      },
      sink,
    }),
  );
});

test('jobs combine file projection, JSON extraction, validation, renaming and typed SQL', async (t) => {
  const baseDir = await mkdtemp(join(tmpdir(), 'seatunnel-combined-'));
  t.after(() => rm(baseDir, { recursive: true, force: true }));
  await writeFile(
    join(baseDir, 'orders.jsonl'),
    JSON.stringify({
      unused: 0,
      customer: 'Ada/Lee',
      payload: { order: { id: '9007199254740993', amount: '19.90' } },
    }) + '\n',
  );
  const spec = {
    source: {
      LocalFile: {
        path: 'orders.jsonl',
        parse_partition_from_path: false,
        'schema.fields': { unused: 'int', customer: 'string', payload: 'json' },
        read_columns: ['customer', 'payload'],
      },
    },
    transform: {
      JsonPath: {
        columns: [
          {
            src_field: 'payload',
            path: ['$.order.id', '$.order.amount'],
            dest_field: ['id', 'amount'],
            dest_type: ['bigint', 'decimal(10,2)'],
          },
        ],
      },
      Replace: { replace_field: 'customer', pattern: '/', replacement: ' ' },
      Split: { split_field: 'customer', separator: ' ', output_fields: ['given', 'family'] },
      RegexExtract: { source_field: 'given', regex_pattern: '^(.).*$', output_fields: ['initial'] },
      DataValidator: { field_rules: [{ field_name: 'amount', rule_type: 'RANGE', min_value: 1 }] },
      Sql: { query: 'SELECT id, initial, family, amount * 2 AS due FROM rows' },
    },
    sink,
  };
  assert.deepEqual((await runJob(spec, { baseDir })).outputs.result, [
    { id: 9007199254740993n, initial: 'A', family: 'Lee', due: '39.80' },
  ]);
  spec.transform.Sql.query = 'SELECT unused FROM rows';
  assert.throws(() => planJob(spec), /unused/);
});
