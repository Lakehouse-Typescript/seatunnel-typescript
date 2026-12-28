import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { getHeapStatistics } from 'node:v8';
import { pipeline, runJob } from '../dist/index.js';

const count = 250_000;
const baseDir = await mkdtemp(join(tmpdir(), 'seatunnel-stress-'));
try {
  const limit = getHeapStatistics().heap_size_limit;
  assert.ok(limit <= 64 * 2 ** 20, 'Use npm run test:stress for a 64 MiB V8 heap');
  const start = performance.now();
  const records = pipeline(function* () {
    for (let id = 0; id < count; id++) yield { id, message: 'Order ' + id + ',\n東京' };
  });
  const written = await records.write(
    {
      plugin_name: 'LocalFile',
      path: 'orders.csv',
      enable_header_write: true,
    },
    { baseDir },
  );
  assert.equal(written.rowsWritten, count);
  const converted = await runJob(
    {
      source: {
        LocalFile: {
          path: 'orders.csv',
          csv_use_header_line: true,
          'schema.fields': { id: 'int', message: 'string' },
        },
      },
      transform: { Sql: { query: 'SELECT id, message FROM orders WHERE id % 2 = 0' } },
      sink: { LocalFile: { path: 'selected.jsonl' } },
    },
    { baseDir },
  );
  assert.equal(converted.rowsRead, count);
  assert.equal(converted.rowsWritten, count / 2);
  let next = 0;
  const checked = await runJob(
    {
      source: { LocalFile: { path: 'selected.jsonl' } },
      sink: { Check: {} },
    },
    {
      baseDir,
      plugins: {
        sinks: {
          Check: () => () => ({
            write({ id, message }) {
              assert.equal(id, next);
              assert.equal(message, 'Order ' + id + ',\n東京');
              next += 2;
            },
          }),
        },
      },
    },
  );
  assert.equal(checked.rowsWritten, count / 2);
  assert.equal(next, count);
  const parquetCount = 120_000;
  await pipeline(function* () {
    for (let id = 0; id < parquetCount; id++) yield { id, value: 'row ' + id };
  }).write(
    {
      plugin_name: 'LocalFile',
      path: 'rows.parquet',
      parquet_batch_rows: 1024,
      'schema.fields': { id: 'bigint', value: 'string' },
    },
    { baseDir },
  );
  let rowNumber = 0n;
  const projected = await runJob(
    {
      source: { LocalFile: { path: 'rows.parquet', read_columns: ['id'] } },
      sink: { Check: {} },
    },
    {
      baseDir,
      plugins: {
        sinks: {
          Check: () => () => ({
            write(row) {
              assert.deepEqual(row, { id: rowNumber++ });
            },
          }),
        },
      },
    },
  );
  assert.equal(projected.rowsRead, parquetCount);
  assert.equal(rowNumber, BigInt(parquetCount));
  const elapsed = ((performance.now() - start) / 1000).toFixed(2);
  console.log(
    'Verified ' +
      count +
      ' multiline CSV rows and ' +
      checked.rowsWritten +
      ' ordered JSON rows, plus ' +
      parquetCount +
      ' projected Parquet rows in ' +
      elapsed +
      's.',
  );
  console.log(
    'V8 heap limit including young generation: ' +
      Math.round(getHeapStatistics().heap_size_limit / 2 ** 20) +
      ' MiB.',
  );
} finally {
  await rm(baseDir, { recursive: true, force: true });
}
