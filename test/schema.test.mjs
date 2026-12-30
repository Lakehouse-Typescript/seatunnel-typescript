import assert from 'node:assert/strict';
import test from 'node:test';
import { parseJson, parseSchema, planJob, runJob, stringifyJson } from '../dist/index.js';

const sink = { Memory: {} };
const convert = (type, value) => parseSchema({ fields: { v: type } }).convert([value]).v;

test('integer widths reject overflow and preserve signed 64-bit endpoints', () => {
  for (const [type, n] of [
    ['tinyint', 128],
    ['smallint', 32768],
    ['int', 2147483648],
  ]) {
    assert.equal(convert(type, String(-n)), -n);
    assert.equal(convert(type, n - 1), n - 1);
    for (const x of [-n - 1, n, '1.1', '1e3', '', true])
      assert.throws(() => convert(type, x), { code: 'ROW' });
  }
  assert.equal(convert('long', '9223372036854775807'), 9223372036854775807n);
  assert.equal(convert('bigint', -9223372036854775808n), -9223372036854775808n);
  for (const x of [9223372036854775808n, -9223372036854775809n, 2 ** 53])
    assert.throws(() => convert('bigint', x), { code: 'ROW' });
  const token = '{"ids":[9007199254740993,-9223372036854775808]}';
  assert.equal(stringifyJson(parseJson(token)), token);
  assert.throws(() => parseJson('1e9999'), /Non-finite/);
  assert.throws(() => stringifyJson({ n: Infinity }), /Non-finite/);
});

test('JSON checks decoded field names within each object', () => {
  for (const token of [
    '{"id":1,"id":2}',
    '{"":1,"":2}',
    '{"items":[{"id":1,"\\u0069d":2}]}',
    '{"items":[{"a":{"id":1},"a":{}}]}',
    '{"__proto__":1,"__proto__":2}',
    '{"😀":1,"\\ud83d\\ude00":2}',
  ]) {
    assert.throws(() => parseJson(token), { code: 'ROW', message: 'Duplicate JSON field' });
  }
  const value = {
    '': 'a:b,"quoted"\\',
    'a:"b': [{ id: 1 }, { id: 9007199254740993n, nested: { id: null } }],
    ['__proto__']: ['":,', {}, [], true],
  };
  assert.deepEqual(parseJson(stringifyJson(value)), value);
  assert.deepEqual(parseJson('[{"x":1},{"\\u0078":2}]'), [{ x: 1 }, { x: 2 }]);
  assert.equal(parseJson('"a:b,c"'), 'a:b,c');
  assert.throws(() => parseJson('{"id":1,}'), SyntaxError);
});

test('decimal scale, booleans, bytes, numbers and timestamps are strict', () => {
  assert.equal(
    convert('DECIMAL(38, 8)', '123456789012345678901234567890.12345678'),
    '123456789012345678901234567890.12345678',
  );
  assert.equal(convert('decimal(3,3)', '0.1'), '0.100');
  assert.equal(convert('decimal(3,0)', '100'), '100');
  assert.equal(convert('double', '-1.25e2'), -125);
  assert.equal(convert('float', 0.1), Math.fround(0.1));
  assert.equal(convert('boolean', 'TRUE'), true);
  assert.equal(convert('boolean', '0'), false);
  assert.deepEqual(convert('bytes', 'YWI='), new Uint8Array([97, 98]));
  assert.equal(stringifyJson({ v: convert('bytes', 'YWI=') }), '{"v":"YWI="}');
  assert.equal(convert('date', '2024-02-29'), '2024-02-29');
  assert.equal(convert('time', '23:59:59.111'), '23:59:59.111');
  assert.equal(convert('timestamp', '2024-02-29 23:59:59'), '2024-02-29T23:59:59');
  assert.equal(convert('timestamp_tz', '2024-02-29T10:11:12+01:00'), '2024-02-29T10:11:12+01:00');
  for (const [type, x] of [
    ['decimal(3,2)', '10'],
    ['decimal(3,2)', '0.001'],
    ['date', '2023-02-29'],
    ['float', '1e400'],
    ['boolean', 'truth'],
    ['bytes', '@@'],
    ['null', 'not null'],
    ['time', '24:00:00'],
    ['timestamp', '2024-01-01X12:30:00'],
    ['timestamp_tz', '2024-01-01 12:30:00'],
  ])
    assert.throws(() => convert(type, x), { code: 'ROW' });
});

test('nested rows, arrays and typed maps convert recursively with named errors', () => {
  const schema = parseSchema({
    fields: {
      user: { id: 'long', name: 'string' },
      items: 'array<row<sku string, prices map<string,decimal(6,2)>>>',
      labels: 'map<int, { x = array<int>, y = boolean }>',
    },
  });
  assert.deepEqual(
    schema.convert({
      user: { id: '4', name: 'Marta' },
      items: '[{"sku":"book","prices":{"USD":"8.5"}}]',
      labels: { '02': { x: ['1', 2], y: 'true' } },
    }),
    {
      user: { id: 4n, name: 'Marta' },
      items: [{ sku: 'book', prices: { USD: '8.50' } }],
      labels: { 2: { x: [1, 2], y: true } },
    },
  );
  assert.throws(() => schema.convert({ user: { id: 'x' } }), /user.*id/);
  assert.throws(() => convert('map<int,int>', { 1: 1, '01': 2 }), /duplicate map key/);
  for (const [type, bad] of [
    ['map<string, int>', []],
    ['array<int>', {}],
    [{ x: 'boolean' }, 1],
  ])
    assert.throws(() => convert(type, bad), { code: 'ROW' });
});

test('schema columns distinguish a missing value, explicit null and a required field', () => {
  const schema = parseSchema({
    columns: [
      { name: 'id', type: 'int', nullable: false },
      { name: 'zip', type: 'string', defaultValue: '00000' },
      { name: 'tags', type: 'array<int>', defaultValue: [] },
    ],
    primaryKey: { columnNames: ['id'] },
  });
  assert.deepEqual(schema.names, ['id', 'zip', 'tags']);
  assert.deepEqual(schema.convert({ id: '1' }), { id: 1, zip: '00000', tags: [] });
  const row = schema.convert({ id: 2, zip: null });
  row.tags.push(1);
  assert.equal(row.zip, null);
  assert.deepEqual(schema.convert({ id: 3 }).tags, []);
  assert.throws(() => schema.convert({}), /id.*Required/);
  assert.throws(() => schema.convert([1]), /Expected 3/);
  assert.throws(() => schema.convert(null), /Expected a row/);
  assert.equal(convert('json', '{"n":9007199254740993}').n, 9007199254740993n);
});

test('schema validation rejects unsupported and ambiguous definitions', () => {
  for (const input of [
    null,
    {},
    { fields: {}, columns: [] },
    { fields: {} },
    { columns: [{}] },
    { fields: { id: 'int' }, primaryKey: { columnNames: ['missing'] } },
    {
      columns: [
        { name: 'a', type: 'string' },
        { name: 'a', type: 'int' },
      ],
    },
    { columns: [{ name: 'a', type: 'int', nullable: 'false' }] },
    { columns: [{ name: 'a', type: 'int', defaultValue: 'x' }] },
    ...[
      'clob',
      'decimal(39,2)',
      'decimal(1,2)',
      'array<map<string,int>',
      'map<array<int>,int>',
      'row<key>',
    ].map((type) => ({ fields: { v: type } })),
  ])
    assert.throws(() => parseSchema(input), { code: 'CONFIG' });
});

test('FakeSource emits repeatable typed rows per reader with templates, maps and generated keys', async () => {
  const job = {
    env: { parallelism: 2 },
    source: {
      FakeSource: {
        'row.num': '3',
        seed: 49,
        'array.size': 2,
        'string.length': 3,
        'map.size': 3,
        'auto.increment.enabled': true,
        'auto.increment.start': 1000,
        'int.fake.mode': 'template',
        'int.template': [25, 26],
        schema: {
          fields: {
            id: 'bigint',
            label: 'string',
            qty: 'int',
            prices: 'array<decimal(6,2)>',
            data: 'bytes',
            active: 'boolean',
            metadata: { description: 'string' },
            nested: 'map<string,array<int>>',
            decimalKeys: 'map<decimal(2,2),float>',
            dates: 'map<date,string>',
            bit: 'map<boolean,int>',
            times: 'map<timestamp,double>',
            created: 'timestamp_tz',
            calendar: 'date',
            clock: 'time',
            nothing: 'null',
            obj: 'json',
          },
          primaryKey: { columnNames: ['id'] },
        },
      },
    },
    sink,
  };
  const first = await runJob(job);
  assert.deepEqual(first.outputs, (await runJob(job)).outputs);
  assert.equal(first.rowsWritten, 6);
  assert.deepEqual(
    first.outputs.result.map((r) => r.id),
    [1000n, 1001n, 1002n, 1003n, 1004n, 1005n],
  );
  for (const row of first.outputs.result) {
    assert.equal(row.label.length, 3);
    assert.ok([25, 26].includes(row.qty));
    assert.equal(row.prices.length, 2);
    assert.equal(row.data.length, 5);
    assert.deepEqual(Object.keys(row.decimalKeys), ['0.00', '0.01', '0.02']);
    assert.equal(Object.keys(row.dates).length, 3);
    assert.equal(Object.keys(row.bit).length, 2);
    assert.equal(row.metadata.description.length, 3);
    assert.equal(row.nothing, null);
  }
});

test('explicit FakeSource rows pass kinds through filters, even when a data column is named kind', async () => {
  const result = await runJob({
    source: {
      FakeSource: {
        'schema.fields': { id: 'int', kind: 'string' },
        rows: [
          { fields: [1, 'sale'] },
          { kind: 'DELETE', fields: [2, 'refund'] },
          { kind: 'UPDATE_BEFORE', fields: [3, 'refund'] },
        ],
      },
    },
    transform: { FilterRowKind: { exclude_kinds: ['UPDATE_BEFORE'] }, RowKindExtractor: {} },
    sink,
  });
  assert.deepEqual(result.outputs.result, [
    { id: 1, kind: 'sale', row_kind: '+I' },
    { id: 2, kind: 'refund', row_kind: '-D' },
  ]);
});

test('FakeSource rejects invalid shapes and generator settings before execution', () => {
  const schema = { fields: { age: 'tinyint' } };
  for (const source of [
    {},
    { schema, rows: [{ kind: 'bad', fields: [2] }] },
    { schema, rows: [{ fields: [] }] },
    { schema, 'tinyint.fake.mode': 'template' },
    { schema, 'tinyint.min': 3, 'tinyint.max': 1 },
    { schema, 'tinyint.max': 128 },
    { schema, 'auto.increment.enabled': true },
    { schema, 'row.num': 1.5 },
  ])
    assert.throws(() => planJob({ source: { FakeSource: source }, sink }), { code: 'CONFIG' });
});

test('typed row and tuple paths agree across exact integer boundaries and own property names', () => {
  const fields = {
    ['__proto__']: 'bigint',
    constructor: 'int',
    id: 'bigint',
    duration: 'int',
    fare: 'int',
  };
  const schema = parseSchema({ fields });
  for (const id of [-(1n << 63n), -9007199254740993n, -1n, 0n, 1n, 9007199254740993n, (1n << 63n) - 1n]) {
    const row = { ['__proto__']: id, constructor: 0, id, duration: 2147483647, fare: -2147483648 };
    assert.deepEqual(schema.convert(row), row);
    assert.deepEqual(schema.convert(Object.values(row)), row);
    assert.deepEqual(schema.convert([String(id), -0, String(id), '2147483647', '-2147483648']), row);
    assert.deepEqual(schema.convert({ id }), {
      ['__proto__']: null,
      constructor: null,
      id,
      duration: null,
      fare: null,
    });
  }
  assert.equal(schema.convert({ id: Number.MAX_SAFE_INTEGER }).id, BigInt(Number.MAX_SAFE_INTEGER));
  for (const id of [2 ** 53, 1.5, NaN, Infinity, 1n << 63n, -(1n << 63n) - 1n])
    assert.throws(() => schema.convert({ id }), /Column id/);
});
