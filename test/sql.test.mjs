import assert from 'node:assert/strict';
import test from 'node:test';
import { planJob, runJob } from '../dist/index.js';

const inputs = [
  { id: 1, customer: ' Ada ', paid: true, address: { city: 'London' } },
  { id: 2, customer: '🌿 id', paid: false, address: { city: 'Taipei' } },
  { id: 3, customer: null, paid: null, address: null },
];
const job = (query, rows = inputs) => ({
  source: { Memory: { plugin_output: 'orders', rows } },
  transform: { Sql: { query } },
  sink: { Memory: {} },
});
async function query(sql, rows) {
  return (await runJob(job(sql, rows))).outputs.result;
}

test('SQL supports table aliases, escaped names, inline structs, comments and CASE', async () => {
  const sql =
    '/* test */ SELECT o.id AS "Order ID", upper(trim(CUSTOMER)) label, address.city, ' +
    "CASE WHEN paid THEN 'it''s paid' WHEN paid IS FALSE THEN 'open' ELSE 'unknown' END status " +
    'FROM orders AS o -- apply filters\n WHERE o.id >= 1;';
  assert.deepEqual(await query(sql), [
    { 'Order ID': 1, label: 'ADA', city: 'London', status: "it's paid" },
    { 'Order ID': 2, label: '🌿 ID', city: 'Taipei', status: 'open' },
    { 'Order ID': 3, label: null, city: null, status: 'unknown' },
  ]);
  assert.deepEqual(await query('select CASE id WHEN 1 THEN 9 END flag, id from orders where id <> 3'), [
    { flag: 9, id: 1 },
    { flag: null, id: 2 },
  ]);
  assert.deepEqual(await query('select "a""b" as "x""y" from orders', [{ 'a"b': 'ok' }]), [
    { 'x"y': 'ok' },
  ]);
});

test('comparisons, null membership, escaped patterns and SQL precedence filter rows', async () => {
  const cases = [
    ['NOT paid OR paid IS NULL', [2, 3]],
    ['paid OR id = 3 AND FALSE', [1]],
    ['id BETWEEN 1 AND 2', [1, 2]],
    ['id NOT BETWEEN 1 AND 2', [3]],
    ['id IN (2, NULL)', [2]],
    ['id NOT IN (1, NULL)', []],
    ['id != 2 AND id <= 2', [1]],
    ["customer LIKE '%_da%'", [1]],
    ["customer NOT LIKE '🌿%'", [1]],
    ['paid IS NOT FALSE', [1, 3]],
    ['NOT (id=2 OR id>=3)', [1]],
    ['TRUE OR 1/0 = 1', [1, 2, 3]],
    ['NULL OR id = 2', [2]],
    ['NULL AND id = 3', []],
    ['NOT NULL', []],
    ['paid IS TRUE', [1]],
  ];
  for (const [where, ids] of cases)
    assert.deepEqual(
      (await query('SELECT id FROM orders WHERE ' + where)).map((r) => r.id),
      ids,
      where,
    );
  assert.deepEqual(
    await query("SELECT v FROM orders WHERE v LIKE '[a].%'", [{ v: '[a].hi' }, { v: 'a.hi' }]),
    [{ v: '[a].hi' }],
  );
});

test('integer arithmetic, decimal casts and comparisons preserve precision', async () => {
  const big = 9007199254740993n;
  const rows = [{ id: big, price: '123456789012345678.99' }];
  const sql =
    'SELECT id, id+1 AS next, CAST(price AS DECIMAL(38,2)) AS price, ' +
    'id IN (9007199254740992,9007199254740993) AS same FROM orders ' +
    "WHERE id <> 9007199254740992 AND CAST(price AS DECIMAL(38,2)) > CAST('123456789012345678.98' AS DECIMAL(38,2))";
  assert.deepEqual(await query(sql, rows), [{ id: big, next: big + 1n, price: rows[0].price, same: true }]);
  assert.deepEqual(
    await query(
      'SELECT -1/2 AS trunc, 1/2.0 AS fraction, 2+3*4-5%3 AS calc, (+2+3)*4 AS product FROM orders',
      [{}],
    ),
    [{ trunc: 0, fraction: 0.5, calc: 12, product: 20 }],
  );
  assert.deepEqual(
    await query('SELECT -9223372036854775808 AS n, CAST(-2.9 AS INT) AS m FROM orders', [{}]),
    [{ n: -9223372036854775808n, m: -2 }],
  );
});

test('string, numeric, conditional and null functions use row semantics', async () => {
  assert.deepEqual(
    await query(
      "SELECT CONCAT(NULL, 'a', '!') a, SUBSTR('hello',-2) b, LOWER(LTRIM(' HI')) c, " +
        "REPLACE(RTRIM('abc  '),'a','x') d, LENGTH('🌿 id') e, SUBSTRING('',1,2) f, " +
        "CHAR_LENGTH('hi') g, 'a'||'b' h, ABS(-4) i, CEILING(1.1) j, FLOOR(2.9) k, " +
        'ROUND(2.345,2) l, NULLIF(1,1) m, IFNULL(NULL,4) n, IF(TRUE,1,1/0) p, ' +
        'COALESCE(NULL,3,1/0) q, UPPER(NULL) r, NULL + 3 s FROM orders',
      [{}],
    ),
    [
      {
        a: 'a!',
        b: 'lo',
        c: 'hi',
        d: 'xbc',
        e: 5,
        f: null,
        g: 2,
        h: 'ab',
        i: 4,
        j: 2,
        k: 2,
        l: 2.35,
        m: null,
        n: 4,
        p: 1,
        q: 3,
        r: null,
        s: null,
      },
    ],
  );
});

test('invalid SQL fails at planning, data errors identify the exact row', async () => {
  for (const sql of [
    'UPDATE orders SET id=2',
    'SELECT id FROM wrong',
    'SELECT * FROM orders; DROP TABLE orders',
    'SELECT id, id FROM orders',
    'SELECT id FROM orders WHERE id IN ()',
    'SELECT id FROM orders WHERE id IS 1',
    'SELECT id FROM orders WHERE id NOT 3',
    'SELECT ? FROM orders',
    'SELECT SUM(id) FROM orders',
    'SELECT id FROM orders GROUP BY id',
    'SELECT id + FROM orders',
    'SELECT UPPER(id,2) FROM orders',
    'SELECT CAST(id AS decimal(s,2)) FROM orders',
    'SELECT FROM orders',
    'SELECT 1e9999 AS x FROM orders',
    'SELECT * FROM orders WHERE name = ',
  ])
    assert.throws(() => planJob(job(sql)), { code: 'CONFIG' }, sql);
  for (const [sql, issue] of [
    ['SELECT lost FROM orders', /lost/],
    ['SELECT id FROM orders WHERE id', /boolean/],
    ['SELECT 10/(id-2) AS x FROM orders', /row 2.*zero/],
    ['SELECT *, id FROM orders', /Duplicate/],
    ["SELECT 'hi' + 2 AS v FROM orders", /numeric/],
  ])
    await assert.rejects(query(sql), issue);
});

test('type information survives mapping, rename, copy and SQL projections', async () => {
  const result = await runJob({
    source: {
      Memory: {
        rows: [{ amount: '9.00', n: 5 }],
        schema: { fields: { amount: 'decimal(6,2)', n: 'double' } },
      },
    },
    transform: [
      { plugin_name: 'FieldMapper', field_mapper: { amount: 'total', n: 'value' } },
      { plugin_name: 'Copy', fields: { amount: 'total' } },
      { plugin_name: 'FieldRename', prefix: 'src_' },
      { plugin_name: 'Filter', exclude_fields: ['src_total'] },
      {
        plugin_name: 'Sql',
        query: 'SELECT src_amount AS price, src_value AS weight FROM items',
        plugin_output: 'p',
      },
      { plugin_name: 'SQL', query: "SELECT price < '10.00' AS cheap, weight / 2 AS half FROM p" },
    ],
    sink: { Memory: {} },
  });
  assert.deepEqual(result.outputs.result, [{ cheap: true, half: 2.5 }]);
});
