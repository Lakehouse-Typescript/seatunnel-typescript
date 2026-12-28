import assert from 'node:assert/strict';
import test from 'node:test';
import { runJob } from '../dist/index.js';
import { sql } from '../dist/sql.js';

async function select(fields, rows, query) {
  const result = await runJob({
    source: { Memory: { schema: { fields }, rows, plugin_output: 'sales' } },
    transform: { Sql: { query } },
    sink: { Memory: {} },
  });
  return result.outputs.result;
}

test('SQL compares declared decimals numerically and keeps text comparison lexical', async () => {
  const fields = { price: 'decimal(12,2)', budget: 'decimal(12,3)', label: 'string' };
  const rows = [
    { price: '9', budget: '10', label: '9' },
    { price: '10.00', budget: '10', label: '10' },
    { price: null, budget: '10', label: '0' },
  ];
  assert.deepEqual(
    await select(
      fields,
      rows,
      `
    SELECT s.Price AS amount, price < budget AS affordable, label < '10' AS lexical,
           price BETWEEN '9' AND budget AS fits, price IN (budget, '9.0') AS member,
           NULLIF(price, budget) AS difference, CASE price WHEN budget THEN 1 ELSE 0 END AS same
    FROM sales AS s`,
    ),
    [
      {
        amount: '9.00',
        affordable: true,
        lexical: false,
        fits: true,
        member: true,
        difference: '9.00',
        same: 0,
      },
      {
        amount: '10.00',
        affordable: false,
        lexical: false,
        fits: true,
        member: true,
        difference: null,
        same: 1,
      },
      {
        amount: null,
        affordable: null,
        lexical: true,
        fits: null,
        member: null,
        difference: null,
        same: 0,
      },
    ],
  );
  assert.deepEqual(await select(fields, rows, 'SELECT label FROM sales WHERE budget > price'), [
    { label: '9' },
  ]);
});

test('SQL promotes typed and computed floating expressions even when their value is integral', async () => {
  const fields = { qty: 'int', rate: 'double', ratio: 'float', meta: { score: 'double' } };
  const rows = [{ qty: 5, rate: 5, ratio: 5, meta: { score: 5 } }];
  const [output] = await select(
    fields,
    rows,
    `
    SELECT qty / 2 AS integral,
           s.rate / 2 AS declared,
           sales.Ratio / 2 AS singlePrecision,
           s.meta.Score / 2 AS nested,
           -rate / 2 AS negative,
           (rate - 2 + 2) / 2 AS computed,
           COALESCE(NULL, rate, 0) / 2 AS optional,
           COALESCE(5.0, 0) / 2 AS literal,
           IFNULL(rate, 1) / 2 AS fallback,
           NULLIF(rate, 2) / 2 AS nullable,
           ABS(-ratio) / 2 AS absolute,
           FLOOR(rate) / 2 AS floorValue,
           CEILING(rate) / 2 AS ceilValue,
           ROUND(rate, 0) / 2 AS rounded,
           CAST(qty AS DOUBLE) / 2 AS converted,
           (CASE WHEN qty = 5 THEN qty ELSE 0.0 END) / 2 AS branch,
           IF(TRUE, rate, 0) / 2 AS conditional
    FROM sales s`,
  );
  assert.deepEqual(output, {
    integral: 2,
    declared: 2.5,
    singlePrecision: 2.5,
    nested: 2.5,
    negative: -2.5,
    computed: 2.5,
    optional: 2.5,
    literal: 2.5,
    fallback: 2.5,
    nullable: 2.5,
    absolute: 2.5,
    floorValue: 2.5,
    ceilValue: 2.5,
    rounded: 2.5,
    converted: 2.5,
    branch: 2.5,
    conditional: 2.5,
  });
});

test('declared decimal arithmetic keeps scale across intermediate operations', async () => {
  const [output] = await select(
    { id: 'int' },
    [{ id: 1 }],
    `
    SELECT CAST(id AS DECIMAL(5,2)) / 8 AS eighth,
           (CAST(id AS DECIMAL(5,2)) / 3) * 3 AS thirds,
           CAST(1.20 AS DECIMAL(5,2)) * 3.5 AS product,
           CAST(5 AS DECIMAL(5,2)) + CAST(1.123 AS DECIMAL(6,3)) AS total,
           CAST('1.001' AS DECIMAL(4,2)) AS fromText,
           CAST(1.001 AS DECIMAL(4,2)) AS fromDouble,
           CAST(CAST(id AS DECIMAL(4,2)) AS STRING) AS display
    FROM sales`,
  );
  assert.deepEqual(output, {
    eighth: '0.13',
    thirds: '0.99',
    product: '4.20',
    total: '6.123',
    fromText: '1.01',
    fromDouble: '1.00',
    display: '1.00',
  });
});

test('decimal functions and comparisons retain exact digits beyond the safe integer range', async () => {
  const amount = '9007199254740993.77';
  const [result] = await select(
    { x: 'decimal(30,2)' },
    [{ x: amount }],
    `
    SELECT FLOOR(x) AS lower, CEIL(x) AS upper, ROUND(x, 1) AS rounded, ABS(-x) AS magnitude,
           x > CAST('9007199254740993.76' AS DECIMAL(30,2)) AS larger,
           CASE WHEN x > 0 THEN x ELSE 0 END AS choice
    FROM sales`,
  );
  assert.deepEqual(result, {
    lower: '9007199254740993.00',
    upper: '9007199254740994.00',
    rounded: '9007199254740993.80',
    magnitude: amount,
    larger: true,
    choice: amount,
  });
});

test('SQL propagates aliases, casts, stars and calculated fields to subsequent stages', async () => {
  const job = {
    source: {
      Memory: {
        rows: [{ qty: 5, price: '9.00', limit: '10.00' }],
        schema: { fields: { qty: 'int', price: 'decimal(5,2)', limit: 'decimal(5,2)' } },
        plugin_output: 'sales',
      },
    },
    transform: [
      {
        plugin_name: 'Sql',
        query: 'SELECT *, CAST(qty AS DOUBLE) AS rate, price + 0 AS amount FROM sales',
        plugin_output: 'converted',
      },
      {
        plugin_name: 'FieldMapper',
        field_mapper: { rate: 'score', amount: 'cost', limit: 'cap' },
        plugin_output: 'adjusted',
      },
      { plugin_name: 'Sql', query: 'SELECT score / 2 AS half, cost FROM adjusted WHERE cost < cap' },
    ],
    sink: { Memory: {} },
  };
  assert.deepEqual((await runJob(job)).outputs.result, [{ half: 2.5, cost: '9.00' }]);
  const columns = new Map([
    ['rate', { kind: 'double' }],
    ['price', { kind: 'decimal', precision: 12, scale: 2 }],
  ]);
  const transform = sql(
    { query: 'SELECT *, r.rate AS speed, price + 1 AS total, unknown AS extra FROM sales r' },
    ['sales'],
    columns,
  );
  assert.deepEqual(
    [...transform.outputTypes],
    [...columns, ['speed', { kind: 'double' }], ['total', { kind: 'decimal', precision: 12, scale: 2 }]],
  );
});

test('SQL resolves nullable decimal values in COALESCE and CASE before division', async () => {
  const [result] = await select(
    { x: 'decimal(5,2)' },
    [{ x: null }],
    `
    SELECT COALESCE(x, 5) / 2 AS a, (CASE WHEN x IS NULL THEN 5 ELSE x END) / 2 AS b,
           COALESCE(NULL,NULL) AS c, (CASE WHEN x IS NULL THEN x END) AS d
    FROM sales`,
  );
  assert.deepEqual(result, { a: '2.50', b: '2.50', c: null, d: null });
});

test('qualified stars select the input table or its alias and preserve schema order', async () => {
  const columns = new Map([
    ['id', { kind: 'int' }],
    ['amount', { kind: 'double' }],
  ]);
  for (const query of [
    'SELECT sales.* FROM sales',
    'SELECT S.* FROM sales AS s',
    'SELECT "daily sales".* FROM sales "daily sales"',
  ]) {
    const project = sql({ query }, ['sales'], columns, true);
    const row = { id: 2, amount: 5 };
    assert.deepEqual(await project(row), row);
    assert.deepEqual(project.outputTypes, columns);
  }
  assert.deepEqual(
    await select(
      { id: 'int', amount: 'double' },
      [{ id: 1, amount: 5 }],
      'SELECT s.*, s.amount / 2 AS half FROM sales AS s WHERE s.id = 1',
    ),
    [{ id: 1, amount: 5, half: 2.5 }],
  );
  for (const query of [
    'SELECT vendors.* FROM sales',
    'SELECT s.* FROM sales AS x',
    'SELECT *, * FROM sales',
    'SELECT s.*, * FROM sales s',
    'SELECT sales.*, s.* FROM sales s',
    'SELECT s.*, id FROM sales s',
    'SELECT amount AS id, sales.* FROM sales',
  ])
    assert.throws(() => sql({ query }, ['sales'], columns, true), { code: 'CONFIG' }, query);
});

test('reserved clauses cannot be mistaken for aliases or field names', async () => {
  for (const suffix of [
    'WHERE',
    'WHERE ()',
    'WHERE AND',
    'WHERE id =',
    'WHERE id AND',
    'UNION',
    'JOIN',
    'LEFT',
    'FULL OUTER JOIN',
    'ORDER',
    'GROUP',
    'LIMIT',
    'OFFSET',
    'HAVING',
    'AS WHERE',
    'AS JOIN',
    'INTERSECT',
    'EXCEPT',
  ]) {
    const query = 'SELECT * FROM sales ' + suffix;
    assert.throws(() => sql({ query }, ['sales']), { code: 'CONFIG' }, query);
  }
  for (const query of [
    'SELECT DISTINCT id FROM sales',
    'SELECT id UNION FROM sales',
    'SELECT * FROM WHERE',
  ]) {
    assert.throws(() => sql({ query }, ['sales']), { code: 'CONFIG' }, query);
  }
  assert.deepEqual(
    await select({ join: 'int' }, [{ join: 1 }], 'SELECT "where"."join" AS "limit" FROM sales AS "where"'),
    [{ limit: 1 }],
  );
});

test('strict SQL binding inspects nested projections, predicates and unreachable branches before reading rows', async () => {
  const { parseSchema } = await import('../dist/schema.js');
  const schema = parseSchema({
    fields: {
      id: 'int',
      detail: { name: 'string', score: 'double' },
      labels: 'map<string,double>',
      body: 'json',
    },
  });
  const columns = new Map(schema.columns.map((column) => [column.name, column.type]));
  for (const query of [
    'SELECT absent FROM sales',
    'SELECT s.detail.absent FROM sales s',
    'SELECT UPPER(detail.absent) FROM sales',
    'SELECT COALESCE(id, absent) AS result FROM sales',
    'SELECT CASE WHEN TRUE THEN 1 ELSE absent END AS result FROM sales',
    'SELECT id FROM sales WHERE TRUE OR detail.absent > 0',
    'SELECT id FROM sales WHERE id.absent = 1',
    'SELECT * FROM sales WHERE sales.absent IS NULL',
    'SELECT id FROM sales WHERE other.id > 1',
  ]) {
    assert.throws(
      () => sql({ query }, ['sales'], columns, true),
      { code: 'CONFIG', message: /column .* at SQL character/ },
      query,
    );
    assert.doesNotThrow(() => sql({ query }, ['sales'], columns));
  }
  assert.throws(
    () =>
      sql(
        { query: 'SELECT SKU FROM sales' },
        ['sales'],
        new Map([
          ['Sku', { kind: 'int' }],
          ['sku', { kind: 'string' }],
        ]),
        true,
      ),
    /ambiguous/,
  );
  const select = sql(
    {
      query:
        'SELECT s.DETAIL.name AS name, labels.north / 2 AS half, body.user.city AS city FROM sales s WHERE s.detail.score > 0',
    },
    ['sales'],
    columns,
    true,
  );
  assert.deepEqual(
    await select(
      schema.convert({
        id: 7,
        detail: { name: 'A', score: 1 },
        labels: { north: 5 },
        body: { user: { city: 'Paris' } },
      }),
    ),
    { name: 'A', half: 2.5, city: 'Paris' },
  );
});
