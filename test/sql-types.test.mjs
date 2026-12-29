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

test('fallbacks use a common numeric type and evaluate only the selected values', async () => {
  const result = await select(
    { qty: 'int', rate: 'double', price: 'decimal(12,2)' },
    [
      { qty: null, rate: 5, price: '9.00' },
      { qty: 7, rate: 5, price: '12.00' },
    ],
    `
    SELECT COALESCE(NULL, qty, rate) / 2 AS half,
           IFNULL(qty, rate) / 2 AS alternate,
           IFNULL(qty, price) < '10' AS underTen,
           COALESCE(qty, IFNULL(rate, 1 / 0), 1 / 0) / 2 AS nested,
           IFNULL(5, 1.0 / 0) / 2 AS lazy,
           COALESCE(qty, 5) / 2 AS integral
    FROM sales`,
  );
  assert.deepEqual(result, [
    { half: 2.5, alternate: 2.5, underTen: true, nested: 2.5, lazy: 2.5, integral: 2 },
    { half: 3.5, alternate: 3.5, underTen: true, nested: 3.5, lazy: 2.5, integral: 3 },
  ]);
});

test('numeric selections keep the whole and fractional digits required by every branch', async () => {
  const columns = new Map([
    ['amount', { kind: 'decimal', precision: 18, scale: 2 }],
    ['rate', { kind: 'decimal', precision: 6, scale: 4 }],
  ]);
  const query = `SELECT COALESCE(amount, rate) AS a, IFNULL(rate, amount) AS b,
    IF(amount IS NULL, rate, amount) AS c, CASE WHEN amount IS NULL THEN rate ELSE amount END AS d,
    CASE WHEN TRUE THEN COALESCE(rate, amount) END AS e FROM sales`;
  const project = sql({ query }, ['sales'], columns, true);
  for (const name of ['a', 'b', 'c', 'd', 'e']) {
    assert.deepEqual(project.outputTypes.get(name), { kind: 'decimal', precision: 20, scale: 4 });
  }
  for (const [row, expected] of [
    [{ amount: null, rate: '9.1234' }, '9.1234'],
    [{ amount: '9007199254740993.12', rate: null }, '9007199254740993.1200'],
    [{ amount: null, rate: null }, null],
  ]) {
    assert.deepEqual(await project(row), {
      a: expected,
      b: expected,
      c: expected,
      d: expected,
      e: expected,
    });
  }
});

test('SQL keeps fallback types through aliases, field mapping and later filters', async () => {
  const { outputs } = await runJob({
    source: {
      Memory: {
        schema: { fields: { qty: 'int', rate: 'float', price: 'decimal(22,4)' } },
        rows: [
          { qty: null, rate: 5, price: '9.1234' },
          { qty: 11, rate: 5, price: '9.1234' },
        ],
        plugin_output: 'sales',
      },
    },
    transform: [
      {
        plugin_name: 'Sql',
        query: 'SELECT IFNULL(qty, rate) AS x, COALESCE(qty, price) AS y FROM sales',
        plugin_output: 'priced',
      },
      { plugin_name: 'FieldMapper', field_mapper: { x: 'units', y: 'amount' }, plugin_output: 'items' },
      { plugin_name: 'Sql', query: "SELECT units / 2 AS half, amount FROM items WHERE amount < '10'" },
    ],
    sink: { Memory: {} },
  });
  assert.deepEqual(outputs.result, [{ half: 2.5, amount: '9.1234' }]);
});

test('decimal fallbacks preserve large integers and accept dynamic text columns', async () => {
  const project = sql(
    {
      query: `SELECT COALESCE(qty, price) AS cost, IFNULL(label, price) AS label,
                     COALESCE(label, 5.0) < 'xyz' AS lexical FROM sales`,
    },
    ['sales'],
    new Map([
      ['qty', { kind: 'bigint' }],
      ['price', { kind: 'decimal', precision: 6, scale: 4 }],
    ]),
  );
  assert.deepEqual(project.outputTypes.get('cost'), { kind: 'decimal', precision: 23, scale: 4 });
  assert.deepEqual(await project({ qty: 9223372036854775807n, price: '9.1234', label: 'free' }), {
    cost: '9223372036854775807.0000',
    label: 'free',
    lexical: true,
  });
});

test('floating selections preserve the chosen value and compare decimal text numerically', async () => {
  const query = `SELECT COALESCE(rate, price) AS a, IFNULL(rate, price) AS b,
    IF(price IS NULL, rate, price) AS c, CASE WHEN rate IS NULL THEN price ELSE rate END AS d
    FROM sales`;
  const rows = [
    { rate: 1.23456, price: null },
    { rate: null, price: '9.00' },
    { rate: null, price: '9007199254740993.25' },
  ];
  const { outputs } = await runJob({
    source: {
      Memory: {
        schema: { fields: { rate: 'double', price: 'decimal(20,2)' } },
        rows,
        plugin_output: 'sales',
      },
    },
    transform: [
      { plugin_name: 'Sql', query, plugin_output: 'mixed' },
      { plugin_name: 'Sql', query: "SELECT *, a < '10' AS small FROM mixed" },
    ],
    sink: { Memory: {} },
  });
  assert.deepEqual(
    outputs.result,
    rows.map(({ rate, price }, i) => {
      const v = rate ?? price;
      return { a: v, b: v, c: v, d: v, small: i < 2 };
    }),
  );
});

test('fixed selections preserve scale up to 38 digits and report an overflowing chosen value', async () => {
  const project = sql(
    { query: 'SELECT COALESCE(rate, amount) AS result FROM sales' },
    ['sales'],
    new Map([
      ['rate', { kind: 'decimal', precision: 38, scale: 4 }],
      ['amount', { kind: 'decimal', precision: 38, scale: 0 }],
    ]),
  );
  assert.deepEqual(project.outputTypes.get('result'), { kind: 'decimal', precision: 38, scale: 4 });
  const large = '9'.repeat(38);
  assert.deepEqual(await project({ rate: '1.2345', amount: large }), { result: '1.2345' });
  assert.deepEqual(await project({ rate: null, amount: '9'.repeat(34) }), {
    result: '9'.repeat(34) + '.0000',
  });
  assert.throws(() => project({ rate: null, amount: large }), /decimal\(38,4\)/i);
  const [computed] = await select(
    { qty: 'int' },
    [{ qty: 10 }],
    `SELECT COALESCE(CAST(500 AS DECIMAL(5,2)) * qty, NULL) AS total,
            IFNULL(1234567890123456, CAST(0 AS DECIMAL(5,2))) AS largeId
     FROM sales`,
  );
  assert.deepEqual(computed, { total: '5000.00', largeId: '1234567890123456.00' });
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
