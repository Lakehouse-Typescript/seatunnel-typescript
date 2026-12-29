import assert from 'node:assert/strict';
import test from 'node:test';
import { transforms } from '../dist/transforms.js';

const config = { code: 'CONFIG' };
const runtime = { code: 'TRANSFORM' };
const row = Object.freeze({ name: 'Minh Vu', age: 28, city: 'Hanoi' });

test('FieldMapper projects and reorders, while Copy appends in the opposite mapping direction', () => {
  const mapped = transforms.FieldMapper({ field_mapper: { city: 'location', name: 'full_name' } })(row);
  assert.deepEqual(Object.keys(mapped), ['location', 'full_name']);
  assert.deepEqual(mapped, { location: 'Hanoi', full_name: 'Minh Vu' });
  const input = { ...row, nested: { group: [1] } };
  const copied = transforms.Copy({ fields: { original: 'nested', name: 'age', age: 'name' } })(input);
  assert.deepEqual(copied, { ...input, original: input.nested, name: 28, age: 'Minh Vu' });
  copied.original.group[0] = 2;
  assert.deepEqual(input.nested.group, [1]);
});

test('Filter selects fields in requested order and excludes in source order', () => {
  const kept = transforms.Filter({ include_fields: ['age', 'name'] })(row);
  assert.deepEqual(Object.keys(kept), ['age', 'name']);
  assert.deepEqual(transforms.Filter({ exclude_fields: ['age'] })(row), { name: 'Minh Vu', city: 'Hanoi' });
  assert.throws(() => transforms.Filter({ exclude_fields: ['absent'] })(row), runtime);
});

test('FieldRename applies specific and literal rules and resolves regex matches before affixes', () => {
  const rename = transforms.FieldRename({
    convert_case: 'upper',
    prefix: 'p_',
    suffix: '_s',
    specific: [{ field_name: 'age', target_name: 'years' }],
    replacements_with_regex: [
      { replace_from: 'name', replace_to: 'old' },
      { replace_from: 'name', replace_to: 'given' },
      { replace_from: 'city', replace_to: 'location', is_regex: false },
    ],
  });
  assert.deepEqual(rename({ ...row, city_name: 'London', hometown: 'Tokyo', name_name: 'Y' }), {
    p_given_s: 'Minh Vu',
    years: 28,
    p_location_s: 'Hanoi',
    p_CITY_given_s: 'London',
    p_HOMETOWN_s: 'Tokyo',
    p_given_given_s: 'Y',
  });
  assert.throws(() => transforms.FieldRename({ convert_case: 'lower' })({ A: 1, a: 2 }), runtime);
  assert.throws(
    () =>
      transforms.FieldRename({
        specific: [
          { field_name: 'a', target_name: 'b' },
          { field_name: 'a', target_name: 'c' },
        ],
      }),
    config,
  );
});

test('Copy and FieldMapper keep special names as own fields', () => {
  const copied = transforms.Copy({ fields: { ['__proto__']: 'name' } })(row);
  assert.equal(Object.getPrototypeOf(copied), Object.prototype);
  assert.equal(copied.__proto__, 'Minh Vu');
  assert.deepEqual(transforms.FieldMapper({ field_mapper: { ['__proto__']: 'constructor' } })(copied), {
    constructor: 'Minh Vu',
  });
  assert.throws(() => transforms.Copy({ fields: { value: 'constructor' } })(row), runtime);
});

test('Replace keeps literal dollar signs, supports captures and leaves null inputs alone', () => {
  const literal = transforms.Replace({
    replace_fields: ['value', 'empty'],
    pattern: '.',
    replacement: '$&',
    replace_first: true,
  });
  assert.deepEqual(literal({ value: 'a.b.c', empty: null }), { value: 'a$&b$&c', empty: null });
  const options = { replace_field: 's', pattern: '([0-9])', replacement: '<$1>', is_regex: true };
  assert.deepEqual(transforms.Replace(options)({ s: 123 }), { s: '<1><2><3>' });
  assert.deepEqual(transforms.Replace({ ...options, replace_first: true })({ s: 123 }), { s: '<1>23' });
});

test('Split respects positive limits, group delimiters, zero-width matches, nulls and padding', () => {
  const split = transforms.Split({
    split_field: 'value',
    separator: '(,)',
    output_fields: ['first', 'last'],
  });
  assert.deepEqual(split({ value: 'one,two,three' }), {
    value: 'one,two,three',
    first: 'one',
    last: 'two,three',
  });
  assert.deepEqual(split({ value: 'one,' }), { value: 'one,', first: 'one', last: '' });
  assert.deepEqual(split({ value: 'one' }), { value: 'one', first: 'one', last: null });
  assert.deepEqual(split({ value: null }), { value: null, first: null, last: null });
  const letters = transforms.Split({ split_field: 'a', separator: '', output_fields: ['a', 'b'] });
  assert.deepEqual(letters({ a: 'xyz' }), { a: 'x', b: 'yz' });
});

test('RegexExtract checks arity and uses defaults only on null or no match', () => {
  const options = {
    source_field: 'log',
    regex_pattern: '(?:id-)([a-z]+)(?:-([0-9]+))?',
    output_fields: ['key', 'n'],
  };
  const extract = transforms.RegexExtract({ ...options, default_values: ['unknown', '0'] });
  assert.deepEqual(extract({ log: 'got id-xyz-12!' }), { log: 'got id-xyz-12!', key: 'xyz', n: '12' });
  assert.deepEqual(extract({ log: 'id-xyz' }), { log: 'id-xyz', key: 'xyz', n: null });
  for (const log of ['?', null]) assert.deepEqual(extract({ log }), { log, key: 'unknown', n: '0' });
  assert.deepEqual(transforms.RegexExtract(options)({ log: null }), { log: null, key: null, n: null });
  assert.throws(() => transforms.RegexExtract({ ...options, output_fields: ['key'] }), config);
  assert.throws(() => transforms.RegexExtract({ ...options, default_values: ['?'] }), config);
});

test('FilterRowKind and RowKindExtractor preserve the distinction between data and CDC metadata', () => {
  const exclude = transforms.FilterRowKind({ exclude_kinds: ['DELETE', 'UPDATE_BEFORE'] });
  const include = transforms.FilterRowKind({ include_kinds: ['INSERT', 'UPDATE_AFTER'] });
  const short = transforms.RowKindExtractor({});
  const full = transforms.RowKindExtractor({ custom_field_name: 'op', transform_type: 'full' });
  for (const [kind, symbol] of Object.entries({
    INSERT: '+I',
    UPDATE_AFTER: '+U',
    DELETE: '-D',
    UPDATE_BEFORE: '-U',
  })) {
    const ctx = { kind };
    assert.equal(include(row, ctx), symbol.startsWith('+') ? row : null);
    assert.equal(exclude(row, ctx), include(row, ctx));
    assert.deepEqual(short(row, ctx), { ...row, row_kind: symbol });
    assert.equal(ctx.kind, 'INSERT');
    assert.deepEqual(full(row, { kind }), { ...row, op: kind });
  }
  assert.throws(() => short({ row_kind: 'taken' }, { kind: 'DELETE' }), runtime);
});

test('JsonPath supports typed arrays, nested values, quoted keys, large JSON integers and wildcards', () => {
  const extract = transforms.JsonPath({
    columns: [
      {
        src_field: 'event',
        path: ["$['nested.data'].id", '$["nested.data"].list[0].value', "$['nested.data'].list[*].value"],
        dest_field: ['id', 'first', 'all'],
        dest_type: ['bigint', 'int', 'array<int>'],
      },
      { src_field: 'event', path: "$['nested.data'].list", dest_field: 'text' },
      { src_field: 'bytes', path: '$[1]', dest_field: 'amount', dest_type: 'decimal(6,2)' },
      { src_field: 'object', path: '$.a.*', dest_field: 'values', dest_type: 'array<boolean>' },
      { src_field: 'optional', path: '$.missing', dest_field: 'empty' },
    ],
  });
  const input = {
    event: '{"nested.data":{"id":9223372036854775807,"list":[{"value":10},{},{"value":20}]}}',
    bytes: Buffer.from('[0,"12.50"]'),
    object: { a: { x: 'true', y: false } },
    optional: null,
  };
  assert.deepEqual(extract(input), {
    ...input,
    id: 9223372036854775807n,
    first: 10,
    all: [10, 20],
    text: '[{"value":10},{},{"value":20}]',
    amount: '12.50',
    values: [true, false],
    empty: null,
  });
});

test('JsonPath error policies apply per column before the row policy', () => {
  const option = { src_field: 'data', path: '$.id', dest_field: 'id', dest_type: 'int' };
  const build = (column, policy = 'FAIL') =>
    transforms.JsonPath({ columns: [{ ...option, ...column }], row_error_handle_way: policy });
  for (const data of ['{bad', '{"id":"abc"}', '{"id":1,"id":2}', {}, false]) {
    assert.throws(() => build({})({ data }), runtime);
    assert.throws(() => build({ column_error_handle_way: 'FAIL' }, 'SKIP')({ data }), runtime);
    assert.deepEqual(build({ column_error_handle_way: 'SKIP' })({ data }), { data, id: null });
    assert.equal(build({ column_error_handle_way: 'SKIP_ROW' })({ data }), null);
    assert.equal(build({}, 'SKIP')({ data }), null);
  }
  assert.throws(() => build({}, 'SKIP')({}), runtime);
  assert.deepEqual(build({ path: '$' })({ data: '15' }), { data: '15', id: 15 });
});

test('DataValidator accumulates failures, handles nullable fields, and compares large numbers exactly', () => {
  const field_rules = [
    {
      field_name: 'id',
      rules: [
        { rule_type: 'NOT_NULL' },
        {
          rule_type: 'RANGE',
          min_value: '9007199254740993',
          max_value: '9007199254740995',
          max_inclusive: false,
        },
      ],
    },
    {
      field_name: 'code',
      rule_type: 'REGEX',
      pattern: 'a|b',
      case_sensitive: false,
      custom_message: 'Use a or b',
    },
    { field_name: 'letters', rule_type: 'LENGTH', min_length: 1, max_length: 2 },
    { field_name: 'label', rule_type: 'LENGTH', exact_length: 3 },
  ];
  const validate = transforms.DataValidator({ field_rules });
  const skip = transforms.DataValidator({ field_rules, row_error_handle_way: 'skip' });
  const good = { id: 9007199254740993n, code: 'B', letters: ['one'], label: 'abc' };
  assert.equal(validate(good), good);
  assert.equal(validate({ ...good, code: null, label: null, letters: null }).id, good.id);
  assert.throws(
    () => validate({ ...good, id: null, code: 'abc', letters: [], label: 'bc' }),
    /id: NOT_NULL.*code: Use a or b.*letters: LENGTH.*label: LENGTH/,
  );
  for (const id of [9007199254740992n, 9007199254740995n, '9007199254740992.9999', null]) {
    assert.equal(skip({ ...good, id }), null);
  }
  assert.equal(skip({ ...good, code: 'ab' }), null);
  assert.equal(skip({ ...good, letters: new Uint8Array(3) }), null);
  const dates = transforms.DataValidator({
    field_rules: [{ field_name: 'day', rule_type: 'range', min_value: '2020-01-01', min_inclusive: false }],
  });
  assert.throws(() => dates({ day: '2020-01-01' }), runtime);
  assert.deepEqual(dates({ day: '2020-01-02' }), { day: '2020-01-02' });
});

test('Transform options are validated before any row is consumed', () => {
  const column = { src_field: 'raw', dest_field: 'a', path: '$.a' };
  for (const [name, options] of [
    ['FieldMapper', { field_mapper: {} }],
    ['FieldMapper', { field_mapper: { one: 'same', two: 'same' } }],
    ['Copy', { fields: { a: 0 } }],
    ['FieldRename', { convert_case: 'normal' }],
    ['Filter', { exclude_fields: ['name'], include_fields: ['age'] }],
    ['Filter', { include_fields: ['name', 'name'] }],
    ['FilterRowKind', { include_kinds: ['UPDATE'] }],
    ['FilterRowKind', {}],
    ['RowKindExtractor', { transform_type: 'tiny' }],
    ['Replace', { replace_field: 'x', is_regex: 'false', pattern: 'x', replacement: '' }],
    ['Split', { split_field: 'a', separator: '(', output_fields: ['x'] }],
    ['RegexExtract', { source_field: 'a', regex_pattern: '[', output_fields: ['x'] }],
    ['JsonPath', { columns: [column, column] }],
    ['JsonPath', { columns: [{ ...column, path: '$.x[?(@)]' }] }],
    ['JsonPath', { columns: [{ ...column, path: 'a' }] }],
    ['JsonPath', { columns: [{ ...column, path: ['$.a'], dest_field: ['a'], dest_type: ['int', 'int'] }] }],
    ['JsonPath', { columns: [{ ...column, dest_type: 'unsupported' }] }],
    ['JsonPath', { columns: [{ ...column, column_error_handle_way: 'continue' }] }],
    ['DataValidator', { field_rules: [{ field_name: 'n', rule_type: 'LENGTH' }] }],
    [
      'DataValidator',
      { field_rules: [{ field_name: 'n', rule_type: 'LENGTH', exact_length: 1, min_length: 3 }] },
    ],
    [
      'DataValidator',
      {
        field_rules: [
          { field_name: 'n', rule_type: 'RANGE', min_value: 1, max_value: 1, min_inclusive: false },
        ],
      },
    ],
    ['DataValidator', { field_rules: [{ field_name: 'n', rule_type: 'RANGE' }] }],
    ['DataValidator', { field_rules: [{ field_name: 'n', rule_type: 'UDF' }] }],
    ['DataValidator', { field_rules: [{ field_name: 'n', rules: [] }] }],
    ['DataValidator', { field_rules: [null] }],
    ['Copy', { fields: { x: 'name' }, extra: true }],
  ])
    assert.throws(() => transforms[name](options), config, name);
});

test('JsonPath wildcards distinguish quoted keys, empty selections and scalar containers', () => {
  const extract = (path, data) =>
    transforms.JsonPath({ columns: [{ src_field: 'data', dest_field: 'out', path }] })({ data }).out;
  assert.equal(extract("$['*']", { '*': 'asterisk' }), 'asterisk');
  assert.equal(extract("$['a\\'b']", { "a'b": 'quoted' }), 'quoted');
  assert.equal(extract('$.a[*].*', { a: [null, { name: 'a' }, true] }), '["a"]');
  assert.equal(extract('$.a[*].id', { a: [{}, null] }), '[]');
  assert.throws(() => extract('$.a[*]', { a: 1 }), runtime);
});

test('Validator checks open and closed intervals and case-sensitive full matches', () => {
  const check = (rule, value) =>
    transforms.DataValidator({ field_rules: [{ field_name: 'x', ...rule }], row_error_handle_way: 'SKIP' })(
      { x: value },
    );
  assert.equal(check({ rule_type: 'RANGE', max_value: 5 }, 6), null);
  assert.deepEqual(check({ rule_type: 'RANGE', max_value: 5 }, 5), { x: 5 });
  assert.equal(check({ rule_type: 'RANGE', max_value: 5 }, NaN), null);
  assert.equal(check({ rule_type: 'REGEX', pattern: 'foo' }, 'FOO'), null);
  assert.deepEqual(check({ rule_type: 'RANGE', min_value: 'a' }, 'z'), { x: 'z' });
});
