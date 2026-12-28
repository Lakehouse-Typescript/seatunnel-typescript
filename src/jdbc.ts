import { existsSync } from 'node:fs';
import { resolve } from 'node:path';
import type { DatabaseSync, SQLInputValue, StatementSync } from 'node:sqlite';
import { invalid, SeaTunnelError } from './errors.js';
import type { Options, Row, Sink, Source, Writer } from './types.js';
import { choice, fields, flag } from './transforms/options.js';
import { isRow, nonempty, only, stringifyJson } from './values.js';

const connectionOptions = ['url', 'driver', 'dialect'];
const checkpoints = '__seatunnel_checkpoints';

function databasePath(options: Options) {
  if (options.driver !== undefined && options.driver !== 'org.sqlite.JDBC')
    invalid('Expected org.sqlite.JDBC');
  if (options.dialect !== undefined) choice(options.dialect, 'dialect', ['SQLITE']);
  const url = nonempty(options.url, 'url');
  const file = /^jdbc:sqlite:(.+)$/i.exec(url)?.[1];
  if (!file?.trim() || /^(?:file:|:memory:)|[?\0]/i.test(file))
    invalid('Expected jdbc:sqlite: followed by a local file path');
  return file;
}

function tableName(value: unknown): string {
  const name = nonempty(value, 'Table name').replace(/^main\./i, '');
  if (!name.trim() || /[.\0]/.test(name)) invalid('Expected a SQLite table or main.table');
  return name;
}

function quote(name: string) {
  return '"' + name.replaceAll('"', '""') + '"';
}

export function jdbcSource(options: Options): Source {
  only(options, [...connectionOptions, 'query', 'table_path', 'where_condition']);
  const file = databasePath(options);
  const table = options.table_path === undefined ? undefined : tableName(options.table_path);
  const query =
    options.query === undefined ? undefined : nonempty(options.query, 'query').trim().replace(/;$/, '');
  if (!query && !table) invalid('Jdbc requires query or table_path');
  if (query !== undefined && (!/^(SELECT|WITH)\b/i.test(query) || query.includes('\0'))) {
    invalid('Jdbc query must be a SELECT or WITH query');
  }
  const where =
    options.where_condition === undefined
      ? ''
      : nonempty(options.where_condition, 'where_condition').trim();
  if (where && (!/^where\s+/i.test(where) || where.includes('\0')))
    invalid('where_condition must start with WHERE');
  // A subquery limits the user expression to a SELECT, including when it begins with WITH.
  const from = query ? '(\n' + query + '\n) AS ' + quote(table ?? 'input') : quote(table!);
  const sql = ('SELECT * FROM ' + from + ' ' + where).trim();
  return async function* ({ baseDir, signal }) {
    const { DatabaseSync } = await import('node:sqlite');
    const db = new DatabaseSync(resolve(baseDir, file), { readOnly: true });
    try {
      db.exec('PRAGMA query_only = ON');
      const statement = db.prepare(sql);
      if (statement.sourceSQL !== sql) invalid('Jdbc expects one statement');
      if (statement.expandedSQL !== sql) invalid('Jdbc query must bind all values directly in the SQL');
      statement.setReadBigInts(true);
      for (const row of statement.iterate()) {
        signal.throwIfAborted();
        yield Object.fromEntries(
          Object.entries(row).map(([key, value]) => [
            key,
            typeof value === 'bigint' && Number.isSafeInteger(Number(value)) ? Number(value) : value,
          ]),
        );
      }
    } finally {
      db.close();
    }
  };
}

function bind(value: unknown, column: string): SQLInputValue {
  if (value === null || typeof value === 'string' || value instanceof Uint8Array) return value;
  if (typeof value === 'bigint' && BigInt.asIntN(64, value) === value) return value;
  if (typeof value === 'boolean') return value ? 1n : 0n;
  if (typeof value === 'number' && Number.isFinite(value)) {
    if (!Number.isInteger(value)) return value;
    if (Number.isSafeInteger(value)) return BigInt(value);
  }
  if (isRow(value) || Array.isArray(value)) return stringifyJson(value);
  throw new SeaTunnelError('JDBC', 'Invalid SQLite value for column ' + column);
}

function makeStatements(db: DatabaseSync, table: string, names: string[], keys: string[], upsert: boolean) {
  const columns = names.map(quote).join(', ');
  const values = names.map(() => '?').join(', ');
  const mutable = names.filter((name) => !keys.includes(name));
  let insert = `INSERT INTO ${table} (${columns}) VALUES (${values})`;
  if (upsert && keys.length) {
    const updates = mutable.map((name) => quote(name) + ' = excluded.' + quote(name)).join(', ');
    insert += ` ON CONFLICT (${keys.map(quote).join(', ')}) DO ${updates ? 'UPDATE SET ' + updates : 'NOTHING'}`;
  }
  const put = db.prepare(insert);
  const update =
    !upsert && mutable.length && keys.length
      ? db.prepare(
          `UPDATE ${table} SET ${mutable.map((name) => quote(name) + ' = ?').join(', ')} WHERE ${conditions(keys)}`,
        )
      : undefined;
  return (row: Row, updateOnly: boolean) => {
    if (Object.keys(row).length !== names.length || names.some((name) => !Object.hasOwn(row, name))) {
      throw new SeaTunnelError('JDBC', 'Expected a consistent set of columns for SQLite writes');
    }
    if (updateOnly) {
      update?.run(...[...mutable, ...keys].map((name) => bind(row[name], name)));
    } else {
      put.run(...names.map((name) => bind(row[name], name)));
    }
  };
}

function conditions(names: string[]) {
  return names.map((name) => quote(name) + ' = ?').join(' AND ');
}

function schemaSQL(table: string, names: string[], keys: string[]) {
  // SQLite columns without affinity preserve both numeric-looking text and exact integers.
  const columns = names.map((name) => quote(name) + (keys.includes(name) ? ' NOT NULL' : ''));
  if (keys.length) columns.push('PRIMARY KEY (' + keys.map(quote).join(', ') + ')');
  return `CREATE TABLE ${table} (${columns.join(', ')})`;
}

export function jdbcSink(options: Options): Sink {
  only(options, [
    ...connectionOptions,
    'database',
    'table',
    'generate_sink_sql',
    'primary_keys',
    'enable_upsert',
    'schema_save_mode',
    'data_save_mode',
  ]);
  const file = databasePath(options);
  if (options.database !== undefined) choice(options.database, 'database', ['MAIN']);
  const name = tableName(options.table);
  if (name.toLowerCase() === checkpoints) invalid('Reserved SQLite checkpoint table');
  const table = quote(name);
  if (!flag(options, 'generate_sink_sql', true)) invalid('SQLite requires generate_sink_sql = true');
  const keys = options.primary_keys === undefined ? [] : fields(options.primary_keys, 'primary_keys');
  if (
    keys.some((key) => key.includes('\0')) ||
    new Set(keys.map((key) => key.toLowerCase())).size !== keys.length
  )
    invalid('Invalid primary_keys');
  const upsert = flag(options, 'enable_upsert', true);
  const schema =
    options.schema_save_mode === undefined
      ? 'CREATE_SCHEMA_WHEN_NOT_EXIST'
      : choice(options.schema_save_mode, 'schema_save_mode', [
          'CREATE_SCHEMA_WHEN_NOT_EXIST',
          'ERROR_WHEN_SCHEMA_NOT_EXIST',
          'RECREATE_SCHEMA',
        ]);
  const mode =
    options.data_save_mode === undefined
      ? 'APPEND_DATA'
      : choice(options.data_save_mode, 'data_save_mode', [
          'APPEND_DATA',
          'DROP_DATA',
          'ERROR_WHEN_DATA_EXISTS',
        ]);

  return async ({ baseDir }) => {
    const { DatabaseSync } = await import('node:sqlite');
    const path = resolve(baseDir, file);
    if (schema === 'ERROR_WHEN_SCHEMA_NOT_EXIST' && !existsSync(path)) {
      throw new SeaTunnelError('JDBC', 'SQLite database does not exist');
    }
    const db = new DatabaseSync(path);
    let active = false;
    let exists = false;

    function start() {
      db.exec('BEGIN IMMEDIATE');
      active = true;
    }
    function commit() {
      db.exec('COMMIT');
      active = false;
    }

    try {
      start();
      exists = !!db
        .prepare("SELECT 1 FROM sqlite_schema WHERE type='table' AND name=? COLLATE NOCASE")
        .get(name);
      if (!exists && schema === 'ERROR_WHEN_SCHEMA_NOT_EXIST')
        throw new SeaTunnelError('JDBC', 'Missing table ' + name);
      if (
        exists &&
        mode === 'ERROR_WHEN_DATA_EXISTS' &&
        db.prepare(`SELECT 1 FROM ${table} LIMIT 1`).get()
      ) {
        throw new SeaTunnelError('JDBC', 'Table already contains data: ' + name);
      }
      if (exists && schema === 'RECREATE_SCHEMA') {
        db.exec('DROP TABLE ' + table);
        exists = false;
      }
      if (exists && keys.length) {
        // Resolve the conflict target before a delete or update could affect multiple records.
        const columns = keys.map(quote).join(', ');
        db.prepare(
          `INSERT INTO ${table} (${columns}) VALUES (${keys.map(() => '?')}) ON CONFLICT (${columns}) DO NOTHING`,
        );
      }
      if (exists && mode === 'DROP_DATA') db.exec('DELETE FROM ' + table);
    } catch (cause) {
      db.close();
      throw cause;
    }

    let restoredOffset = 0;
    let remove: StatementSync | undefined;
    let write: ReturnType<typeof makeStatements> | undefined;
    const writer: Writer = {
      write(row, { kind }) {
        if (kind !== 'INSERT' && !keys.length)
          throw new SeaTunnelError('JDBC', 'CDC writes require primary_keys');
        if (kind === 'UPDATE_BEFORE') return;
        for (const key of keys) {
          if (!Object.hasOwn(row, key) || row[key] == null)
            throw new SeaTunnelError('JDBC', 'Missing or null key ' + key);
        }
        if (kind === 'DELETE') {
          if (!exists) return;
          remove ??= db.prepare(`DELETE FROM ${table} WHERE ${conditions(keys)}`);
          remove.run(...keys.map((key) => bind(row[key], key)));
          return;
        }
        if (!write) {
          const names = Object.keys(row);
          if (
            !names.length ||
            names.some((key) => !key.trim() || key.includes('\0')) ||
            new Set(names.map((key) => key.toLowerCase())).size !== names.length
          ) {
            throw new SeaTunnelError('JDBC', 'Expected distinct named SQLite columns');
          }
          if (!exists) {
            db.exec(schemaSQL(table, names, keys));
            exists = true;
          }
          write = makeStatements(db, table, names, keys, upsert);
        }
        write(row, !upsert && kind === 'UPDATE_AFTER');
      },
      prepare() {
        if (schema === 'RECREATE_SCHEMA' && !exists) {
          throw new SeaTunnelError('JDBC', 'RECREATE_SCHEMA needs an input row to define the columns');
        }
      },
      restore(job, signature) {
        if (mode !== 'APPEND_DATA' || schema === 'RECREATE_SCHEMA') {
          throw new SeaTunnelError(
            'CHECKPOINT',
            'SQLite checkpoints require APPEND_DATA and a stable schema',
          );
        }
        db.exec(
          `CREATE TABLE IF NOT EXISTS ${checkpoints} (name TEXT PRIMARY KEY, signature TEXT NOT NULL, offset INTEGER NOT NULL, digest TEXT NOT NULL)`,
        );
        const saved = db
          .prepare(`SELECT signature, offset, digest FROM ${checkpoints} WHERE name = ?`)
          .get(job);
        if (!saved) return null;
        if (saved.signature !== signature)
          throw new SeaTunnelError('CHECKPOINT', 'Checkpoint signature no longer matches the job');
        if (
          typeof saved.offset !== 'number' ||
          !Number.isSafeInteger(saved.offset) ||
          saved.offset < 0 ||
          typeof saved.digest !== 'string'
        ) {
          throw new SeaTunnelError('CHECKPOINT', 'Invalid SQLite checkpoint');
        }
        restoredOffset = saved.offset;
        return { offset: saved.offset, digest: saved.digest };
      },
      checkpoint(job, signature, offset, digest) {
        const saved = db
          .prepare(
            `INSERT INTO ${checkpoints} (name, signature, offset, digest) VALUES (?, ?, ?, ?)
           ON CONFLICT(name) DO UPDATE SET offset=excluded.offset, digest=excluded.digest
           WHERE signature=excluded.signature AND offset=?`,
          )
          .run(job, signature, offset, digest, restoredOffset);
        if (!saved.changes) throw new SeaTunnelError('CHECKPOINT', 'Checkpoint changed during this run');
        restoredOffset = offset;
        commit();
        start();
      },
      commit,
      abort() {
        if (active) db.exec('ROLLBACK');
        active = false;
      },
      close() {
        db.close();
      },
    };
    return writer;
  };
}
