import { failure, invalid, SeaTunnelError } from './errors.js';
import type { Schema } from './schema.js';
import type { Row } from './types.js';
import { isRow, nonempty, only } from './values.js';

/** The record payload supplied by airbyte-typescript's checkpointDestination. */
export interface AirbyteRecord {
  readonly stream: string;
  readonly namespace?: string | null;
  readonly emitted_at: number;
  readonly data: Row;
}

export type AirbyteRowOptions = {
  /** Add selected envelope fields before schema conversion. */
  readonly metadata?: Readonly<Partial<Record<'stream' | 'namespace' | 'emitted_at', string>>>;
  readonly schema?: Schema;
};

/** Consume one Airbyte checkpoint interval with the pipeline's normal backpressure. */
export async function* airbyteRows(
  records: Iterable<AirbyteRecord> | AsyncIterable<AirbyteRecord>,
  options: AirbyteRowOptions = {},
): AsyncGenerator<Row> {
  only(options, ['schema', 'metadata']);
  const { metadata = {}, schema } = options;
  if (schema !== undefined && (!Array.isArray(schema?.names) || typeof schema.convert !== 'function')) {
    invalid('Expected a schema produced by parseSchema');
  }
  if (!isRow(metadata)) {
    invalid('Expected an Airbyte metadata map');
  }
  only(metadata, ['stream', 'namespace', 'emitted_at']);
  const aliases = new Set<string>();
  const columns = Object.entries(metadata).map(([field, column]) => {
    const alias = nonempty(column, 'Airbyte metadata column');
    if (aliases.has(alias)) {
      invalid('Duplicate Airbyte metadata column ' + alias);
    }
    if (schema && !schema.names.includes(alias)) {
      invalid('Missing Airbyte metadata column in schema: ' + alias);
    }
    aliases.add(alias);
    return { field, alias };
  });

  let index = 0;
  for await (const record of records) {
    index++;
    let row: Row;
    try {
      if (
        !isRow(record) ||
        !isRow(record.data) ||
        typeof record.stream !== 'string' ||
        (record.namespace != null && typeof record.namespace !== 'string') ||
        !Number.isSafeInteger(record.emitted_at)
      ) {
        throw new SeaTunnelError('ROW', 'Expected an Airbyte record payload');
      }
      if (record.file_reference != null) {
        throw new SeaTunnelError('ROW', 'Expected a row without a file reference');
      }
      const data = record.data;
      const extra: Row = Object.create(null);
      for (const { field, alias } of columns) {
        if (Object.hasOwn(data, alias)) {
          throw new SeaTunnelError('ROW', 'Airbyte metadata would replace column ' + alias);
        }
        extra[alias] = record[field] ?? null;
      }
      if (schema) {
        // Read only projected columns when the source has a wide schema.
        const values = schema.names.map((name) => {
          if (Object.hasOwn(extra, name)) {
            return extra[name];
          }
          return Object.hasOwn(data, name) ? data[name] : undefined;
        });
        row = schema.convert(values);
      } else {
        row = { ...data, ...extra };
      }
    } catch (cause) {
      throw failure('ROW', 'Airbyte record ' + index, cause);
    }
    yield row;
  }
}
