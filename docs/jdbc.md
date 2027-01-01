# Jdbc with SQLite

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

Run a local SQLite transfer with Node.js 22.15+ and the built-in `node:sqlite` module. Each `jdbc:sqlite:`
URL names a database file. Relative paths use the job's base directory. The optional `driver` and `dialect`
settings accept `org.sqlite.JDBC` and `SQLite`.

## Write and read a table

Save the first job as `write.conf` and the second as `read.conf` in the same folder. Run
`seatunnel-ts --config write.conf`, then `seatunnel-ts --config read.conf`. Repeating the write keeps one
record per customer.

```hocon
source {
  FakeSource {
    schema { fields { id = int, name = string } }
    rows = [
      { kind = INSERT, fields = [1, "Jules"] },
      { kind = INSERT, fields = [2, "Toni"] },
      { kind = UPDATE_AFTER, fields = [1, "Julia"] }
    ]
  }
}
sink {
  Jdbc {
    url = "jdbc:sqlite:shop.db"
    generate_sink_sql = true
    table = "customers"
    primary_keys = ["id"]
  }
}
```

```hocon
source {
  Jdbc {
    url = "jdbc:sqlite:shop.db"
    query = "SELECT id, name FROM customers ORDER BY id"
  }
}
sink { Console {} }
```

The reader prints Julia and Toni in ID order.

## Read options

Use `table_path = "customers"` or `table_path = "main.customers"` for a table scan. Use `query` for a
single, self-contained SQLite `SELECT`, optionally starting with a `WITH` clause. When combined, the query
supplies the rows and `table_path` names the result. Add `where_condition = "WHERE id > 5"` for a filter on
either result. Each read opens a read-only connection and streams a bounded snapshot.

## Write options

The local sink generates parameterized statements from `table` and the incoming field names.
`generate_sink_sql` defaults to `true` and `database` to `main`. Use a consistent set of columns for inserts
and updates. SQLite stores numeric values, UTF-8 text, bytes and null directly. Booleans become 1 or 0, and
nested objects and arrays become JSON text. Integer reads return numbers in the safe integer range and
`bigint` for larger signed 64-bit values.

| Option                                            | Behavior                                                                                                                                    |
| ------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------- |
| `schema_save_mode = CREATE_SCHEMA_WHEN_NOT_EXIST` | The default creates a table on the first insert or update. Columns use SQLite's dynamic typing to preserve the type of each value.          |
| `schema_save_mode = ERROR_WHEN_SCHEMA_NOT_EXIST`  | Require a pre-existing table. This is useful for explicit SQL types, indexes and constraints.                                               |
| `schema_save_mode = RECREATE_SCHEMA`              | Replace the table using the first insert or update for its column names. Empty input leaves the original table intact and reports an error. |
| `data_save_mode = APPEND_DATA`                    | The default keeps existing rows and applies incoming changes.                                                                               |
| `data_save_mode = DROP_DATA`                      | Clear the data, retaining the existing table definition.                                                                                    |
| `data_save_mode = ERROR_WHEN_DATA_EXISTS`         | Require an empty or new table.                                                                                                              |

### Change events

Use `primary_keys` for CDC or repeatable imports. Each key must be present and non-null. For an existing
table, the configured keys must match a primary key or unique constraint. The default `enable_upsert = true`
merges `INSERT` and `UPDATE_AFTER` by key, applies `DELETE` by key, and skips `UPDATE_BEFORE`. With
`enable_upsert = false`, inserts use plain SQL inserts and updates affect matching rows. Keyless writes
accept inserts.

### Transactions and recovery

A job uses one SQLite sink, committing its schema and row changes together after other sinks commit. A
failed job rolls back the active transaction. A batch job can read and write separate tables in the same
database.

For incremental recovery, set `job.name` and `checkpoint.rows` or `checkpoint.interval` in `env`. Use an
ordered, replayable source and an append or upsert sink. Each checkpoint commits its input position, digest
and rows together. On restart, the engine verifies the committed input prefix before applying new rows. Keep
the reserved `__seatunnel_checkpoints` table with the output database and use separate files for
checkpointed SQLite reads and writes.

Give each checkpointed job its own output table. SQLite keeps three small triggers on that table to track
inserts, updates and deletes between commits. A writer commits its changes and clears its marker together.
The update trigger keeps a reference to each column so SQLite protects it from `DROP COLUMN`. Use a fresh
table for schema migrations. An external edit, a changed table definition, a missing trigger or a
replacement table raises `CHECKPOINT` on restart. Restore the database from a consistent backup to resume
that position. Other tables can continue to receive writes.

### Upgrade a checkpointed job

The typed checkpoint format distinguishes raw bytes from Base64 text, bigints from numbers and dates from
timestamp strings, including nested fields. To upgrade an earlier checkpoint, keep a backup, choose a new
`job.name` and a fresh output table, then replay the complete ordered input. Compare the results before
switching readers to the new table. Keep the table, triggers and checkpoint metadata together in backups.

See the Apache SeaTunnel 3.1.0
[Jdbc source](https://seatunnel.apache.org/docs/3.1.0/connectors/source/Jdbc/) and
[Jdbc sink](https://seatunnel.apache.org/docs/3.1.0/connectors/sink/Jdbc/) for the upstream options.
