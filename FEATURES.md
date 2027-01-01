# Feature guide

[Project overview](README.md) · [Quick start](README.md#quick-start) · [CLI](README.md#command-line) · [Guide](GUIDE.md)

SeaTunnel TypeScript runs local jobs with a Node.js API and CLI. Its compatibility target is the
[Apache SeaTunnel 3.1.0](https://seatunnel.apache.org/docs/3.1.0/introduction/concepts/config/) job model.

| Area                                   | Implemented scope                                                                                                                                       |
| -------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [Job files](docs/config.md)            | HOCON job syntax, ordered plugin blocks, named variables, strict JSON files, in-memory configuration                                                    |
| [Execution](GUIDE.md)                  | Single-process batch and streaming, fan-out, union, serial writes with backpressure, cancellation, metrics, plugin factories                            |
| [Sources](GUIDE.md#generate-test-data) | FakeSource, Memory, LocalFile, Http, Jdbc for SQLite                                                                                                    |
| Sinks                                  | Console JSON Lines, Memory, LocalFile and transactional SQLite Jdbc                                                                                     |
| [LocalFile](docs/files.md)             | Streaming CSV, text, JSON Lines, [Arrow IPC](docs/files.md#exchange-arrow-ipc-streams) with CDC and Parquet, projection, partitions, staged publication |
| [HTTP](docs/http.md)                   | GET, JSON POST, page numbers, cursors, response limits, deadlines                                                                                       |
| [Transforms](docs/transforms.md)       | FieldMapper, FieldRename, Copy, Filter, Replace, Split, RegexExtract, JsonPath, DataValidator, FilterRowKind, RowKindExtractor                          |
| [Sql](docs/sql.md)                     | Single-row SELECT, projections, predicates, arithmetic, text, conditionals, casts and decimal scale                                                     |
| [Recovery](docs/jdbc.md)               | SQLite transactions, CDC by primary key, replay-verified checkpoints and custom writer hooks                                                            |

The local runner operates independently of a JVM or cluster. Distributed scheduling, cluster management and
the wider Java connector catalog belong to the upstream distribution. Use the plugin API to connect more
systems. Before opening built-in connectors, configuration checks identify plugins and options that need a different configuration.

## Local verification

Use Node.js 22.15+ with npm. Run `npm ci` once in the checkout.

| Command                  | What it exercises                                                                         |
| ------------------------ | ----------------------------------------------------------------------------------------- |
| `npm run demo`           | HOCON and typed versions of a paid-order pipeline                                         |
| `npm run check`          | Formatting, compilation, strict type contracts, runtime tests and a fresh package install |
| `npm run test:coverage`  | Local V8 coverage of the compiled library                                                 |
| `npm run test:stress`    | A CSV to JSON Lines job and a Parquet round trip with a limited V8 heap                   |
| `npm run test:reference` | Live comparison with Apache SeaTunnel 3.1.0 Java using Maven and JDK 17+                  |

The reference command downloads the upstream transform dependencies on its first run. It compares row
values, field order, row kinds and filtered records across all twelve transforms. The Java harness stays in
the development checkout. The npm archive contains the TypeScript build, declarations, examples and guides.
