# Conduit Connector ClickHouse

## General

ClickHouse connector is one of [Conduit](https://github.com/ConduitIO/conduit) plugins. It provides both, a Source and a
Destination ClickHouse connectors.

Connector uses the [ClickHouse Go driver](https://github.com/ClickHouse/clickhouse-go).

## Prerequisites

- [Go](https://go.dev/) 1.26
- Docker, for the tests (they run against a real ClickHouse server)
- (optional) [golangci-lint](https://github.com/golangci/golangci-lint)

## How to build it

Run `make build`.

## Testing

The acceptance suite and the integration tests run against a real ClickHouse server (`clickhouse/clickhouse-server`),
not a fake. Run `make up` to start one with docker compose, then `make test`. `make test` reads the server URL from
`CLICKHOUSE_URL` (default `clickhouse://default:password@localhost:9000/default`, the compose server). A test that needs
the server fails when `CLICKHOUSE_URL` is unset; set `CLICKHOUSE_SKIP_REAL=1` to skip those tests explicitly. `make down`
removes the server. CI runs the same image as a service container.

`GraphiteMergeTree` is not exercised: it needs a `graphite_rollup` element in the server configuration.

What can happen to ClickHouse while Conduit is not looking, and what the connector does about it, is catalogued in
[docs/external-state.md](docs/external-state.md).

## Source

The ClickHouse Source reads a table as an **append-only tail**: it reads the rows that exist when it starts (the
snapshot), then every row that is inserted afterwards. It does **not** capture updates or deletes of rows it has already
read; an updated `ReplacingMergeTree` row appears only if the application inserts it again, as a new `create` record.
(Earlier versions called this mode "CDC"; it is not change data capture.)

It reads engines of the [MergeTree](https://clickhouse.com/docs/en/engines/table-engines/#mergetree)
and [Log](https://clickhouse.com/docs/en/engines/table-engines/#log) families.

### The ordering guarantee you must declare

The source reads in `(orderingColumn, key columns)` order and remembers the last row it handed out. A row inserted
**with an ordering value at or below a value the source has already read is never read**, and nothing in ClickHouse lets
the connector see that happen (deletes, TTL and merges mask any check). So the source refuses to start until you declare
the guarantee:

```yaml
orderingColumn: id
ordering.guarantee: insert-monotonic
```

`insert-monotonic` means: every row that appears in the table has an ordering value strictly greater than every value this
source has read, including after deletes, TTL and truncation. A wrong declaration is yours. Tables that cannot give it
(late inserts, replica lag, a `DateTime` that two inserts can share, a sequence reset) are not tables this source can read;
use a source that reads the change log instead. Without the declaration `Open` fails with
`CLICKHOUSE_SOURCE_ORDERING_UNDECLARED`.

What the source checks at Open: the ordering and key columns exist and are not `Nullable`; and it logs a warning when the
ordering column is not the leading column of the sorting key (every poll then sorts the table). While running, an empty
poll also checks that the table still has rows at or above the cursor: if it has rows and all of them are below it, the
table was truncated, recreated or restored and the source stops with `CLICKHOUSE_SOURCE_REWOUND` (checked at most every
30 seconds; a table with no rows cannot be told apart from an emptied one).

```
SELECT *
FROM {{table}}
WHERE ({{orderingColumn}}, {{key columns}}, hash(row)) >= (last ordering, last keys, last hash)
ORDER BY {{orderingColumn}}, {{key columns}}, hash(row)
LIMIT {{batchSize}} + rows already handed out that are identical to the last one;
```

Rows that tie on the ordering value are told apart by the key columns, and rows that also tie on the key columns
(a `MergeTree` table keeps both rows after a destination redelivered a record in `plain` mode, and a primary key is not
unique) by a hash of the whole row. Rows identical in every column are counted: a restart skips as many of them as were
handed out before. So a tie that spans a batch boundary or a restart is read in full, and no row is skipped because it
looks like another one.

### Position

The position holds the cursor: the ordering value and the key values of the last row, each with its ClickHouse type and
its text as `toString` prints it (for a `DateTime` or `DateTime64` column, in UTC: local wall-clock text is ambiguous in the hour clocks go back), the hash of that row and how many identical rows were handed out, and the end of the
snapshot while it runs. It also records **which columns the row hash covers** (name and type), and the `orderingColumn`
and key columns it was written for. A column added to the table later is not part of the hash, so adding a column
between a stop and a restart changes nothing. A hashed column that was dropped or changed type, or a changed
`orderingColumn` or `keyColumns`, makes the stored hashes meaningless: `Open` fails with `CLICKHOUSE_POSITION_MISMATCH`
and the position must be reset. Nothing is a JSON number, so `UInt64` and
`Int64` above 2^53 and `DateTime64` keep every digit. It has a version field.

Positions written by earlier versions (`{"lastProcessedValue": ...}`) are read and resumed with the ordering value
**inclusive**: rows that tie with the last value are read again (at-least-once) instead of skipped. On a `Date`,
`DateTime` or `DateTime64` ordering column, v0.1.0 stored the value as an RFC 3339 time with the offset it was read
in; it is converted to the same instant in UTC, at the column's precision, so the resume starts at the same instant. A
version 1 number above 2^53 had been through a float64, and a version 1 time that is not RFC 3339 was not written by
v0.1.0: both are refused with `CLICKHOUSE_POSITION_UNSUPPORTED`; reset the position to read the table again. If the
conversion itself fails on the server or the connection, Open fails with `CLICKHOUSE_POSITION_CONVERSION_FAILED`: retry,
and do not reset the position (with `snapshot: false` a reset skips rows).
`make test-upgrade` checks the upgrade from v0.1.0 with positions v0.1.0 itself wrote: for `UInt64`, `DateTime`
(UTC and Europe/Berlin) and `Date` ordering columns mid-snapshot and during change capture, and for `DateTime64(3)`
mid-snapshot only. v0.1.0 never reaches change capture on a `DateTime64` column with sub-second values: it compares
without the fraction and re-reads the same row forever.

Downgrading is not supported. v0.1.1's source cannot open on any server. v0.1.0 reads a version 2 position as an empty one and
starts over: with `snapshot: true` it reads the whole table again (duplicates), with `snapshot: false` it starts at the
newest row and skips everything in between. To go back to v0.1.0, stop the pipeline and reset its position, and choose
`snapshot: true`.

### Table Name

The metadata of each record is appended by the `clickhouse.table` key with the value of the table name from the
configuration.

### Configuration Options

| name                 | description                                                                                                         | required | example                                        |
|----------------------|---------------------------------------------------------------------------------------------------------------------|----------|------------------------------------------------|
| `url`                | [DSN](https://github.com/ClickHouse/clickhouse-go#dsn) to connect to the database.                                  | **true** | `clickhouse://username:password@host1:9000/database` |
| `table`              | Name of the table that the connector should read.                                                                   | **true** | `table_name`                                   |
| `orderingColumn`     | Column the connector orders by. Must not be `Nullable`. See the guarantee above.                                    | **true** | `id`                                           |
| `ordering.guarantee` | The declaration `insert-monotonic`. Without it the source does not start.                                           | **true** | `insert-monotonic`                             |
| `snapshot`           | whether to read the rows that exist at start before the tail. The default is `true`.                                | false    | `false`, `true`                                |
| `keyColumns`         | Comma-separated list of column names to build the `opencdc.Record.Key` and to break ordering ties. See [key handling](#key-handling). | false    | `id,name`                                      |
| `batchSize`          | Size of rows batch. Min is 1 and max is 100000. The default is 1000.                                                | false    | `100`                                          |

#### Key handling

The `keyColumns` is an optional field. If the field is empty, the system makes a request to the database and uses the
received list of primary key columns of the specified table (in order). If the table does not contain primary keys, the
system uses the value of the `orderingColumn` field as the `keyColumns` value. The key columns must not be `Nullable`.

## Destination

The ClickHouse Destination writes `opencdc.Record`s to a ClickHouse table. What it does with a record depends on
`write.mode`.

| `write.mode` | create, snapshot | update, delete | A record redelivered after a crash |
|---|---|---|---|
| `plain` | one batched `INSERT` per run of records | refused: `CLICKHOUSE_ENGINE_UNSUPPORTED_OP`, nothing is acknowledged | inserted again: a `MergeTree` table can hold duplicates |
| `mutation` | as `plain` | `ALTER TABLE ... UPDATE/DELETE ... SETTINGS mutations_sync = 2`: the record is acknowledged after the mutation is applied | same state (a mutation by key is idempotent) |
| `versioned` | an insert with the version | an insert with the version, and `is_deleted = 1` for a delete | same version, collapsed at merge |
| `auto` (default) | `versioned` for a `ReplacingMergeTree` table when `version.column` is set, otherwise `plain` | | |

`mutation` mode is for low-rate corrections: ClickHouse mutations rewrite data parts, and the documentation calls them
"a heavy operation not designed for frequent use". Use `versioned` with a `ReplacingMergeTree(version, is_deleted)`
table for change streams, and read it with `FINAL`.

**Ordering within a key is preserved.** A run of consecutive creates is sent as one `INSERT` block. That block is sent
and awaited before the next update or delete is issued, and a mutation is awaited before the next run starts, so the
records of one key reach ClickHouse in arrival order whatever the batching.

**`versioned` mode and the version.** The version is not the wall clock and not `opencdc.readAt` (the SDK stamps it
again every time a record is read). It is a value the source provides, monotonic per key and identical every time the
same change is read, such as a row version or a log sequence number: `version.from: payload:<column>` reads a payload
field, `version.from: metadata:<key>` a metadata value. It is converted to the type of `version.column` exactly
(a `UInt64` is never routed through a float). A record without it is refused with `CLICKHOUSE_VERSION_UNDEFINED`. A
re-snapshot after a restart carries versions at or below the stored rows, so it cannot overwrite newer rows. Check
that your source writes such a value: Kafka offsets are per partition and are not an order across partitions.
An upsert must carry every column that has no `DEFAULT`; otherwise it would reset that column when it replaces the
previous version (`CLICKHOUSE_SCHEMA_DRIFT`).

### Values (invariant 6)

Every value is stored exactly or the write fails with a coded error; nothing is rounded, truncated or coerced:

* Integers and decimals are read from the record without going through `float64` (`Int64`/`UInt64` above 2^53,
  `Decimal(P, S)`). A value outside the column's range, an integer column given `1.5`, or a decimal with more
  fractional digits than the scale is `CLICKHOUSE_VALUE_UNSUPPORTED`.
* `DateTime64(n)` keeps its fractional digits; more digits than `n`, or fractions in a `DateTime`, are refused. A time
  string carries its own offset, so `2024-01-01T10:00:00+05:00` is stored as `05:00:00` UTC. Times without an offset are
  read as UTC. A number is accepted as unix seconds for `DateTime` only.
* A string into a number column (or the reverse) is refused, not converted.
* A null for a column that is not `Nullable` is `CLICKHOUSE_NULL_VIOLATION`; the driver would store the type's zero.
* A field that is not a column is `CLICKHOUSE_SCHEMA_DRIFT` (the table is described again once first, so a column added
  while running is picked up). The connector never adds, renames or drops columns.
* `Array(T)`, `Map(K, V)` and `Nullable(T)` of the types above are supported. Other column types (`Tuple`, `JSON`,
  `Nested`, ...) are refused with `CLICKHOUSE_VALUE_UNSUPPORTED`.

* A time outside the column's range is refused, not wrapped (`Date` 1970-01-01 to 2149-06-06, `DateTime` to 2106-02-07,
  `Date32` and `DateTime64` 1900-01-01 to 2299-12-31).
* A record that leaves out a column is `CLICKHOUSE_COLUMN_MISSING`: ClickHouse would store `0`, `''` or 1970-01-01. A
  `Nullable` column with no value is `NULL`. A column with a `DEFAULT` is refused too, unless `columns.useDefaults: true`
  leaves it out of the insert so the server applies the default.
* In `mutation` mode an `update` for a key with no row is `CLICKHOUSE_ROW_NOT_FOUND` (an `ALTER TABLE ... UPDATE`
  reports no affected rows and would store nothing). A `delete` of a missing key is fine (a redelivered delete).

### Table engines

The destination opens only tables whose engine stores what the server acknowledged: the `MergeTree` family (Replicated and
Shared included) and the `Log` family. `Null` (drops rows), `Memory`, `Buffer`, `Set` and `Join` (memory), `Distributed`
(forwards to shards; a dead shard acknowledged and stored nothing in a reviewer's run), views and the external engines
(`URL`, `File`, `S3`, `Kafka`, ...) are refused at Open with `CLICKHOUSE_ENGINE_UNSUPPORTED_OP`, for `table` and for every
table in `tables.allowed`. Write to the `MergeTree` table behind them.

### Table Name

If a record contains a `clickhouse.table` property in its metadata, it is written to that table only when the table is
the configured one or is listed in `tables.allowed`; any other name is `CLICKHOUSE_TABLE_NOT_ALLOWED`, because the column
types the connector loaded belong to the configured table. Column types are loaded per table.

### Configuration Options

| name                 | description                                                                                                                                | required | example                                                  |
|----------------------|--------------------------------------------------------------------------------------------------------------------------------------------|----------|----------------------------------------------------------|
| `url`                | [DSN](https://github.com/ClickHouse/clickhouse-go#dsn) to connect to the database.                                                         | **true** | `clickhouse://username:password@host1:9000/database`     |
| `table`              | Name of the table that the connector should write to.                                                                                      | **true** | `table_name`                                             |
| `keyColumns`         | Comma-separated list of column names used to locate a row when a record has no key (`mutation` mode).                                      | false    | `id,name`                                                |
| `write.mode`         | `auto` (default), `plain`, `mutation` or `versioned`. See above.                                                                           | false    | `versioned`                                              |
| `version.column`     | The version column of the `ReplacingMergeTree` table (first engine argument). Checked against the engine at Open.                          | versioned | `version`                                               |
| `version.from`       | Where a record's version comes from: `payload:<column>` or `metadata:<key>`.                                                               | versioned | `payload:version`                                       |
| `deleted.column`     | The `is_deleted` column (second engine argument). Needed to write delete records in `versioned` mode.                                      | false    | `is_deleted`                                             |
| `tables.allowed`     | Tables, besides `table`, that the `clickhouse.table` metadata may name.                                                                    | false    | `other_table`                                            |
| `mutation.timeout`   | Longest wait for one mutation in `mutation` mode. Past it the record is not acknowledged (`CLICKHOUSE_MUTATION_NOT_APPLIED`). Default 5m.  | false    | `5m`                                                     |

#### Key Handling

If the `opencdc.Record.Key` is empty, it is formed from `opencdc.Record.Payload` data by the comma-separated `keyColumns`
list of keys (for update operations only). A null key value is refused: a mutation on it would match no row.

### Error codes

`CLICKHOUSE_TABLE_NOT_FOUND`, `CLICKHOUSE_ENGINE_UNSUPPORTED_OP`, `CLICKHOUSE_VERSION_UNDEFINED`,
`CLICKHOUSE_VALUE_UNSUPPORTED`, `CLICKHOUSE_NULL_VIOLATION`, `CLICKHOUSE_SCHEMA_DRIFT`, `CLICKHOUSE_TABLE_NOT_ALLOWED`,
`CLICKHOUSE_MUTATION_NOT_APPLIED`, `CLICKHOUSE_CONFIG_INVALID`, `CLICKHOUSE_COLUMN_MISSING`, `CLICKHOUSE_ROW_NOT_FOUND`. Each coded error names the parameter it concerns and a fix. Errors from the ClickHouse driver or server are passed through and carry no code.

### Upgrading from earlier versions

Before this version `update` and `delete` records on a table whose engine could not take them were logged and
acknowledged, and on `MergeTree` tables the mutation was asynchronous. Now `write.mode` defaults to `auto`: `plain` for
a table without `version.column`, which refuses update and delete records. To keep applying them on a `MergeTree`
table set `write.mode: mutation`; to resolve changes by version use `versioned`.

## Known limitations

Creating a Source or Destination connector will fail if the table does not exist or if the user does not have permission
to work with the specified table.
