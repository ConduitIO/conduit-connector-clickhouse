# External-state failures

What can happen to ClickHouse while Conduit is not looking, what the connector
did about it before the certification work, and which change makes it fail
closed. Audited on 2026-12-08 against `clickhouse/clickhouse-server:25.3`
(25.3.14.14): the connector was driven through the SDK against a real server
started with `make up`.

Each row says what the connector did, what it does now and the test that proves
it, against the real server. A gap is never resolved by documenting it: it is
fixed, or the connector refuses to continue with a coded error. Changes: C1
(migration), C2 (destination), C3 (source), C4 (verification suite, still to
come: replica failover, quorum, server restart, kill -9 chaos, upgrade test).

## Destination

| Case | Before | Status | Test |
|---|---|---|---|
| `update` or `delete` record, table engine without mutations (`Log`, `TinyLog`, `StripeLog`, `Memory`) | `Write` logged a warning and acknowledged the record: the change was dropped (CD-1). The old `TestDestination_Write_successCheckEngines` asserted exactly that (`n == 1`, nil error, for `Log`) | **fixed in C2**: `CLICKHOUSE_ENGINE_UNSUPPORTED_OP`, nothing acknowledged; `write.mode: mutation` on such a table fails at Open | `TestDestination_EngineWithoutMutations` |
| `update` or `delete` record, `Replicated*MergeTree` table | engines were matched by exact name and `ReplicatedMergeTree` was not in the list, so every update and delete on a Replicated table was dropped | **fixed in C2**: the family is detected by the `MergeTree` suffix | `TestSupportsMutations` (predicate), `TestDestination_EngineWithoutMutations`. Not run against a Replicated table: it needs ClickHouse Keeper, which the compose and CI servers do not have |
| Table missing at Open | destination `scan table engine: sql: no rows`, source an uncoded statement error | **fixed in C1**: `CLICKHOUSE_TABLE_NOT_FOUND` | `TestDestination_Open_tableDoesNotExist`, `TestSource_Read_tableDoesNotExist` |
| Mutation (`ALTER TABLE ... UPDATE/DELETE`) is asynchronous | the statement returned before the mutation applied; ack preceded the change (CD-2). Verified on 25.3.14.14 with merges stopped: the statement returned, `SELECT` still gave the old value, `system.mutations` showed `is_done=0, parts_to_do=1` | **fixed in C2**: `SETTINGS mutations_sync = 2`; a mutation that does not finish within `mutation.timeout` is `CLICKHOUSE_MUTATION_NOT_APPLIED` and not acknowledged | `TestDestination_MutationMode`, `TestDestination_MutationNotAcknowledgedWhilePending` (merges stopped: Write fails, mutation stays queued, `SYSTEM START MERGES`, redelivery applies it) |
| Redelivery after a crash, plain inserts | duplicates in a `MergeTree` table (CD-3) | **contract**: `plain` inserts again; `versioned` collapses at merge; `mutation` is idempotent by key. There is no `insert_deduplication_token`: batch boundaries change after a restart, so a redelivered batch is a different block | `TestDestination_VersionedMode` (redelivery), `TestDestinationVersioned_RandomOpsMatchModel` (random suffix redelivered) |
| Insert batched across an update or delete of the same key | n/a (one statement per record) | runs are flushed and awaited before the next mutation | `TestDestinationOrdering_RandomOpsMatchModel` (rapid, real server). With the writer reordered to insert first it fails: `table = [1:a 3:a], model = [1:a 3:m]` |
| `versioned` with no `version.from`, wrong `version.column`, or a record without the version | n/a | `CLICKHOUSE_VERSION_UNDEFINED` / `CLICKHOUSE_CONFIG_INVALID`; no wall-clock fallback | `TestDestination_VersionedUndefinedVersionRefused` |
| `versioned`: re-snapshot or re-read after a restart carries older values | n/a | an older version cannot overwrite a newer row or resurrect a deleted one | `TestDestination_VersionedMode` |
| Numbers above 2^53, decimals | passed through `float64` (CD-4) | **fixed in C2**: exact or `CLICKHOUSE_VALUE_UNSUPPORTED` | `TestDestination_ValuesAreExactOrRefused`, `TestDestination_FloatNeverRoundsInt` |
| `DateTime64(n)` precision, time zone strings | fractional seconds dropped, string offsets ignored (CD-5) | **fixed in C2** | `TestDestination_ValuesAreExactOrRefused` |
| Null into a non-`Nullable` column | the driver stores the zero value: `clickhouse-go` `Int32.AppendRow(nil)` appends `0` (read in `lib/column/column_gen.go`) | **fixed in C2**: `CLICKHOUSE_NULL_VIOLATION` | `TestDestination_ValuesAreExactOrRefused` |
| Record metadata `clickhouse.table` names another table | written to that table with the configured table's column types (CD-6) | **fixed in C2**: refused unless in `tables.allowed`; column types are loaded per table | `TestDestination_MetadataTable` |
| `Array(T)` column | the value was wrapped in `clickhouse.ArraySet`, which nests it (`[[1,2,3]]`): `Type mismatch in IN or VALUES section. Expected: Int32. Got: Array` (CD-8, verified) | **fixed in C2**: typed slices through the driver's batch insert | `TestDestination_ValuesAreExactOrRefused` (`Array(Int32)`, `Array(Nullable(String))`, `Map(String, Int32)`) |
| `DateTime`/`Date`/`Date32`/`DateTime64` value outside the column's range | the driver wrapped it silently: `Date` 2200-01-01 stored as 2020-07-27, `DateTime64(3)` 2400-01-01 as 1900-01-01 (reviewer, real 25.3 server) | **fixed**: `CLICKHOUSE_VALUE_UNSUPPORTED` with the range | `TestDestination_TimeOutOfRangeRefused`, `TestTimeRange` |
| Table engine that acknowledges an insert it does not store: `Null` (drops), `Buffer` (memory, lost on kill -9), `Memory`, `Set`, `Join`, `Distributed` to a dead shard (0 rows), `URL`/`File`/external | acknowledged (plain mode) | **fixed**: refused at Open (`CLICKHOUSE_ENGINE_UNSUPPORTED_OP`) for `table` and `tables.allowed`; only the MergeTree and Log families are opened. `Distributed` is covered by the unit predicate only: the compose and CI servers have no cluster to create one | `TestDestination_NonDurableEnginesRefused` (Null, Memory, Buffer, Set, Join, URL), `TestDurableEngine` |
| `update` for a key with no row (mutation mode) | `ALTER TABLE ... UPDATE` matched nothing, stored nothing, acknowledged | **fixed**: `CLICKHOUSE_ROW_NOT_FOUND`; a delete of a missing key stays a no-op | `TestDestination_MutationUpdateOfMissingRowRefused` |
| Record lacks a column (no value for `name String`, `n Int32 DEFAULT 7`) | stored `''` / the DEFAULT / 0 | **fixed**: `CLICKHOUSE_COLUMN_MISSING`; `Nullable` is NULL; a DEFAULT only with `columns.useDefaults` | `TestDestination_MissingColumnsRefused` |
| Server or profile forces `async_insert=1` | acknowledged before stored | the insert overrides it per statement | `TestDestination_AsyncInsertProfileDoesNotAckEarly` (URL `async_insert=1&wait_for_async_insert=0`: 20 rows present when `Write` returns; with the override removed the test fails) |
| One statement per record | N statements per batch (CD-7) | a run of creates is one block | `TestDestination_BatchIsOneInsert` (200 records, one active part) |
| Record cannot be converted in the middle of a batch | n/a | the records before it are inserted and acknowledged, it and the rest are not | `TestDestination_PartialBatchAcknowledgesPrefix` |
| Column added while running | the cached types made an unknown column fail loudly | the table is described again once; found: written; not found: `CLICKHOUSE_SCHEMA_DRIFT` | `TestDestination_TableAlteredWhileRunning` |
| Table dropped and recreated with other types while running | `INSERT` fails (loud); cached types stale | the cache is dropped on any failed write; the next write describes again | `TestDestination_TableAlteredWhileRunning` |
| `async_insert` enabled in the server profile | an insert could return before the data was durable | inserts are sent with `async_insert = 0` | covered by the setting; no test can force a profile here |
| Writer process killed with SIGKILL, restarted from the last acknowledged record | n/a | zero loss; `plain` may hold duplicates (none observed in the runs below), `versioned` collapses to one row per key | `TestDestinationChaos_KillMinus9`: 200000 records in batches of 1000, writer killed at random instants (3 kills per mode in a local run, the test requires at least 3), every id present, `FINAL` exactly 200000 rows in versioned mode |
| Suite v2 (SDK acceptance revision 2.0.1, 33 cases) against the real server | v1 only | **passes** in three write modes (plain, mutation, versioned); 29 subtests are skipped, each with its reason in `docs/acceptance.md`, including the suite's ordering-per-key and schema-evolution cases, which are not run (stated there as gaps; the property tests cover the ordering guarantee) | `TestAcceptanceV2` |
| Replica lag or failover to a replica behind | out of the connector's control | open, C4 (needs a two-node compose) | `TestDestinationExternalState_ReplicaFailover` (C4) |
| Privilege revoked, quorum not reached, server restart mid-batch | statement error (loud); the batch is retried from the failed record | unchanged, C4 adds the tests | C4 |

## Source

| Case | Before | Status | Test |
|---|---|---|---|
| `Open` with no position | **failed on every real server**: the latest-value query was built with `String()`, which leaves `LIMIT ?` in the statement (`Syntax error ... failed at position 85 (?)`) | fixed in C1 | `TestSource_Read_tableHasNoData` fails without the fix |
| `Teardown` while the SDK's read goroutine is in `Read` | data race on the iterator (SDK v0.18.1 does not wait for the read goroutine) | fixed in C1 | `TestTeardownRacesRead` |
| Ordering ties at a batch boundary | rows tying with the last row of a batch were skipped (`WHERE ordering > last`, CS-1) | **fixed in C3**: tuple cursor `(ordering, keys)` | `TestSourceResume_TiedOrdering` (five rows tie on the ordering value, batch size 2; also resumed in the middle of the tie). With the cursor reduced to the ordering value it fails: `read [1 2], want [1 2 3 4 5]` |
| Rows identical on the ordering and key columns, or in every column (a `MergeTree` table after a `plain` redelivery, or a primary key that is not unique) | all but the first were skipped: `(ordering, key) > last` cannot step over a row that equals the cursor. Found by the SDK acceptance suite v2 (DST-04) reading back a destination that held replayed rows | **fixed in C3**: a hash of the whole row is the last element of the cursor, and the position counts identical rows handed out | `TestSourceResume_RowsIdenticalOnTheCursorColumns`: 8 rows, 4 identical and 2 differing only in a non-key column; read 4 without the fix, all 8 with it, and a resume after each record delivers exactly the rest |
| `ADD COLUMN`, `DROP COLUMN`, `MODIFY COLUMN`, or changed `keyColumns` between a stop and a restart | (a row hash over every current column changed for every row on `ADD COLUMN`: a restart skipped 11 of 40 rows in a reviewer's run on 25.3) | **fixed**: the position records the hashed columns (name, type) and the ordering and key columns; `ADD COLUMN` changes nothing; a dropped or retyped hashed column, or other `keyColumns`, is `CLICKHOUSE_POSITION_MISMATCH` | `TestSourceResume_AddColumnWhileStopped` (read 24 instead of 20 with the hash over the current columns), `TestSourceExternalState_HashSpecMismatch` |
| Row inserted below the cursor (late insert, replica lag, same-second `DateTime`) | never read (CS-1); no check can see it soundly: deletes, TTL and merges mask a count | **refused at Open without the declaration** `ordering.guarantee: insert-monotonic`: `CLICKHOUSE_SOURCE_ORDERING_UNDECLARED`. A violation of the declaration is the declarer's and stays undetected, stated in the README | `TestSourceExternalState_OrderingUndeclaredRefused`, `TestSourceExternalState_LateRowNotClaimedDetected` (asserts the late row is still skipped, so the limitation stays visible) |
| Table truncated or recreated while running | cursor ahead of the data; new rows below it skipped | **fixed in C3** when the table has rows and all are below the cursor: `CLICKHOUSE_SOURCE_REWOUND`. A table with no rows cannot be told apart from an emptied one | `TestSourceExternalState_TableTruncated` |
| Position round trip of `Int64`/`UInt64` above 2^53 and `DateTime64` | JSON `any` through `float64`: precision lost (CS-2) | **fixed in C3**: typed position, text values, version field | `TestSourcePosition_TypedRoundTrip` (`UInt64` near 2^64 and `Int64` 2^53+1), `TestSourcePosition_DateTime64Ordering` (rows one microsecond apart), `TestPosition_RoundTrip` |
| Position written by an earlier version | `{"lastProcessedValue": ...}` | resumes with the ordering value **inclusive** (rows that tie are read again, none skipped); a number above 2^53 is `CLICKHOUSE_POSITION_UNSUPPORTED`; a newer position version is refused | `TestSourceResume_LegacyPosition`, `TestLegacyText`, `TestParseSDKPosition_Legacy` |
| Nullable ordering or key column, unknown column | undefined | `CLICKHOUSE_CONFIG_INVALID` at Open | `TestSource_NullableOrderingRefused` |
| Updates and deletes in the table | never seen: the mode is an append-only tail, not CDC (CS-3) | renamed in the README, the spec and the log; behaviour unchanged by design | n/a |
| Result set not closed between polls | cursor and connection leak per poll (CS-4) | fixed in C3 | `TestSource_ClosesResultSets` |
| `rows.Err()` after a failed poll | ignored: a broken stream looked like "no more rows" | fixed in C3 | covered by the iterator's error paths |

## Not covered

`GraphiteMergeTree` (needs a `graphite_rollup` element in the server
configuration, which the compose and CI servers do not have), Distributed and
Merge tables as sources, and ClickHouse Cloud.
