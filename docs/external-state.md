# External-state failures

What can happen to ClickHouse while Conduit is not looking, what the connector
did about it before the certification work, and which change makes it fail
closed. Audited on 2026-12-08 against `clickhouse/clickhouse-server:25.3`
(25.3.14.14): the connector was driven through the SDK against a real server
started with `make up`.

Status column: **gap** means the connector still loses, duplicates or alters a
record in that case at this commit and a named change fixes it; **verified**
means a test against the real server shows the current behaviour. A gap is
never resolved by documenting it. Each row names the change that closes it
(C2 destination, C3 source, C4 verification suite).

## Destination

| Case | Before | Status | Closed by | Test |
|---|---|---|---|---|
| Table missing at Open (dropped, renamed, never created, or invisible to the user) | the source failed with an uncoded statement error, the destination with `scan table engine: sql: no rows` | fixed here | this change (C1): `CLICKHOUSE_TABLE_NOT_FOUND` | `TestSource_Read_tableDoesNotExist`, `TestDestination_Open_tableDoesNotExist` |
| `update` or `delete` record, table engine without mutations (`Log`, `TinyLog`, `StripeLog`, `Memory`, `Null`) | `Write` logs a warning and acks the record: the change is dropped (CD-1). The existing `TestDestination_Write_successCheckEngines` asserts exactly that (`n == 1`, nil error, for `Log`) | **gap** | C2: `CLICKHOUSE_ENGINE_UNSUPPORTED_OP` | `TestDestinationExternalState_EngineNoMutations` |
| `update` or `delete` record, `Replicated*MergeTree` table | the engine name `ReplicatedMergeTree` is not in the connector's allow-list, so the table counts as "no mutations" and every update and delete is dropped | **gap** (found while reading `checkSupportMutations`; the allow-list is by exact name) | C2: engine family detected by `MergeTree` suffix | `TestDestinationExternalState_EngineNoMutations` |
| Mutation (`ALTER TABLE ... UPDATE/DELETE`) is asynchronous | the statement returns before the mutation is applied; ack precedes the change (CD-2). Real server, merges stopped: `ALTER TABLE p1 UPDATE v='z' WHERE id=1` returned, `SELECT v` still gave `a`, `system.mutations` showed `is_done=0, parts_to_do=1`; after `SYSTEM START MERGES` the value became `z` | **gap**, verified on 25.3.14.14 | C2: `mutations_sync = 2` | `TestDestinationExternalState_MutationFails`, `TestDestinationChaos_KillAfterMutationAck` |
| Redelivery after a crash, plain inserts | duplicates in a `MergeTree` table (CD-3) | **gap** (contract under `write.mode: plain`) | C2 states the contract per `write.mode` | `TestDestinationRedelivery_Plain`, `..._Versioned` |
| Numbers above 2^53, decimals | pass through `float64` (CD-4) | **gap** | C2: exact or `CLICKHOUSE_VALUE_UNSUPPORTED` | `TestDestinationValues_*` |
| `DateTime64(n)` precision, time zone strings | fractional seconds dropped, string offsets ignored (CD-5) | **gap** | C2 | `TestDestinationValues_*` |
| Record metadata `clickhouse.table` names another table | written to that table with the configured table's column types (CD-6) | **gap** | C2: refused unless allow-listed | `TestDestinationExternalState_MetadataTable` |
| `Array(T)` column | the value is wrapped in `clickhouse.ArraySet` (CD-8); the same wrapper fails in a plain `INSERT ... VALUES (?)` with `Type mismatch in IN or VALUES section. Expected: Int32. Got: Array` in the source test's own insert | **gap** (suspected, premise partly checked) | C2 | `TestDestinationValues_Arrays` |
| Table dropped and recreated while running | `INSERT` fails (loud); column types are cached at Open | open | C4 | `TestDestinationExternalState_TableRecreated` |
| Column type changed or column added or dropped | cached types used for conversion; unknown column fails (loud) | open | C2 + C4 | `TestDestinationExternalState_ColumnModified`, `..._ColumnAdded` |
| Replica lag or failover to a replica behind | out of the connector's control | documented, `insert_quorum` guidance | C4 | `TestDestinationExternalState_ReplicaFailover` |
| Privilege revoked, quorum not reached, server restart mid-batch | statement error (loud), the batch is retried from the failed record | unchanged, coded | C4 | `TestDestinationExternalState_PrivilegeRevoked`, `..._QuorumFails`, `..._ServerRestart` |

## Source

| Case | Before | Status | Closed by | Test |
|---|---|---|---|---|
| Source `Open` with no position and `snapshot: true` or `false` | **failed on every real server**: the latest-value query was built with `String()`, which leaves `LIMIT ?` in the statement, and ClickHouse answered `Syntax error ... failed at position 85 (?)`. The unit tests used mocks and never ran it | fixed here | this change (C1) | `TestSource_Read_tableHasNoData` and the acceptance suite fail without it (reverting the fix: `--- FAIL: TestSource_Read_tableHasNoData`) |
| `Teardown` while the SDK's read goroutine is in `Read` | data race on the iterator (SDK v0.18.1 does not wait for the read goroutine) | fixed here | this change (C1), iterator guarded by a mutex | `TestTeardownRacesRead` |
| Ordering ties at a batch boundary | rows tying with the last row of a batch are skipped (CS-1) | **gap** | C3: tuple cursor | `TestSourceResume_TiedOrdering` |
| Row inserted below the cursor (late insert, replica lag, same-second `DateTime`) | never read (CS-1) | **gap**; no detector can see it soundly | C3: the source refuses to start without `ordering.guarantee: insert-monotonic` | `TestSourceExternalState_OrderingUndeclaredRefused` |
| Table truncated or recreated | cursor ahead of the data, new rows below it skipped | **gap** | C3: `CLICKHOUSE_SOURCE_REWOUND` | `TestSourceExternalState_TableTruncated` |
| Position round trip of `Int64`/`UInt64` above 2^53 and `DateTime64` | goes through JSON `any`, precision lost (CS-2) | **gap** (suspected) | C3: typed position | `TestSourcePosition_TypedRoundTrip` |
| Updates and deletes in the table | never seen: the mode is an append-only tail, not CDC (CS-3) | naming | C3 | n/a |
| Result set not closed between polls | cursor and connection leak per poll (CS-4) | **gap** (resource) | C3 | `TestSource_ClosesResultSets` |

## Not covered

`GraphiteMergeTree` (needs a `graphite_rollup` element in the server
configuration, which the compose and CI servers do not have), Distributed and
Merge tables as sources, and ClickHouse Cloud.
