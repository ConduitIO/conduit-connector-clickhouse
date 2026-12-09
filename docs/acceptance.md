# Acceptance suite v2

`TestAcceptanceV2` runs the SDK acceptance suite v2 (revision 2.0.1, 33 cases) against a real clickhouse-server 25.3 in
three destination write modes, each against its own table. Result of the last run (`go test -run TestAcceptanceV2 -v`,
about 400 s): `--- PASS: TestAcceptanceV2`, 94 passing subtests, 29 skipped. The skips are listed here with the reason
for each; nothing else is skipped.

| Variant | Table | Destination idempotence claim | Read back through |
|---|---|---|---|
| `plain` | `ReplacingMergeTree() PRIMARY KEY Int32Type` | `IdempotenceNo` (a redelivered record is inserted again) | the source |
| `mutation` | `MergeTree ORDER BY Int32Type`, `write.mode: mutation` | `IdempotenceNo` | the source |
| `versioned` | `ReplacingMergeTree(Version, IsDeleted)`, `write.mode: versioned`, `version.from: payload:Version` | `IdempotenceYes` (DST-05 runs: replays collapse) | `SELECT ... FINAL` |

## What is skipped, and why

Per variant (`plain`, `mutation`, `versioned`):

| Case | Variants | Reason | Gap? |
|---|---|---|---|
| Core `TestDestination_Write_Success`, `TestSource_Read_Success`, `TestSource_Read_Timeout`, `TestSource_Open_ResumeAtPositionCDC`, `TestSource_Open_ResumeAtPositionSnapshot` | all | The v1 data-path tests are replaced in suite v2 by DST-01/03, SRC-02/03/07/08 (the suite prints `covered by ...`); they read and write synchronously and never ack | no |
| DST-05 crash replay idempotent | plain, mutation | the destination claims `IdempotenceNo`: a redelivery is inserted again (`plain` inserts, `mutation` creates are inserts too), by contract | by contract: duplicates, never loss |
| DST-06 ordering per key | all | `OrdersByKey` is not claimed. The suite reads the stored records back and compares their order with the order written; a `MergeTree` table has no insertion order to read (a read returns sorted-key order), so the claim cannot be verified through ClickHouse. The connector's ordering guarantee is tested instead by `TestDestinationOrdering_RandomOpsMatchModel` and `TestDestinationVersioned_RandomOpsMatchModel` (random create/update/delete sequences in random batches against an in-memory model, real server) | **yes**: suite v2's own ordering case is not run; the property tests cover the guarantee |
| SRC-04 ordering per key | all | `OrdersByKey` is not claimed for the source: it reads in `(ordering, keys, row hash)` order, which is the order of the ordering column, not the order rows were written | **yes**: stated, not tested by the suite |
| DST-07 and SRC-05 schema evolution | all | No policy is claimed. The destination's policy is "refuse" (a field the table lacks is `CLICKHOUSE_SCHEMA_DRIFT`, `TestDestination_TableAlteredWhileRunning`), which suite v2 verifies only for a driver that generates structured payloads (`GenerateStructuredData`); this driver generates raw JSON. The source reads whatever columns exist | **yes**: the case is not run; the destination behaviour is covered by the connector's own test |

DST-04 (crash replay at least once) ran in every variant and recorded duplicates for `plain` and `mutation` and none
lost; DST-05 passes for `versioned`.

## Not covered by suite v2

`columns.useDefaults`, `tables.allowed`, the non-durable engine refusals, out-of-range times and the other coded refusals
have no suite case; they are covered in `docs/external-state.md` by tests of their own.
