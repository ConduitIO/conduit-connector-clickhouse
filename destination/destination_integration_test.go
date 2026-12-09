// Copyright © 2026 Meroxa, Inc. & Yalantis
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package destination

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"strings"
	"testing"

	"github.com/conduitio-labs/conduit-connector-clickhouse/codes"
	"github.com/conduitio-labs/conduit-connector-clickhouse/config"
	"github.com/conduitio-labs/conduit-connector-clickhouse/test"
	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/jmoiron/sqlx"
	"github.com/matryer/is"
)

func randString(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)

	return hex.EncodeToString(b)
}

// env is a real ClickHouse server and the tables a test created on it.
type env struct {
	t   *testing.T
	url string
	db  *sqlx.DB
}

func newEnv(t *testing.T) *env {
	t.Helper()

	url := test.URL(t)

	db, err := sqlx.Open(driverName, url)
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() { _ = db.Close() })

	return &env{t: t, url: url, db: db}
}

// table creates a table from a DDL with %s for the name and drops it when the
// test ends.
func (e *env) table(ddl string) string {
	e.t.Helper()

	name := "CONDUIT_DST_" + randString(6)

	if _, err := e.db.Exec(fmt.Sprintf(ddl, name)); err != nil {
		e.t.Fatalf("create table: %v", err)
	}

	e.t.Cleanup(func() { _, _ = e.db.Exec("DROP TABLE IF EXISTS " + name + " SYNC") })

	return name
}

// open configures and opens a destination for the table.
func (e *env) open(table string, extra map[string]string) (sdk.Destination, error) {
	e.t.Helper()

	cfg := map[string]string{config.URL: e.url, config.Table: table, config.KeyColumns: "id"}
	for k, v := range extra {
		cfg[k] = v
	}

	ctx := context.Background()
	dest := NewDestination()

	if err := test.ConfigureDestination(ctx, dest, cfg); err != nil {
		return nil, err
	}

	err := dest.Open(ctx)
	e.t.Cleanup(func() { _ = dest.Teardown(context.Background()) })

	return dest, err
}

func (e *env) mustOpen(table string, extra map[string]string) sdk.Destination {
	e.t.Helper()

	d, err := e.open(table, extra)
	if err != nil {
		e.t.Fatalf("open: %v", err)
	}

	return d
}

func (e *env) count(table string) int {
	e.t.Helper()

	var n int
	if err := e.db.Get(&n, "SELECT count() FROM "+table); err != nil {
		e.t.Fatal(err)
	}

	return n
}

func (e *env) str(query string, args ...any) string {
	e.t.Helper()

	var s string
	if err := e.db.Get(&s, query, args...); err != nil {
		e.t.Fatal(err)
	}

	return s
}

func rec(op opencdc.Operation, id int, payload opencdc.StructuredData) opencdc.Record {
	r := opencdc.Record{
		Operation: op,
		Key:       opencdc.StructuredData{"id": id},
	}
	if payload != nil {
		r.Payload.After = payload
	}

	return r
}

func codeOf(err error) string { return codes.Of(err) }

const mergeTreeDDL = `CREATE TABLE %s (id Int32, name String) ENGINE = MergeTree ORDER BY id`

// A table whose engine has no mutations must not take update and delete
// records: before, they were logged and acknowledged, so the change was lost.
func TestDestination_EngineWithoutMutations(t *testing.T) {
	for _, engine := range []string{"Log", "TinyLog", "StripeLog"} {
		t.Run(engine, func(t *testing.T) {
			is := is.New(t)
			e := newEnv(t)
			table := e.table("CREATE TABLE %s (id Int32, name String) ENGINE = " + engine)
			dest := e.mustOpen(table, nil)
			ctx := context.Background()

			n, err := dest.Write(ctx, []opencdc.Record{rec(opencdc.OperationCreate, 1, opencdc.StructuredData{"id": 1, "name": "a"})}) //nolint:lll // message text
			is.NoErr(err)
			is.Equal(n, 1)

			// An update is refused and not acknowledged.
			n, err = dest.Write(ctx, []opencdc.Record{rec(opencdc.OperationUpdate, 1, opencdc.StructuredData{"id": 1, "name": "b"})}) //nolint:lll // message text
			is.Equal(codeOf(err), codes.EngineUnsupportedOp)
			is.Equal(n, 0)

			n, err = dest.Write(ctx, []opencdc.Record{rec(opencdc.OperationDelete, 1, nil)})
			is.Equal(codeOf(err), codes.EngineUnsupportedOp)
			is.Equal(n, 0)

			is.Equal(e.str("SELECT name FROM "+table+" WHERE id = 1"), "a")

			// Asking for mutations on an engine that has none fails at Open.
			_, err = e.open(table, map[string]string{"write.mode": "mutation"})
			is.Equal(codeOf(err), codes.EngineUnsupportedOp)
		})
	}
}

func TestDestination_PlainRefusesUpdateAndDeleteOnMergeTree(t *testing.T) {
	is := is.New(t)
	e := newEnv(t)
	table := e.table(mergeTreeDDL)
	dest := e.mustOpen(table, nil)

	n, err := dest.Write(context.Background(), []opencdc.Record{
		rec(opencdc.OperationCreate, 1, opencdc.StructuredData{"id": 1, "name": "a"}),
		rec(opencdc.OperationUpdate, 1, opencdc.StructuredData{"id": 1, "name": "b"}),
		rec(opencdc.OperationCreate, 2, opencdc.StructuredData{"id": 2, "name": "c"}),
	})
	is.Equal(codeOf(err), codes.EngineUnsupportedOp)
	is.Equal(n, 1) // the create before the update is durable, the rest is not
	is.Equal(e.count(table), 1)
}

func TestDestination_MutationMode(t *testing.T) {
	is := is.New(t)
	e := newEnv(t)
	table := e.table(mergeTreeDDL)
	dest := e.mustOpen(table, map[string]string{"write.mode": "mutation"})
	ctx := context.Background()

	n, err := dest.Write(ctx, []opencdc.Record{
		rec(opencdc.OperationCreate, 1, opencdc.StructuredData{"id": 1, "name": "a"}),
		rec(opencdc.OperationSnapshot, 2, opencdc.StructuredData{"id": 2, "name": "b"}),
		rec(opencdc.OperationUpdate, 1, opencdc.StructuredData{"id": 1, "name": "A"}),
	})
	is.NoErr(err)
	is.Equal(n, 3)

	// mutations_sync = 2: the change is visible when Write returns.
	is.Equal(e.str("SELECT name FROM "+table+" WHERE id = 1"), "A")

	// No key on the record: the configured keyColumns locate the row.
	r := rec(opencdc.OperationUpdate, 2, opencdc.StructuredData{"id": 2, "name": "B"})
	r.Key = nil

	n, err = dest.Write(ctx, []opencdc.Record{r, rec(opencdc.OperationDelete, 1, nil)})
	is.NoErr(err)
	is.Equal(n, 2)
	is.Equal(e.count(table), 1)
	is.Equal(e.str("SELECT name FROM "+table+" WHERE id = 2"), "B")

	// A key column the table does not have is refused, not ignored.
	bad := rec(opencdc.OperationDelete, 1, nil)
	bad.Key = opencdc.StructuredData{"nope": 1}
	n, err = dest.Write(ctx, []opencdc.Record{bad})
	is.Equal(codeOf(err), codes.SchemaDrift)
	is.Equal(n, 0)
}

// While the mutation is queued the record is not acknowledged (invariant 1);
// once it can run, redelivery gives the same state.
func TestDestination_MutationNotAcknowledgedWhilePending(t *testing.T) {
	is := is.New(t)
	e := newEnv(t)
	table := e.table(mergeTreeDDL)
	dest := e.mustOpen(table, map[string]string{"write.mode": "mutation", "mutation.timeout": "2s"})
	ctx := context.Background()

	_, err := e.db.Exec(fmt.Sprintf("INSERT INTO %s VALUES (1, 'a')", table))
	is.NoErr(err)

	_, err = e.db.Exec("SYSTEM STOP MERGES " + table)
	is.NoErr(err)

	t.Cleanup(func() { _, _ = e.db.Exec("SYSTEM START MERGES " + table) })

	upd := rec(opencdc.OperationUpdate, 1, opencdc.StructuredData{"id": 1, "name": "b"})

	n, err := dest.Write(ctx, []opencdc.Record{upd})
	is.Equal(codeOf(err), codes.MutationNotApplied)
	is.Equal(n, 0)

	var pending int
	is.NoErr(e.db.Get(&pending, "SELECT count() FROM system.mutations WHERE table = ? AND is_done = 0", table))
	is.True(pending > 0) // the mutation is queued on the server, not applied
	is.Equal(e.str("SELECT name FROM "+table+" WHERE id = 1"), "a")

	_, err = e.db.Exec("SYSTEM START MERGES " + table)
	is.NoErr(err)

	n, err = dest.Write(ctx, []opencdc.Record{upd}) // redelivery
	is.NoErr(err)
	is.Equal(n, 1)
	is.Equal(e.str("SELECT name FROM "+table+" WHERE id = 1"), "b")
}

const versionedDDL = `CREATE TABLE %s (id Int32, name String, version UInt64, is_deleted UInt8)
	ENGINE = ReplacingMergeTree(version, is_deleted) ORDER BY id`

var versionedCfg = map[string]string{
	"version.column": "version", "version.from": "payload:version", "deleted.column": "is_deleted",
}

func (e *env) final(table string) map[int]string {
	e.t.Helper()

	rows, err := e.db.Query("SELECT id, name FROM " + table + " FINAL WHERE is_deleted = 0 ORDER BY id")
	if err != nil {
		e.t.Fatal(err)
	}
	defer rows.Close()

	out := map[int]string{}

	for rows.Next() {
		var (
			id   int
			name string
		)

		if err := rows.Scan(&id, &name); err != nil {
			e.t.Fatal(err)
		}

		out[id] = name
	}

	return out
}

func TestDestination_VersionedMode(t *testing.T) {
	is := is.New(t)
	e := newEnv(t)
	table := e.table(versionedDDL)
	dest := e.mustOpen(table, versionedCfg) // write.mode auto selects versioned
	ctx := context.Background()

	row := func(op opencdc.Operation, id int, name string, version int) opencdc.Record {
		return rec(op, id, opencdc.StructuredData{"id": id, "name": name, "version": version})
	}

	n, err := dest.Write(ctx, []opencdc.Record{
		row(opencdc.OperationCreate, 1, "a", 1),
		row(opencdc.OperationCreate, 2, "b", 1),
		row(opencdc.OperationUpdate, 1, "A", 2),
		row(opencdc.OperationDelete, 2, "", 2),
	})
	is.NoErr(err)
	is.Equal(n, 4)
	is.Equal(e.final(table), map[int]string{1: "A"})

	// Redelivery after a crash: the same versions collapse at merge.
	n, err = dest.Write(ctx, []opencdc.Record{row(opencdc.OperationCreate, 1, "a", 1), row(opencdc.OperationUpdate, 1, "A", 2)}) //nolint:lll // message text
	is.NoErr(err)
	is.Equal(n, 2)
	is.Equal(e.final(table), map[int]string{1: "A"})

	// A re-snapshot after a restart carries older versions and cannot
	// overwrite newer rows, nor resurrect the deleted one.
	n, err = dest.Write(ctx, []opencdc.Record{
		row(opencdc.OperationSnapshot, 1, "old", 1),
		row(opencdc.OperationSnapshot, 2, "b", 1),
	})
	is.NoErr(err)
	is.Equal(n, 2)
	is.Equal(e.final(table), map[int]string{1: "A"})
}

func TestDestination_VersionedUndefinedVersionRefused(t *testing.T) {
	is := is.New(t)
	e := newEnv(t)
	table := e.table(versionedDDL)

	// No version.from at Open.
	_, err := e.open(table, map[string]string{"write.mode": "versioned", "version.column": "version"})
	is.Equal(codeOf(err), codes.VersionUndefined)

	// versioned needs a version column.
	_, err = e.open(table, map[string]string{"write.mode": "versioned", "version.from": "payload:version"})
	is.Equal(codeOf(err), codes.VersionUndefined)

	// A column that is not the engine's version column.
	_, err = e.open(table, map[string]string{"version.column": "id", "version.from": "payload:version"})
	is.Equal(codeOf(err), codes.ConfigInvalid)

	// versioned on a plain MergeTree table.
	mt := e.table(mergeTreeDDL)
	_, err = e.open(mt, map[string]string{"write.mode": "versioned", "version.column": "id", "version.from": "payload:id"})
	is.Equal(codeOf(err), codes.EngineUnsupportedOp)

	// A record without the version: refused, never stamped with the clock.
	dest := e.mustOpen(table, versionedCfg)
	n, err := dest.Write(context.Background(), []opencdc.Record{
		rec(opencdc.OperationCreate, 1, opencdc.StructuredData{"id": 1, "name": "a"}),
	})
	is.Equal(codeOf(err), codes.VersionUndefined)
	is.Equal(n, 0)
	is.Equal(e.count(table), 0)

	// version.from metadata.
	dest = e.mustOpen(table, map[string]string{
		"version.column": "version", "version.from": "metadata:conduit.lsn", "deleted.column": "is_deleted",
	})
	r := rec(opencdc.OperationCreate, 1, opencdc.StructuredData{"id": 1, "name": "a"})
	r.Metadata = opencdc.Metadata{"conduit.lsn": "18446744073709551615"} // UInt64 max, exact
	n, err = dest.Write(context.Background(), []opencdc.Record{r})
	is.NoErr(err)
	is.Equal(n, 1)
	is.Equal(e.str("SELECT toString(version) FROM "+table), "18446744073709551615")

	// An upsert that leaves out a column without a default would reset it.
	r = rec(opencdc.OperationUpdate, 1, opencdc.StructuredData{"id": 1})
	r.Metadata = opencdc.Metadata{"conduit.lsn": "18446744073709551615"}
	n, err = dest.Write(context.Background(), []opencdc.Record{r})
	is.Equal(codeOf(err), codes.ColumnMissing)
	is.Equal(n, 0)
}

func TestDestination_ValuesAreExactOrRefused(t *testing.T) {
	is := is.New(t)
	e := newEnv(t)
	table := e.table(`CREATE TABLE %s (
		id Int32, i64 Int64, u64 UInt64, i8 Int8, dec Decimal(20, 4), f64 Float64,
		d Date, dt DateTime, dt3 DateTime64(3), s Nullable(String), b Bool, u UUID,
		en Enum8('x' = 1, 'y' = 2), ai Array(Int32), asn Array(Nullable(String)), m Map(String, Int32)
	) ENGINE = MergeTree ORDER BY id`)
	dest := e.mustOpen(table, nil)
	ctx := context.Background()

	raw := func(id int, json string) opencdc.Record {
		r := rec(opencdc.OperationCreate, id, nil)
		r.Payload.After = opencdc.RawData(json)

		return r
	}

	n, err := dest.Write(ctx, []opencdc.Record{raw(1, `{"id":1,
		"i64":9007199254740993,"u64":18446744073709551615,"i8":-128,"dec":"12345678901234.5678","f64":0.1,
		"d":"2024-02-29","dt":"2024-01-01T10:00:00+05:00","dt3":"2024-01-01T10:00:00.123Z","s":null,
		"b":true,"u":"123e4567-e89b-12d3-a456-426614174000","en":"y",
		"ai":[1,2,3],"asn":["a",null,"c"],"m":{"k1":1,"k2":2}}`)})
	is.NoErr(err)
	is.Equal(n, 1)

	is.Equal(e.str("SELECT toString(i64) FROM "+table), "9007199254740993") // not rounded through float64
	is.Equal(e.str("SELECT toString(u64) FROM "+table), "18446744073709551615")
	is.Equal(e.str("SELECT toString(dec) FROM "+table), "12345678901234.5678")
	is.Equal(e.str("SELECT toString(d) FROM "+table), "2024-02-29")
	is.Equal(e.str("SELECT toString(toUnixTimestamp(dt)) FROM "+table), "1704085200") // offset honoured
	is.Equal(e.str("SELECT toString(toUnixTimestamp64Milli(dt3)) FROM "+table), "1704103200123")
	is.Equal(e.str("SELECT toString(ai) FROM "+table), "[1,2,3]")
	is.Equal(e.str("SELECT toString(asn) FROM "+table), "['a',NULL,'c']")
	is.Equal(e.str("SELECT toString(m['k1']) || ',' || toString(m['k2']) FROM "+table), "1,2") // map order is not defined
	is.Equal(e.str("SELECT toString(u) FROM "+table), "123e4567-e89b-12d3-a456-426614174000")

	// Every refusal is coded, acknowledges nothing, and writes nothing.
	for name, tt := range map[string]struct{ json, code string }{
		"int out of range":     {`{"id":2,"i8":128}`, codes.ValueUnsupported},
		"int not integral":     {`{"id":2,"i64":1.5}`, codes.ValueUnsupported},
		"uint negative":        {`{"id":2,"u64":-1}`, codes.ValueUnsupported},
		"string into int":      {`{"id":2,"i64":"7"}`, codes.ValueUnsupported},
		"number into string":   {`{"id":2,"s":7}`, codes.ValueUnsupported},
		"decimal scale":        {`{"id":2,"dec":"1.23456"}`, codes.ValueUnsupported},
		"decimal precision":    {`{"id":2,"dec":"12345678901234567.1"}`, codes.ValueUnsupported},
		"datetime64 precision": {`{"id":2,"dt3":"2024-01-01T10:00:00.1234Z"}`, codes.ValueUnsupported},
		"datetime fraction":    {`{"id":2,"dt":"2024-01-01T10:00:00.5Z"}`, codes.ValueUnsupported},
		"date with time":       {`{"id":2,"d":"2024-02-29T10:00:00Z"}`, codes.ValueUnsupported},
		"enum name":            {`{"id":2,"en":"z"}`, codes.ValueUnsupported},
		"bad uuid":             {`{"id":2,"u":"nope"}`, codes.ValueUnsupported},
		"array of strings":     {`{"id":2,"ai":["1"]}`, codes.ValueUnsupported},
		"null into non-null":   {`{"id":2,"i64":null}`, codes.NullViolation},
		"unknown column":       {`{"id":2,"nope":1}`, codes.SchemaDrift},
	} {
		t.Run(name, func(t *testing.T) {
			is := is.New(t)

			n, err := dest.Write(ctx, []opencdc.Record{raw(2, tt.json)})
			t.Logf("err: %v", err)
			is.Equal(codeOf(err), tt.code)
			is.Equal(n, 0)
		})
	}

	is.Equal(e.count(table), 1)
}

func TestDestination_FloatNeverRoundsInt(t *testing.T) {
	is := is.New(t)
	e := newEnv(t)
	table := e.table(`CREATE TABLE %s (id Int32, v Int64) ENGINE = MergeTree ORDER BY id`)
	dest := e.mustOpen(table, nil)

	// StructuredData from another connector carries Go values.
	n, err := dest.Write(context.Background(), []opencdc.Record{
		rec(opencdc.OperationCreate, 1, opencdc.StructuredData{"id": 1, "v": int64(9007199254740993)}),
		rec(opencdc.OperationCreate, 2, opencdc.StructuredData{"id": 2, "v": float64(42)}),
	})
	is.NoErr(err)
	is.Equal(n, 2)
	is.Equal(e.str("SELECT toString(v) FROM "+table+" WHERE id = 1"), "9007199254740993")

	n, err = dest.Write(context.Background(), []opencdc.Record{
		rec(opencdc.OperationCreate, 3, opencdc.StructuredData{"id": 3, "v": float64(1e19)}),
	})
	is.Equal(codeOf(err), codes.ValueUnsupported)
	is.Equal(n, 0)
}

func TestDestination_MetadataTable(t *testing.T) {
	is := is.New(t)
	e := newEnv(t)
	main := e.table(`CREATE TABLE %s (id Int32, n Int32) ENGINE = MergeTree ORDER BY id`)
	other := e.table(`CREATE TABLE %s (id Int32, n String) ENGINE = MergeTree ORDER BY id`)
	ctx := context.Background()

	r := rec(opencdc.OperationCreate, 1, opencdc.StructuredData{"id": 1, "n": "text"})
	r.Metadata = opencdc.Metadata{"clickhouse.table": other}

	// The record's table is not the configured one: its column types are not
	// the configured table's, so it is refused unless listed.
	dest := e.mustOpen(main, nil)
	n, err := dest.Write(ctx, []opencdc.Record{r})
	is.Equal(codeOf(err), codes.TableNotAllowed)
	is.Equal(n, 0)

	dest = e.mustOpen(main, map[string]string{"tables.allowed": other})
	n, err = dest.Write(ctx, []opencdc.Record{r})
	is.NoErr(err)
	is.Equal(n, 1)
	is.Equal(e.str("SELECT n FROM "+other), "text") // converted with the other table's types
	is.Equal(e.count(main), 0)
}

func TestDestination_TableAlteredWhileRunning(t *testing.T) {
	is := is.New(t)
	e := newEnv(t)
	table := e.table(`CREATE TABLE %s (id Int32) ENGINE = MergeTree ORDER BY id`)
	dest := e.mustOpen(table, nil)
	ctx := context.Background()

	r := rec(opencdc.OperationCreate, 1, opencdc.StructuredData{"id": 1, "extra": "x"})

	n, err := dest.Write(ctx, []opencdc.Record{r})
	is.Equal(codeOf(err), codes.SchemaDrift) // the column does not exist yet
	is.Equal(n, 0)

	_, err = e.db.Exec("ALTER TABLE " + table + " ADD COLUMN extra String")
	is.NoErr(err)

	n, err = dest.Write(ctx, []opencdc.Record{r}) // the column is found by describing again
	is.NoErr(err)
	is.Equal(n, 1)

	// Drop and recreate with another type: the cached types are not reused.
	_, err = e.db.Exec("DROP TABLE " + table + " SYNC")
	is.NoErr(err)

	_, err = e.db.Exec("CREATE TABLE " + table + " (id Int32, extra Int32) ENGINE = MergeTree ORDER BY id")
	is.NoErr(err)

	n, err = dest.Write(ctx, []opencdc.Record{r}) // the stale string type fails or is refused; nothing is lost silently
	is.True(err != nil)
	is.Equal(n, 0)

	n, err = dest.Write(ctx, []opencdc.Record{rec(opencdc.OperationCreate, 2, opencdc.StructuredData{"id": 2, "extra": 5})}) //nolint:lll // message text
	is.NoErr(err)
	is.Equal(n, 1)
}

// A batch of creates is one insert (one part), not one statement per record.
func TestDestination_BatchIsOneInsert(t *testing.T) {
	is := is.New(t)
	e := newEnv(t)
	table := e.table(mergeTreeDDL)
	dest := e.mustOpen(table, nil)

	recs := make([]opencdc.Record, 200)
	for i := range recs {
		recs[i] = rec(opencdc.OperationCreate, i, opencdc.StructuredData{"id": i, "name": strings.Repeat("x", 10)})
	}

	n, err := dest.Write(context.Background(), recs)
	is.NoErr(err)
	is.Equal(n, 200)
	is.Equal(e.count(table), 200)

	var parts int
	is.NoErr(e.db.Get(&parts, "SELECT count() FROM system.parts WHERE table = ? AND active", table))
	is.Equal(parts, 1)
}

// A record that cannot be converted ends the batch: the records before it are
// durable and acknowledged, it and the records after it are not.
func TestDestination_PartialBatchAcknowledgesPrefix(t *testing.T) {
	is := is.New(t)
	e := newEnv(t)
	table := e.table(mergeTreeDDL)
	dest := e.mustOpen(table, nil)

	n, err := dest.Write(context.Background(), []opencdc.Record{
		rec(opencdc.OperationCreate, 1, opencdc.StructuredData{"id": 1, "name": "a"}),
		rec(opencdc.OperationCreate, 2, opencdc.StructuredData{"id": 2, "name": "b"}),
		rec(opencdc.OperationCreate, 3, opencdc.StructuredData{"id": "three", "name": "c"}),
		rec(opencdc.OperationCreate, 4, opencdc.StructuredData{"id": 4, "name": "d"}),
	})
	is.Equal(codeOf(err), codes.ValueUnsupported)
	is.Equal(n, 2)
	is.Equal(e.count(table), 2)
}

func TestDestination_Open_tableDoesNotExist(t *testing.T) {
	is := is.New(t)
	e := newEnv(t)

	_, err := e.open("CONDUIT_DOES_NOT_EXIST_"+randString(4), nil)
	is.Equal(codeOf(err), codes.TableNotFound)
}

// An insert the server acknowledges must be stored. Null drops rows, Memory,
// Buffer, Set and Join keep them in memory, Distributed forwards them to shards
// (a dead shard loses or delays them), URL and File write elsewhere: none of
// them can be opened for writing, so no record is acknowledged for them.
func TestDestination_NonDurableEnginesRefused(t *testing.T) {
	e := newEnv(t)
	target := e.table(mergeTreeDDL)

	for name, ddl := range map[string]string{
		"Null":   "CREATE TABLE %s (id Int32, name String) ENGINE = Null",
		"Memory": "CREATE TABLE %s (id Int32, name String) ENGINE = Memory",
		"Buffer": "CREATE TABLE %s (id Int32, name String) ENGINE = Buffer(default, " + target + ", 1, 10, 100, 10, 100, 1000, 10000)", //nolint:lll // DDL
		"Set":    "CREATE TABLE %s (id Int32) ENGINE = Set",
		"Join":   "CREATE TABLE %s (id Int32, name String) ENGINE = Join(ANY, LEFT, id)",
		// Distributed needs a cluster in the server configuration, which the compose and CI servers do not
		// have; durableEngine("Distributed") is covered by TestDurableEngine.
		"URL": "CREATE TABLE %s (id Int32, name String) ENGINE = URL('http://127.0.0.1:1/x', 'CSV')",
	} {
		t.Run(name, func(t *testing.T) {
			is := is.New(t)
			table := e.table(ddl)

			_, err := e.open(table, nil)
			is.Equal(codeOf(err), codes.EngineUnsupportedOp)

			// tables.allowed is checked the same way.
			_, err = e.open(target, map[string]string{"tables.allowed": table})
			is.Equal(codeOf(err), codes.EngineUnsupportedOp)
		})
	}
}

func TestDestination_MissingColumnsRefused(t *testing.T) {
	is := is.New(t)
	e := newEnv(t)
	table := e.table(`CREATE TABLE %s (id Int32, name String, note Nullable(String),
		n Int32 DEFAULT 7, hidden String MATERIALIZED 'h')
		ENGINE = MergeTree ORDER BY id`)
	ctx := context.Background()
	dest := e.mustOpen(table, nil)

	// name has no value and no default: the type's zero value is not stored.
	n, err := dest.Write(ctx, []opencdc.Record{rec(opencdc.OperationCreate, 1, opencdc.StructuredData{"id": 1})})
	is.Equal(codeOf(err), codes.ColumnMissing)
	is.Equal(n, 0)

	// n has a DEFAULT: refused unless the operator opts in.
	one := rec(opencdc.OperationCreate, 1, opencdc.StructuredData{"id": 1, "name": "a"})
	n, err = dest.Write(ctx, []opencdc.Record{one})
	is.Equal(codeOf(err), codes.ColumnMissing)
	is.Equal(n, 0)
	is.Equal(e.count(table), 0)

	dest = e.mustOpen(table, map[string]string{"columns.useDefaults": "true"})
	n, err = dest.Write(ctx, []opencdc.Record{one})
	is.NoErr(err)
	is.Equal(n, 1)
	// DEFAULT applied, Nullable is NULL
	is.Equal(e.str("SELECT toString(n) || ',' || ifNull(note, 'NULL') FROM "+table), "7,NULL")

	// the opt-in does not cover a column without a default.
	n, err = dest.Write(ctx, []opencdc.Record{rec(opencdc.OperationCreate, 2, opencdc.StructuredData{"id": 2})})
	is.Equal(codeOf(err), codes.ColumnMissing)
	is.Equal(n, 0)
}

func TestDestination_TimeOutOfRangeRefused(t *testing.T) {
	is := is.New(t)
	e := newEnv(t)
	table := e.table(`CREATE TABLE %s (id Int32, d Date, d32 Date32, dt DateTime('UTC'), dt64 DateTime64(3, 'UTC'))
		ENGINE = MergeTree ORDER BY id`)
	dest := e.mustOpen(table, nil)
	ctx := context.Background()

	ok := opencdc.StructuredData{
		"id": 1, "d": "2149-06-06", "d32": "2299-12-31", "dt": "2106-02-07T06:28:15Z", "dt64": "1900-01-01T00:00:00Z",
	}
	n, err := dest.Write(ctx, []opencdc.Record{rec(opencdc.OperationCreate, 1, ok)})
	is.NoErr(err)
	is.Equal(n, 1)
	is.Equal(e.str("SELECT toString(d) || toString(d32) FROM "+table), "2149-06-062299-12-31")

	// The driver wrapped these silently: Date 2200-01-01 was stored as 2020-07-27 and
	// DateTime64(3) 2400-01-01 as 1900-01-01.
	for col, v := range map[string]string{
		"d": "2200-01-01", "d32": "2300-01-01", "dt": "2107-01-01T00:00:00Z", "dt64": "2400-01-01T00:00:00Z",
		"d-low": "1969-12-31", "dt64-low": "1899-12-31T23:59:59Z",
	} {
		field := strings.TrimSuffix(strings.TrimSuffix(col, "-low"), "") // d-low and dt64-low test the lower bound
		if strings.HasSuffix(col, "-low") {
			field = strings.TrimSuffix(col, "-low")
		}

		bad := opencdc.StructuredData{"id": 2, "d": "2024-01-01", "d32": "2024-01-01", "dt": "2024-01-01T00:00:00Z",
			"dt64": "2024-01-01T00:00:00Z"}
		bad[field] = v

		n, err := dest.Write(ctx, []opencdc.Record{rec(opencdc.OperationCreate, 2, bad)})
		is.Equal(codeOf(err), codes.ValueUnsupported) // col
		is.Equal(n, 0)
	}

	is.Equal(e.count(table), 1)
}

func TestDestination_MutationUpdateOfMissingRowRefused(t *testing.T) {
	is := is.New(t)
	e := newEnv(t)
	table := e.table(mergeTreeDDL)
	dest := e.mustOpen(table, map[string]string{"write.mode": "mutation"})
	ctx := context.Background()

	// ALTER TABLE ... UPDATE for a key with no row matches nothing and
	// stores nothing, and the server reports no error or row count.
	upd := rec(opencdc.OperationUpdate, 9, opencdc.StructuredData{"id": 9, "name": "x"})
	n, err := dest.Write(ctx, []opencdc.Record{upd})
	is.Equal(codeOf(err), codes.RowNotFound)
	is.Equal(n, 0)
	is.Equal(e.count(table), 0)

	// A delete of a missing key is idempotent (a redelivered delete): fine.
	n, err = dest.Write(ctx, []opencdc.Record{rec(opencdc.OperationDelete, 9, nil)})
	is.NoErr(err)
	is.Equal(n, 1)
}

// With asynchronous inserts forced on by the connection (the URL, as a user
// profile would), the server acknowledges an insert before it stores it. The
// destination overrides the setting per statement, so an acknowledged batch is
// stored.
func TestDestination_AsyncInsertProfileDoesNotAckEarly(t *testing.T) {
	is := is.New(t)
	e := newEnv(t)
	table := e.table(mergeTreeDDL)

	asyncURL := e.url + "?async_insert=1&wait_for_async_insert=0&async_insert_busy_timeout_max_ms=4000"
	if strings.Contains(e.url, "?") {
		asyncURL = e.url + "&async_insert=1&wait_for_async_insert=0&async_insert_busy_timeout_max_ms=4000"
	}

	e2 := *e
	e2.url = asyncURL
	dest := e2.mustOpen(table, nil)

	recs := make([]opencdc.Record, 20)
	for i := range recs {
		recs[i] = rec(opencdc.OperationCreate, i, opencdc.StructuredData{"id": i, "name": "x"})
	}

	n, err := dest.Write(context.Background(), recs)
	is.NoErr(err)
	is.Equal(n, 20)
	is.Equal(e.count(table), 20) // stored when Write returned, not 4 seconds later
}
