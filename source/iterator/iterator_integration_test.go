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

package iterator

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/conduitio-labs/conduit-connector-clickhouse/codes"
	"github.com/conduitio-labs/conduit-connector-clickhouse/test"
	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/jmoiron/sqlx"
)

type env struct {
	t   *testing.T
	url string
	db  *sqlx.DB
}

func newEnv(t *testing.T) *env {
	t.Helper()

	url := test.URL(t)

	db, err := sqlx.Open("clickhouse", url)
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() { _ = db.Close() })

	return &env{t: t, url: url, db: db}
}

func (e *env) table(ddl string) string {
	e.t.Helper()

	b := make([]byte, 4)
	_, _ = rand.Read(b)
	name := "CONDUIT_SRC_IT_" + hex.EncodeToString(b)

	if _, err := e.db.ExecContext(context.Background(), fmt.Sprintf(ddl, name)); err != nil {
		e.t.Fatalf("create table: %v", err)
	}

	e.t.Cleanup(func() { _, _ = e.db.ExecContext(context.Background(), "DROP TABLE IF EXISTS "+name+" SYNC") })

	return name
}

func (e *env) exec(query string, args ...any) {
	e.t.Helper()

	if _, err := e.db.ExecContext(context.Background(), query, args...); err != nil {
		e.t.Fatalf("%s: %v", query, err)
	}
}

func (e *env) params(table string) Params {
	return Params{
		URL: e.url, Table: table, OrderingColumn: "ts", KeyColumns: []string{"id"}, Snapshot: true, BatchSize: 2,
		Guarantee: GuaranteeInsertMonotonic, RewindCheckInterval: -1,
	}
}

func (e *env) open(p Params, pos opencdc.Position) (*Iterator, error) {
	e.t.Helper()

	parsed, err := ParseSDKPosition(pos)
	if err != nil {
		return nil, err
	}

	it, err := New(context.Background(), "clickhouse", parsed, p)
	if err != nil {
		return nil, err
	}

	e.t.Cleanup(func() { _ = it.Stop() })

	return it, nil
}

// readN reads up to n records; it returns what it got when the table has no
// more.
func readN(t *testing.T, it *Iterator, n int) []opencdc.Record {
	t.Helper()

	var out []opencdc.Record

	for len(out) < n {
		ok, err := it.HasNext(context.Background())
		if err != nil {
			t.Fatalf("HasNext: %v", err)
		}

		if !ok {
			return out
		}

		rec, err := it.Next(context.Background())
		if err != nil {
			t.Fatalf("Next: %v", err)
		}

		out = append(out, rec)
	}

	return out
}

func ids(t *testing.T, recs []opencdc.Record) []int {
	t.Helper()

	out := make([]int, len(recs))

	for i, r := range recs {
		var row struct {
			ID int `json:"id"`
		}

		if err := json.Unmarshal(r.Payload.After.Bytes(), &row); err != nil {
			t.Fatal(err)
		}

		out[i] = row.ID
	}

	return out
}

const tieDDL = `CREATE TABLE %s (ts UInt64, id Int32, v String) ENGINE = MergeTree ORDER BY (ts, id)`

// Rows that share the ordering value are all read, across batch boundaries
// and across a restart in the middle of the tie. The old cursor
// (`ordering > last`) skipped the rest of a tie at the first batch boundary.
func TestSourceResume_TiedOrdering(t *testing.T) {
	e := newEnv(t)
	table := e.table(tieDDL)

	for id := 1; id <= 5; id++ {
		e.exec(fmt.Sprintf("INSERT INTO %s VALUES (7, %d, 'x')", table, id)) // all five tie on ts
	}

	it, err := e.open(e.params(table), nil)
	if err != nil {
		t.Fatal(err)
	}

	recs := readN(t, it, 10)
	if got := ids(t, recs); fmt.Sprint(got) != "[1 2 3 4 5]" {
		t.Fatalf("read %v, want [1 2 3 4 5] (batch size 2, every row ties)", got)
	}

	// Restart after the third record: the position sits in the middle of the tie.
	it2, err := e.open(e.params(table), recs[2].Position)
	if err != nil {
		t.Fatal(err)
	}

	if got := ids(t, readN(t, it2, 10)); fmt.Sprint(got) != "[4 5]" {
		t.Fatalf("resumed after the third record: read %v, want [4 5]", got)
	}

	// Tail: rows inserted later with a larger ordering value arrive, ties included.
	e.exec(fmt.Sprintf("INSERT INTO %s VALUES (8, 6, 'x'), (8, 7, 'x'), (8, 8, 'x')", table))

	if got := ids(t, readN(t, it2, 10)); fmt.Sprint(got) != "[6 7 8]" {
		t.Fatalf("tail read %v, want [6 7 8]", got)
	}
}

// UInt64 and Int64 above 2^53 and DateTime64 survive the position: after a
// restart the next row is the next row, not a skipped or repeated one.
func TestSourcePosition_TypedRoundTrip(t *testing.T) {
	e := newEnv(t)
	table := e.table(`CREATE TABLE %s (ts UInt64, id Int64, v String) ENGINE = MergeTree ORDER BY (ts, id)`)

	const (
		base = uint64(18446744073709551000)
		big  = int64(9007199254740993) // 2^53 + 1
	)

	for i := range 4 {
		ts, id := base+uint64(i)/2, big+int64(i)

		e.exec(fmt.Sprintf("INSERT INTO %s VALUES (%d, %d, 'x')", table, ts, id))
	}

	p := e.params(table)
	p.KeyColumns = []string{"id"}

	it, err := e.open(p, nil)
	if err != nil {
		t.Fatal(err)
	}

	recs := readN(t, it, 4)
	if len(recs) != 4 {
		t.Fatalf("read %d records, want 4", len(recs))
	}

	// Resume after each record: exactly the rest is read.
	for i := range recs {
		it2, err := e.open(p, recs[i].Position)
		if err != nil {
			t.Fatal(err)
		}

		if got := len(readN(t, it2, 10)); got != 3-i {
			t.Fatalf("resumed after record %d: read %d records, want %d", i, got, 3-i)
		}
	}

	var pos Position
	if err := json.Unmarshal(recs[3].Position, &pos); err != nil {
		t.Fatal(err)
	}

	if pos.Cursor.Ordering.Value != fmt.Sprint(base+1) || pos.Cursor.Keys[0].Value != fmt.Sprint(big+3) {
		t.Fatalf("position holds %+v, want ordering %d and key %d as exact text", pos.Cursor, base+1, big+3)
	}
}

func TestSourcePosition_DateTime64Ordering(t *testing.T) {
	e := newEnv(t)
	table := e.table(`CREATE TABLE %s (ts DateTime64(6, 'UTC'), id Int32, v String) ENGINE = MergeTree ORDER BY (ts, id)`)

	// Two rows a microsecond apart: a float or an RFC 3339 string round trip
	// that rounds to the millisecond would merge or reorder them.
	e.exec(fmt.Sprintf("INSERT INTO %s VALUES ('2024-01-01 10:00:00.000001', 1, 'a'), ('2024-01-01 10:00:00.000002', 2, 'b'), "+ //nolint:lll // message text
		"('2024-01-01 10:00:00.000003', 3, 'c')", table))

	it, err := e.open(e.params(table), nil)
	if err != nil {
		t.Fatal(err)
	}

	recs := readN(t, it, 3)

	it2, err := e.open(e.params(table), recs[0].Position)
	if err != nil {
		t.Fatal(err)
	}

	if got := ids(t, readN(t, it2, 10)); fmt.Sprint(got) != "[2 3]" {
		t.Fatalf("resumed after the first row: read %v, want [2 3]", got)
	}
}

func TestSourceExternalState_OrderingUndeclaredRefused(t *testing.T) {
	e := newEnv(t)
	table := e.table(tieDDL)

	p := e.params(table)
	p.Guarantee = ""

	_, err := e.open(p, nil)
	if codes.Of(err) != codes.SourceOrderingUndeclared {
		t.Fatalf("Open without the declaration: %v", err)
	}
}

func TestSource_NullableOrderingRefused(t *testing.T) {
	e := newEnv(t)
	table := e.table(`CREATE TABLE %s (ts Nullable(UInt64), id Int32) ENGINE = MergeTree ORDER BY id SETTINGS allow_nullable_key = 1`) //nolint:lll // message text

	_, err := e.open(e.params(table), nil)
	if codes.Of(err) != codes.ConfigInvalid {
		t.Fatalf("Nullable ordering column: %v", err)
	}

	p := e.params(table)
	p.OrderingColumn = "nope"

	_, err = e.open(p, nil)
	if codes.Of(err) != codes.ConfigInvalid {
		t.Fatalf("unknown ordering column: %v", err)
	}
}

// A table truncated or recreated while the source runs puts every row below
// the cursor; the source stops instead of skipping the new rows.
func TestSourceExternalState_TableTruncated(t *testing.T) {
	e := newEnv(t)
	table := e.table(tieDDL)

	e.exec(fmt.Sprintf("INSERT INTO %s VALUES (100, 1, 'x'), (101, 2, 'x')", table))

	it, err := e.open(e.params(table), nil)
	if err != nil {
		t.Fatal(err)
	}

	if got := len(readN(t, it, 10)); got != 2 {
		t.Fatalf("read %d, want 2", got)
	}

	e.exec("TRUNCATE TABLE " + table)
	e.exec(fmt.Sprintf("INSERT INTO %s VALUES (1, 10, 'new')", table)) // below the cursor

	_, err = it.HasNext(context.Background())
	if codes.Of(err) != codes.SourceRewound {
		t.Fatalf("HasNext after truncate: %v", err)
	}
}

// A late insert below the cursor is not read, and the source says so only
// where it can see it (a table whose rows are all below the cursor). This
// test pins the limitation so it stays visible: the declaration is the
// operator's, the connector cannot detect a violation soundly.
func TestSourceExternalState_LateRowNotClaimedDetected(t *testing.T) {
	e := newEnv(t)
	table := e.table(tieDDL)

	e.exec(fmt.Sprintf("INSERT INTO %s VALUES (100, 1, 'x')", table))

	it, err := e.open(e.params(table), nil)
	if err != nil {
		t.Fatal(err)
	}

	if got := len(readN(t, it, 10)); got != 1 {
		t.Fatalf("read %d, want 1", got)
	}

	e.exec(fmt.Sprintf("INSERT INTO %s VALUES (50, 2, 'late')", table)) // violates the declaration

	ok, err := it.HasNext(context.Background())
	if err != nil || ok {
		t.Fatalf("HasNext = %v, %v: the late row is skipped without an error (row 1 is still at or above the cursor)", ok, err) //nolint:lll // message text
	}
}

// A version 1 position resumes without skipping: rows that tie with the last
// value are read again.
func TestSourceResume_LegacyPosition(t *testing.T) {
	e := newEnv(t)
	table := e.table(tieDDL)

	for id := 1; id <= 3; id++ {
		e.exec(fmt.Sprintf("INSERT INTO %s VALUES (7, %d, 'x')", table, id))
	}

	e.exec(fmt.Sprintf("INSERT INTO %s VALUES (8, 4, 'x')", table))

	it, err := e.open(e.params(table), opencdc.Position(`{"lastProcessedValue":7,"latestSnapshotValue":null}`))
	if err != nil {
		t.Fatal(err)
	}

	got := ids(t, readN(t, it, 10))
	if fmt.Sprint(got) != "[1 2 3 4]" {
		t.Fatalf("read %v from a version 1 position at ordering 7, want [1 2 3 4] (at-least-once, no skip)", got)
	}

	// A number a float64 cannot hold exactly is refused.
	_, err = e.open(e.params(table), opencdc.Position(`{"lastProcessedValue":1.8446744073709552e19}`))
	if codes.Of(err) != codes.PositionUnsupported {
		t.Fatalf("version 1 position above 2^53: %v", err)
	}
}

// Every poll closes its result set: the connection pool does not fill up.
func TestSource_ClosesResultSets(t *testing.T) {
	e := newEnv(t)
	table := e.table(tieDDL)

	for id := 1; id <= 30; id++ {
		e.exec(fmt.Sprintf("INSERT INTO %s VALUES (%d, %d, 'x')", table, id, id))
	}

	it, err := e.open(e.params(table), nil)
	if err != nil {
		t.Fatal(err)
	}

	if got := len(readN(t, it, 100)); got != 30 {
		t.Fatalf("read %d, want 30", got)
	}

	for range 20 { // empty polls
		if ok, err := it.HasNext(context.Background()); err != nil || ok {
			t.Fatalf("HasNext = %v, %v", ok, err)
		}
	}

	if in := it.db.Stats().InUse; in > 1 {
		t.Fatalf("%d connections in use after polling, want at most 1", in)
	}
}

// Rows identical on the ordering and key columns, and even identical in every
// column, are all read, across batches and restarts. A plain MergeTree table
// holds such rows after a destination redelivery (write.mode plain), and a
// cursor on (ordering, keys) alone skipped all but the first of them.
func TestSourceResume_RowsIdenticalOnTheCursorColumns(t *testing.T) {
	e := newEnv(t)
	table := e.table(tieDDL)

	// ts=7,id=1 four times (identical rows), ts=7,id=1 with another v twice,
	// ts=7,id=2 once, ts=8,id=3 once.
	e.exec(fmt.Sprintf("INSERT INTO %s VALUES (7, 1, 'a'), (7, 1, 'a'), (7, 1, 'a'), (7, 1, 'a'), "+
		"(7, 1, 'b'), (7, 1, 'b'), (7, 2, 'c'), (8, 3, 'd')", table))

	const total = 8

	it, err := e.open(e.params(table), nil)
	if err != nil {
		t.Fatal(err)
	}

	recs := readN(t, it, 20)
	if len(recs) != total {
		t.Fatalf("read %d rows, want %d: rows identical on (ordering, key) were skipped", len(recs), total)
	}

	// Resuming after record i delivers exactly the rest.
	for i := range recs {
		it2, err := e.open(e.params(table), recs[i].Position)
		if err != nil {
			t.Fatal(err)
		}

		if got := len(readN(t, it2, 20)); got != total-1-i {
			t.Fatalf("resumed after record %d: read %d rows, want %d", i, got, total-1-i)
		}
	}

	// A tail that starts at the end does not re-read the identical rows, and
	// reads the ones that arrive.
	p := e.params(table)
	p.Snapshot = false

	tail, err := e.open(p, nil)
	if err != nil {
		t.Fatal(err)
	}

	if got := len(readN(t, tail, 20)); got != 0 {
		t.Fatalf("tail read %d rows at start, want 0", got)
	}

	e.exec(fmt.Sprintf("INSERT INTO %s VALUES (9, 4, 'e'), (9, 4, 'e')", table))

	if got := len(readN(t, tail, 20)); got != 2 {
		t.Fatalf("tail read %d rows, want 2", got)
	}
}

// ADD COLUMN between a stop and a restart must not change which rows come
// next. The row hash used to cover every column of the moment, so every
// hash changed when a column appeared and the restart skipped the rows whose
// new hash sorted before the old one (11 of 40 in the reviewer's run).
func TestSourceResume_AddColumnWhileStopped(t *testing.T) {
	e := newEnv(t)
	table := e.table(tieDDL)

	// 40 rows that tie on (ts, id) and differ only in v: the hash orders them.
	values := make([]string, 40)
	for i := range values {
		values[i] = fmt.Sprintf("(7, 1, 'row-%02d')", i)
	}

	e.exec(fmt.Sprintf("INSERT INTO %s VALUES %s", table, strings.Join(values, ", ")))

	it, err := e.open(e.params(table), nil)
	if err != nil {
		t.Fatal(err)
	}

	first := readN(t, it, 20)
	if len(first) != 20 {
		t.Fatalf("read %d, want 20", len(first))
	}

	e.exec(fmt.Sprintf("ALTER TABLE %s ADD COLUMN extra String DEFAULT 'x'", table))

	it2, err := e.open(e.params(table), first[19].Position)
	if err != nil {
		t.Fatal(err)
	}

	rest := readN(t, it2, 100)
	if len(rest) != 20 {
		t.Fatalf("resumed after ADD COLUMN: read %d rows, want the 20 that were not read yet", len(rest))
	}

	seen := map[string]bool{}

	for _, r := range append(first, rest...) {
		var row struct {
			V string `json:"v"`
		}

		if err := json.Unmarshal(r.Payload.After.Bytes(), &row); err != nil {
			t.Fatal(err)
		}

		seen[row.V] = true
	}

	if len(seen) != 40 {
		t.Fatalf("%d distinct rows over both runs, want 40", len(seen))
	}
}

// What the hash covers is recorded in the position; a change that makes the old
// hashes meaningless is refused at Open.
func TestSourceExternalState_HashSpecMismatch(t *testing.T) {
	setup := func(t *testing.T) (*env, string, opencdc.Position) {
		e := newEnv(t)
		table := e.table(tieDDL)
		e.exec(fmt.Sprintf("INSERT INTO %s VALUES (7, 1, 'a'), (7, 1, 'b'), (8, 2, 'c')", table))

		it, err := e.open(e.params(table), nil)
		if err != nil {
			t.Fatal(err)
		}

		return e, table, readN(t, it, 1)[0].Position
	}

	t.Run("hashed column dropped", func(t *testing.T) {
		e, table, pos := setup(t)
		e.exec(fmt.Sprintf("ALTER TABLE %s DROP COLUMN v", table))

		if _, err := e.open(e.params(table), pos); codes.Of(err) != codes.PositionMismatch {
			t.Fatalf("Open after DROP COLUMN: %v", err)
		}
	})

	t.Run("hashed column changed type", func(t *testing.T) {
		e, table, pos := setup(t)
		e.exec(fmt.Sprintf("ALTER TABLE %s MODIFY COLUMN v FixedString(8)", table))

		if _, err := e.open(e.params(table), pos); codes.Of(err) != codes.PositionMismatch {
			t.Fatalf("Open after MODIFY COLUMN: %v", err)
		}
	})

	t.Run("keyColumns changed", func(t *testing.T) {
		e, table, pos := setup(t)
		p := e.params(table)
		p.KeyColumns = []string{"id", "v"}

		if _, err := e.open(p, pos); codes.Of(err) != codes.PositionMismatch {
			t.Fatalf("Open with other keyColumns: %v", err)
		}
	})

	t.Run("column added is safe", func(t *testing.T) {
		e, table, pos := setup(t)
		e.exec(fmt.Sprintf("ALTER TABLE %s ADD COLUMN extra String DEFAULT 'x'", table))

		if _, err := e.open(e.params(table), pos); err != nil {
			t.Fatalf("Open after ADD COLUMN: %v", err)
		}
	})
}

// The hour clocks go back in Europe/Berlin (2026-10-25, 01:00 to 02:00 UTC)
// shows 02:00 to 02:59 twice. A cursor stored as local wall-clock text named
// the earlier instant, so the source went back an hour on every poll and
// re-read that hour forever once it held more rows than one batch. Rows every
// 5 minutes from 00:00 UTC put 12 rows in the repeated hour; the batch is 2.
func TestSourceResume_DSTFallBackHour(t *testing.T) {
	const rows = 36

	for _, tc := range []struct {
		name, ddl string
		params    func(e *env, table string) Params
	}{
		{"ordering column",
			"CREATE TABLE %s (ts DateTime('Europe/Berlin'), id Int32, v String) ENGINE = MergeTree ORDER BY (ts, id)",
			func(e *env, table string) Params { return e.params(table) }},
		{"key column",
			"CREATE TABLE %s (g UInt8, ts DateTime64(3, 'Europe/Berlin'), id Int32, v String) " +
				"ENGINE = MergeTree ORDER BY (g, ts)",
			func(e *env, table string) Params {
				p := e.params(table)
				p.OrderingColumn, p.KeyColumns = "g", []string{"ts"}

				return p
			}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t)
			table := e.table(tc.ddl)

			for i := 0; i < rows; i++ {
				ts := 1792886400 + 300*i // 2026-10-25T00:00:00Z + 5 minutes each
				if tc.name == "ordering column" {
					e.exec(fmt.Sprintf("INSERT INTO %s VALUES (toDateTime(%d, 'UTC'), %d, 'x')", table, ts, i))
				} else {
					e.exec(fmt.Sprintf("INSERT INTO %s VALUES (1, toDateTime64(%d, 3, 'UTC'), %d, 'x')", table, ts, i))
				}
			}

			it, err := e.open(tc.params(e, table), nil)
			if err != nil {
				t.Fatal(err)
			}

			recs := readN(t, it, 3*rows) // a looping cursor reads past rows
			got := ids(t, recs)

			for i, id := range got {
				if i >= rows || id != i {
					t.Fatalf("read %v: want 0..%d once, in order (the cursor went back in the repeated hour)", got, rows-1)
				}
			}

			if len(got) != rows {
				t.Fatalf("read %d rows, want %d", len(got), rows)
			}

			// Resume from a row in the second 02:xx hour (row 15 is 01:15 UTC).
			it2, err := e.open(tc.params(e, table), recs[15].Position)
			if err != nil {
				t.Fatal(err)
			}

			after := ids(t, readN(t, it2, 3*rows))
			if len(after) != rows-16 || after[0] != 16 || after[len(after)-1] != rows-1 {
				t.Fatalf("resumed after row 15 and read %v, want 16..%d", after, rows-1)
			}
		})
	}
}

// A version 1 position on a time-typed ordering column holds a JSON-encoded Go
// time. It resumes from that instant; a string that
// is not such a time is refused with a code instead of guessed at.
func TestFromLegacy_TimeOrdering(t *testing.T) {
	e := newEnv(t)
	table := e.table("CREATE TABLE %s (ts DateTime('Europe/Berlin'), id Int32, v String) " +
		"ENGINE = MergeTree ORDER BY (ts, id)")

	for id := 1; id <= 3; id++ {
		e.exec(fmt.Sprintf("INSERT INTO %s VALUES (toDateTime(%d, 'UTC'), %d, 'x')", table, 1796083200+id, id))
	}

	// id 2's instant, written by v0.1.0 in the column's offset.
	pos := opencdc.Position(`{"lastProcessedValue":"2026-12-01T01:00:02+01:00","latestSnapshotValue":null}`)

	it, err := e.open(e.params(table), pos)
	if err != nil {
		t.Fatal(err)
	}

	if got := fmt.Sprint(ids(t, readN(t, it, 10))); got != "[2 3]" {
		t.Fatalf("read %s from a version 1 position at id 2's instant, want [2 3]", got)
	}

	_, err = e.open(e.params(table), opencdc.Position(`{"lastProcessedValue":"secret-2026-ab"}`))
	if codes.Of(err) != codes.PositionUnsupported {
		t.Fatalf("version 1 time that is not RFC 3339: %v, want %s", err, codes.PositionUnsupported)
	}

	if strings.Contains(err.Error(), "secret-2026-ab") {
		t.Fatalf("the error quotes the position's value: %v", err)
	}
}

// A v0.1.0 position in the second hour of the DST fall-back (02:15 CET,
// 01:15 UTC) resumes at that instant, not an hour earlier: the legacy value is
// converted to the cursor's UTC text.
func TestFromLegacy_DSTFallBackHour(t *testing.T) {
	e := newEnv(t)
	table := e.table("CREATE TABLE %s (ts DateTime('Europe/Berlin'), id Int32, v String) " +
		"ENGINE = MergeTree ORDER BY (ts, id)")

	for i := 0; i < 36; i++ {
		e.exec(fmt.Sprintf("INSERT INTO %s VALUES (toDateTime(%d, 'UTC'), %d, 'x')", table, 1792886400+300*i, i))
	}

	pos := opencdc.Position(`{"lastProcessedValue":"2026-10-25T02:15:00+01:00","latestSnapshotValue":null}`)

	it, err := e.open(e.params(table), pos)
	if err != nil {
		t.Fatal(err)
	}

	got := ids(t, readN(t, it, 100))
	if len(got) != 21 || got[0] != 15 || got[len(got)-1] != 35 {
		t.Fatalf("read %v from a v0.1.0 position at row 15's instant, want 15..35 (inclusive resume)", got)
	}
}

// A failure of the conversion query (a dropped connection, a timeout, a
// server restart) is retryable: it must not carry the "reset the position"
// fix of an unconvertible position, which with snapshot: false skips rows.
func TestFromLegacy_ConversionFailureIsRetryable(t *testing.T) {
	db, err := sqlx.Open("clickhouse", test.URL(t))
	if err != nil {
		t.Fatal(err)
	}

	_ = db.Close() // every query now fails, as on a dropped connection

	iter := &Iterator{db: db, orderingType: "DateTime('UTC')"}

	_, err = iter.legacyOrdering(context.Background(), "2026-10-25T02:15:00+01:00")
	if codes.Of(err) != codes.PositionConversionFailed {
		t.Fatalf("got %v, want %s", err, codes.PositionConversionFailed)
	}

	if strings.Contains(err.Error(), "reset the pipeline's position") || strings.Contains(err.Error(), "02:15") {
		t.Fatalf("error %q: a retryable failure must not suggest a reset, nor echo the value", err)
	}
}
