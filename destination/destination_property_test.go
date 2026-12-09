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
	"fmt"
	"sort"
	"testing"

	"github.com/conduitio/conduit-commons/opencdc"
	"pgregory.net/rapid"
)

// op is one change to one key.
type op struct {
	kind opencdc.Operation
	key  int
	name string
}

// genOps draws operations over three keys where an update only follows a
// create of its key: an update for a key with no row is refused
// (CLICKHOUSE_ROW_NOT_FOUND), which TestDestination_MutationUpdateOfMissingRowRefused covers.
func genOps(t *rapid.T, label string, minLen, maxLen int) []op {
	n := rapid.IntRange(minLen, maxLen).Draw(t, label+" length")
	exists := map[int]bool{}
	ops := make([]op, 0, n)

	for range n {
		o := op{
			kind: rapid.SampledFrom([]opencdc.Operation{
				opencdc.OperationCreate, opencdc.OperationUpdate, opencdc.OperationDelete,
			}).Draw(t, "kind"),
			key:  rapid.IntRange(1, 3).Draw(t, "key"),
			name: rapid.StringMatching(`[a-z]{1,4}`).Draw(t, "name"),
		}
		if o.kind == opencdc.OperationUpdate && !exists[o.key] {
			o.kind = opencdc.OperationCreate
		}

		switch o.kind {
		case opencdc.OperationCreate:
			exists[o.key] = true
		case opencdc.OperationDelete:
			exists[o.key] = false
		}

		ops = append(ops, o)
	}

	return ops
}

// batches splits ops into consecutive batches of random sizes.
func batches(t *rapid.T, ops []op) [][]op {
	var out [][]op

	for len(ops) > 0 {
		n := rapid.IntRange(1, len(ops)).Draw(t, "batch")
		out = append(out, ops[:n])
		ops = ops[n:]
	}

	return out
}

// TestDestinationOrdering_RandomOpsMatchModel: random create, update and
// delete sequences over three keys, split into random batches, end in the same
// table state as an in-memory model run in arrival order. Batching across an
// update or delete (all inserts of a batch first, then the mutations) would
// put `create k, update k, delete k, create k` in the wrong final state
// (invariant 4). Real ClickHouse; write.mode mutation.
func TestDestinationOrdering_RandomOpsMatchModel(t *testing.T) {
	e := newEnv(t)
	table := e.table(mergeTreeDDL)

	rapid.Check(t, func(rt *rapid.T) {
		if _, err := e.db.Exec("TRUNCATE TABLE " + table); err != nil {
			rt.Fatal(err)
		}

		dest, err := e.open(table, map[string]string{"write.mode": "mutation"})
		if err != nil {
			rt.Fatal(err)
		}

		ops := genOps(rt, "ops", 1, 12)

		// The model: rows per key, in arrival order.
		model := map[int][]string{}

		for _, o := range ops {
			switch o.kind {
			case opencdc.OperationCreate:
				model[o.key] = append(model[o.key], o.name)
			case opencdc.OperationUpdate:
				for i := range model[o.key] {
					model[o.key][i] = o.name
				}
			case opencdc.OperationDelete:
				delete(model, o.key)
			}
		}

		for _, b := range batches(rt, ops) {
			recs := make([]opencdc.Record, len(b))

			for i, o := range b {
				var payload opencdc.StructuredData
				if o.kind != opencdc.OperationDelete {
					payload = opencdc.StructuredData{"id": o.key, "name": o.name}
				}

				recs[i] = rec(o.kind, o.key, payload)
			}

			n, err := dest.Write(context.Background(), recs)
			if err != nil || n != len(recs) {
				rt.Fatalf("Write = %d, %v; want %d, nil", n, err, len(recs))
			}
		}

		var want []string

		for k, names := range model {
			for _, n := range names {
				want = append(want, fmt.Sprintf("%d:%s", k, n))
			}
		}

		sort.Strings(want)

		var got []string

		rows, err := e.db.Query("SELECT id, name FROM " + table)
		if err != nil {
			rt.Fatal(err)
		}

		for rows.Next() {
			var (
				id   int
				name string
			)

			if err := rows.Scan(&id, &name); err != nil {
				rt.Fatal(err)
			}

			got = append(got, fmt.Sprintf("%d:%s", id, name))
		}

		rows.Close()
		sort.Strings(got)

		if fmt.Sprint(got) != fmt.Sprint(want) {
			rt.Fatalf("table = %v, model = %v, ops = %+v", got, want, ops)
		}
	})
}

// TestDestinationVersioned_RandomOpsMatchModel: in versioned mode every
// record is an insert; random change sequences with a version per change,
// delivered in random batches and redelivered in part, resolve (FINAL) to the
// state of the model, whatever the merge timing.
func TestDestinationVersioned_RandomOpsMatchModel(t *testing.T) {
	e := newEnv(t)
	table := e.table(versionedDDL)

	rapid.Check(t, func(rt *rapid.T) {
		if _, err := e.db.Exec("TRUNCATE TABLE " + table); err != nil {
			rt.Fatal(err)
		}

		dest, err := e.open(table, versionedCfg)
		if err != nil {
			rt.Fatal(err)
		}

		ops := genOps(rt, "ops", 1, 20)

		// Versions rise with arrival order, as a source's log position does.
		model := map[int]string{}

		recs := make([]opencdc.Record, len(ops))

		for i, o := range ops {
			version := i + 1

			switch o.kind {
			case opencdc.OperationDelete:
				delete(model, o.key)

				recs[i] = rec(o.kind, o.key, nil)
				recs[i].Payload.Before = opencdc.StructuredData{"id": o.key, "version": version}
			default:
				model[o.key] = o.name
				recs[i] = rec(o.kind, o.key, opencdc.StructuredData{"id": o.key, "name": o.name, "version": version})
			}
		}

		deliver := func(rs []opencdc.Record) {
			n, err := dest.Write(context.Background(), rs)
			if err != nil || n != len(rs) {
				rt.Fatalf("Write = %d, %v; want %d, nil", n, err, len(rs))
			}
		}

		rest := recs
		for _, b := range batches(rt, ops) {
			deliver(rest[:len(b)])
			rest = rest[len(b):]
		}

		// A crash redelivers a suffix of what was acknowledged.
		from := rapid.IntRange(0, len(recs)-1).Draw(rt, "redeliver from")
		deliver(recs[from:])

		if got := e.final(table); fmt.Sprint(got) != fmt.Sprint(model) {
			rt.Fatalf("FINAL = %v, model = %v, ops = %+v", got, model, ops)
		}
	})
}
