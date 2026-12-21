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
	"encoding/json"
	"os"
	"slices"
	"testing"

	"github.com/conduitio/conduit-commons/opencdc"
)

// TestUpgrade_FromV010 is phase 2 of test/upgrade/run.sh. Phase 1 ran the
// v0.1.0 source against real tables, one per ordering type (an integer and
// the Date, DateTime and DateTime64 types whose v0.1.0 positions hold a
// JSON-encoded Go time) and stopped it after a record, once in
// the middle of the snapshot and once during change capture, then wrote more
// rows. This test resumes each table from the version 1 position v0.1.0
// stored and checks the upgrade loses nothing:
//
//   - every row v0.1.0 had not delivered is delivered (no skip);
//   - the only rows delivered twice are those that share the ordering value
//     of the last delivered row (at-least-once on the inclusive resume), so a
//     resume that ignored the position and started over fails too.
//
// It is skipped unless CLICKHOUSE_UPGRADE_FIXTURE names phase 1's output.
func TestUpgrade_FromV010(t *testing.T) {
	path := os.Getenv("CLICKHOUSE_UPGRADE_FIXTURE")
	if path == "" {
		t.Skip("CLICKHOUSE_UPGRADE_FIXTURE is not set: run test/upgrade/run.sh")
	}

	b, err := os.ReadFile(path) //nolint:gosec // the path is the fixture run.sh wrote
	if err != nil {
		t.Fatal(err)
	}

	var cases []struct {
		Name      string `json:"name"`
		Table     string `json:"table"`
		Position  string `json:"position"`
		Delivered []int  `json:"delivered"`
		Rows      []struct {
			ID int    `json:"id"`
			TS uint64 `json:"ts"`
		} `json:"rows"`
	}

	if err := json.Unmarshal(b, &cases); err != nil {
		t.Fatal(err)
	}

	// Five ordering types (UInt64, DateTime in UTC and in Europe/Berlin,
	// DateTime64(3), Date), each stopped mid-snapshot, and all but DateTime64
	// during change capture: v0.1.0 never reaches change capture on a
	// DateTime64 column with sub-second values (see phase 1).
	if len(cases) != 9 {
		t.Fatalf("fixture has %d cases, want 9 (5 ordering types mid-snapshot, 4 in change capture)", len(cases))
	}

	for _, c := range cases {
		t.Run(c.Name, func(t *testing.T) {
			e := newEnv(t)
			t.Cleanup(func() { _, _ = e.db.ExecContext(context.Background(), "DROP TABLE IF EXISTS "+c.Table+" SYNC") })

			tsOf := map[int]uint64{}
			for _, r := range c.Rows {
				tsOf[r.ID] = r.TS
			}

			last := c.Delivered[len(c.Delivered)-1]

			it, err := e.open(e.params(c.Table), opencdc.Position(c.Position))
			if err != nil {
				t.Fatalf("open v0.2.0 on the v0.1.0 position %s: %v", c.Position, err)
			}

			got := ids(t, readN(t, it, 1000))

			seen := map[int]int{}
			for _, id := range got {
				seen[id]++
			}

			for _, r := range c.Rows {
				before := slices.Contains(c.Delivered, r.ID)

				switch {
				case !before && seen[r.ID] == 0:
					t.Errorf("row id=%d ts=%d was never delivered: skipped across the upgrade", r.ID, r.TS)
				case seen[r.ID] > 1:
					t.Errorf("row id=%d delivered %d times after the upgrade", r.ID, seen[r.ID])
				case before && seen[r.ID] > 0 && r.TS != tsOf[last]:
					t.Errorf("row id=%d ts=%d was delivered before the upgrade and again after it: "+
						"only rows at the last ordering value (ts=%d) may repeat", r.ID, r.TS, tsOf[last])
				}
			}

			t.Logf("v0.1.0 delivered %v at %s; v0.2.0 delivered %v", c.Delivered, c.Position, got)
		})
	}
}
