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
	"math/rand/v2"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
)

const (
	chaosTotal = 200000
	chaosBatch = 1000

	envChaosTable = "CHAOS_TABLE"
	envChaosStart = "CHAOS_START"
	envChaosAcks  = "CHAOS_ACKS"
	envChaosMode  = "CHAOS_MODE"
)

// TestChaosHelper is the writer process the chaos test kills; it does
// nothing unless the parent started it.
func TestChaosHelper(t *testing.T) {
	table := os.Getenv(envChaosTable)
	if table == "" {
		t.Skip("helper process of TestDestinationChaos_KillMinus9")
	}

	start, _ := strconv.Atoi(os.Getenv(envChaosStart))

	//nolint:gosec // test: the path comes from the parent test
	acks, err := os.OpenFile(os.Getenv(envChaosAcks), os.O_APPEND|os.O_WRONLY|os.O_CREATE, 0o600)
	if err != nil {
		t.Fatal(err)
	}

	e := &env{t: t, url: os.Getenv("CLICKHOUSE_URL")}
	cfg := map[string]string{"write.mode": os.Getenv(envChaosMode)}

	if os.Getenv(envChaosMode) == "versioned" {
		for k, v := range versionedCfg {
			cfg[k] = v
		}

		cfg["write.mode"] = "versioned"
	}

	dest, err := e.open(table, cfg)
	if err != nil {
		t.Fatal(err)
	}

	for from := start; from < chaosTotal; from += chaosBatch {
		recs := make([]opencdc.Record, 0, chaosBatch)

		for id := from; id < from+chaosBatch && id < chaosTotal; id++ {
			recs = append(recs, rec(opencdc.OperationCreate, id,
				opencdc.StructuredData{"id": id, "name": "x", "version": 1}))
		}

		n, err := dest.Write(context.Background(), recs)
		if err != nil || n != len(recs) {
			t.Fatalf("Write = %d, %v", n, err)
		}

		// The acknowledgement the SDK would send upstream: only after Write
		// returned.
		if _, err := fmt.Fprintf(acks, "%d\n", from+n); err != nil {
			t.Fatal(err)
		}

		_ = acks.Sync()
	}
}

func lastAck(t *testing.T, path string) int {
	t.Helper()

	b, err := os.ReadFile(path)
	if err != nil {
		return 0
	}

	lines := strings.Fields(string(b))
	if len(lines) == 0 {
		return 0
	}

	n, err := strconv.Atoi(lines[len(lines)-1])
	if err != nil {
		t.Fatal(err)
	}

	return n
}

// TestDestinationChaos_KillMinus9: a writer process is killed with SIGKILL at
// random instants, mid-batch included, and restarted from the last
// acknowledged record, as the SDK redelivers everything not acknowledged.
// Every record must be in the table at the end (zero loss); duplicates are
// allowed only where the mode's contract allows them: plain may hold some,
// versioned collapses to exactly one row per key.
func TestDestinationChaos_KillMinus9(t *testing.T) {
	if testing.Short() {
		t.Skip("chaos test")
	}

	for _, mode := range []string{"plain", "versioned"} {
		t.Run(mode, func(t *testing.T) {
			e := newEnv(t)

			ddl := `CREATE TABLE %s (id Int32, name String, version UInt64) ENGINE = MergeTree ORDER BY id`
			if mode == "versioned" {
				ddl = `CREATE TABLE %s (id Int32, name String, version UInt64, is_deleted UInt8)
					ENGINE = ReplacingMergeTree(version, is_deleted) ORDER BY id`
			}

			table := e.table(ddl)
			acks := t.TempDir() + "/acks"
			kills := 0

			for lastAck(t, acks) < chaosTotal {
				//nolint:gosec // test: re-runs this test binary
				cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestChaosHelper$", "-test.count=1")
				cmd.Env = append(os.Environ(),
					envChaosTable+"="+table, envChaosAcks+"="+acks, envChaosMode+"="+mode,
					fmt.Sprintf("%s=%d", envChaosStart, lastAck(t, acks)))

				if err := cmd.Start(); err != nil {
					t.Fatal(err)
				}

				done := make(chan error, 1)
				go func() { done <- cmd.Wait() }()

				select {
				case err := <-done:
					if err != nil {
						t.Fatalf("helper failed without being killed: %v", err)
					}
				//nolint:gosec // test: the kill instant needs no secure randomness
				case <-time.After(time.Duration(300+rand.IntN(400)) * time.Millisecond):
					_ = cmd.Process.Signal(syscall.SIGKILL)
					// A non-nil exit error is the expected outcome of the kill.
					if err := <-done; err == nil {
						t.Logf("helper exited cleanly before SIGKILL landed")
					}
					kills++
				}
			}

			t.Logf("killed %d writer processes", kills)

			if kills < 3 {
				t.Fatalf("only %d kills: the workload is too small to exercise a crash mid-batch", kills)
			}

			var distinct, total int

			if err := e.db.Get(&distinct, "SELECT uniqExact(id) FROM "+table); err != nil {
				t.Fatal(err)
			}

			if err := e.db.Get(&total, "SELECT count() FROM "+table); err != nil {
				t.Fatal(err)
			}

			if distinct != chaosTotal {
				t.Fatalf("%d distinct ids in the table, want %d: records were lost (kills: %d)", distinct, chaosTotal, kills)
			}

			if mode == "versioned" {
				if final := len(e.final(table)); final != chaosTotal {
					t.Fatalf("%d rows after FINAL, want %d: versioned redelivery must collapse", final, chaosTotal)
				}
			}

			t.Logf("%s: %d rows for %d records (%d redelivered duplicates)", mode, total, chaosTotal, total-chaosTotal)
		})
	}
}
