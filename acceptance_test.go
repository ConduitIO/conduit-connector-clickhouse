// Copyright © 2022 Meroxa, Inc. & Yalantis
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

package clickhouse

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/conduitio-labs/conduit-connector-clickhouse/config"
	"github.com/conduitio-labs/conduit-connector-clickhouse/test"
	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	"github.com/matryer/is"
)

const (
	// driverName is a database driver name.
	driverName = "clickhouse"
	// metadataFieldTable is a name of a record metadata field that stores a ClickHouse table name.
	metadataFieldTable = "clickhouse.table"
)

type driver struct {
	sdk.ConfigurableAcceptanceTestDriver

	id int32
	// variant shapes the records and the table of one run of the suite.
	variant variant
	// readAll, when set, reads the destination back with FINAL.
	readAll func(t *testing.T) []opencdc.Record
}

// variant is one way to run the suite: a write mode with the table it needs.
type variant struct {
	// ddl creates the table (%s is its name).
	ddl string
	// destParams are destination parameters besides url, table and keyColumns.
	destParams map[string]string
	// versioned adds Version and IsDeleted to every payload.
	versioned bool
	// idempotent is the destination's idempotence claim.
	idempotent sdk.IdempotencyClaim
}

// ReadAllFromDestination reads the stored rows with FINAL, so that a
// ReplacingMergeTree table shows what a reader sees after merges, and
// replayed versions count once. The other variants read through the source.
func (d *driver) ReadAllFromDestination(t *testing.T) []opencdc.Record {
	t.Helper()

	if d.readAll != nil {
		return d.readAll(t)
	}

	recs, _ := d.ReadAllFromSource(t)

	return recs
}

func (d *driver) payload(id int32, s string) string {
	if d.variant.versioned {
		return fmt.Sprintf(`{"Int32Type":%d,"IsDeleted":0,"StringType":"%s","Version":%d}`, id, s, id)
	}

	return fmt.Sprintf(`{"Int32Type":%d,"StringType":"%s"}`, id, s)
}

// GenerateRecord generates a random opencdc.Record.
func (d *driver) GenerateRecord(_ *testing.T, operation opencdc.Operation) opencdc.Record {
	atomic.AddInt32(&d.id, 1)

	return opencdc.Record{
		Position:  opencdc.Position(fmt.Sprintf("pos-%d", d.id)),
		Operation: operation,
		Metadata: map[string]string{
			metadataFieldTable: d.Config.SourceConfig[config.Table],
		},
		Key: opencdc.StructuredData{
			"Int32Type": d.id,
		},
		Payload: opencdc.Change{After: opencdc.RawData(d.payload(d.id, uuid.NewString()))},
	}
}

// GenerateLargeRecord generates a record whose StringType is size bytes long.
func (d *driver) GenerateLargeRecord(t *testing.T, operation opencdc.Operation, size int) opencdc.Record {
	t.Helper()

	r := d.GenerateRecord(t, operation)
	id := atomic.LoadInt32(&d.id)
	r.Payload.After = opencdc.RawData(d.payload(id, strings.Repeat("x", size)))

	return r
}

const plainDDL = `CREATE TABLE %s (Int32Type Int32, StringType String)
	ENGINE ReplacingMergeTree() PRIMARY KEY Int32Type`

var (
	// plainVariant: the default write mode on a table that only receives
	// inserts. A redelivered record is inserted again.
	plainVariant = variant{ddl: plainDDL, idempotent: sdk.IdempotenceNo}
	// mutationVariant: write.mode mutation on a MergeTree table.
	mutationVariant = variant{
		ddl:        `CREATE TABLE %s (Int32Type Int32, StringType String) ENGINE MergeTree ORDER BY Int32Type`,
		destParams: map[string]string{"write.mode": "mutation"},
		idempotent: sdk.IdempotenceNo,
	}
	// versionedVariant: write.mode versioned on a ReplacingMergeTree with a
	// version and an is_deleted column: a replayed record collapses.
	versionedVariant = variant{
		ddl: `CREATE TABLE %s (Int32Type Int32, StringType String, Version UInt64, IsDeleted UInt8)
			ENGINE ReplacingMergeTree(Version, IsDeleted) ORDER BY Int32Type`,
		destParams: map[string]string{
			"write.mode": "versioned", "version.column": "Version", "version.from": "payload:Version",
			"deleted.column": "IsDeleted",
		},
		versioned:  true,
		idempotent: sdk.IdempotenceYes,
	}
)

func TestAcceptance(t *testing.T) {
	runAcceptance(t, false, plainVariant)
}

// TestAcceptanceV2 runs suite v2 (SDK acceptance revision in the report) in
// every write mode.
func TestAcceptanceV2(t *testing.T) {
	t.Run("plain", func(t *testing.T) { runAcceptance(t, true, plainVariant) })
	t.Run("mutation", func(t *testing.T) { runAcceptance(t, true, mutationVariant) })
	t.Run("versioned", func(t *testing.T) { runAcceptance(t, true, versionedVariant) })
}

func runAcceptance(t *testing.T, v2 bool, v variant) {
	cfg := prepareConfig(t)
	// The destination rejects parameters it does not declare, so it gets only
	// the ones it has.
	destCfg := map[string]string{
		config.URL:        cfg[config.URL],
		config.Table:      cfg[config.Table],
		config.KeyColumns: cfg[config.KeyColumns],
	}
	for k, val := range v.destParams {
		destCfg[k] = val
	}

	run := sdk.AcceptanceTest
	if v2 {
		run = sdk.AcceptanceTestV2
	}

	d := &driver{
		variant: v,
		ConfigurableAcceptanceTestDriver: sdk.ConfigurableAcceptanceTestDriver{
			Config: sdk.ConfigurableAcceptanceTestDriverConfig{
				Connector:         Connector,
				SourceConfig:      cfg,
				DestinationConfig: destCfg,
				Capabilities: sdk.AcceptanceCapabilities{
					Destination: sdk.DestinationCapabilities{Idempotence: v.idempotent},
				},
				BeforeTest: func(t *testing.T) {
					is := is.New(t)
					err := createTable(cfg[config.URL], cfg[config.Table], v.ddl)
					is.NoErr(err)
				},
				AfterTest: func(t *testing.T) {
					is := is.New(t)
					err := dropTables(cfg[config.URL], cfg[config.Table])
					is.NoErr(err)
				},
			},
		},
	}

	if v.versioned {
		d.readAll = func(t *testing.T) []opencdc.Record { return readFinal(t, cfg[config.URL], cfg[config.Table]) }
	} else {
		d.Config.ReadAllFromSource = true
	}

	run(t, d)
}

// readFinal reads every row of the table with FINAL as records whose payload
// is the row as JSON, the way the source writes it.
func readFinal(t *testing.T, url, table string) []opencdc.Record {
	t.Helper()

	db, err := sqlx.Open(driverName, url)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	//nolint:sqlclosecheck // false positive, see: https://github.com/ryanrolds/sqlclosecheck/issues/35
	rows, err := db.Queryx("SELECT * FROM " + table + " FINAL ORDER BY Int32Type")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()

	var recs []opencdc.Record

	for rows.Next() {
		row := map[string]any{}
		if err := rows.MapScan(row); err != nil {
			t.Fatal(err)
		}

		b, err := json.Marshal(row)
		if err != nil {
			t.Fatal(err)
		}

		recs = append(recs, opencdc.Record{
			Key:     opencdc.StructuredData{"Int32Type": row["Int32Type"]},
			Payload: opencdc.Change{After: opencdc.RawData(b)},
		})
	}

	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}

	return recs
}

// prepareConfig receives the connection URL from the environment variable
// and prepares configuration map.
func prepareConfig(t *testing.T) map[string]string {
	url := test.URL(t)

	return map[string]string{
		config.URL:               url,
		config.Table:             fmt.Sprintf("CONDUIT_TEST_%s", randString(6)),
		config.KeyColumns:        "Int32Type",
		config.OrderingColumn:    "Int32Type",
		config.OrderingGuarantee: "insert-monotonic",
		config.Snapshot:          "true",
		config.BatchSize:         "1000",
	}
}

// createTable creates test table.
func createTable(url, table, ddl string) error {
	db, err := sqlx.Open(driverName, url)
	if err != nil {
		return fmt.Errorf("open connection: %w", err)
	}
	defer db.Close()

	_, err = db.Exec(fmt.Sprintf(ddl, table))
	if err != nil {
		return fmt.Errorf("execute create table query: %w", err)
	}

	return nil
}

// dropTables drops test table and tracking test table if exists.
func dropTables(url, table string) error {
	db, err := sqlx.Open(driverName, url)
	if err != nil {
		return fmt.Errorf("open connection: %w", err)
	}
	defer db.Close()

	_, err = db.Exec(fmt.Sprintf("DROP TABLE %s", table))
	if err != nil {
		return fmt.Errorf("execute drop table query: %w", err)
	}

	return nil
}

// generates a random string of length n.
func randString(n int) string {
	b := make([]byte, n)
	rand.Read(b)

	return hex.EncodeToString(b)
}
