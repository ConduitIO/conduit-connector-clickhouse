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
	"fmt"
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
}

// GenerateRecord generates a random opencdc.Record.
func (d *driver) GenerateRecord(_ *testing.T, operation opencdc.Operation) opencdc.Record {
	atomic.AddInt32(&d.id, 1)

	return opencdc.Record{
		Position:  nil,
		Operation: operation,
		Metadata: map[string]string{
			metadataFieldTable: d.Config.SourceConfig[config.Table],
		},
		Key: opencdc.StructuredData{
			"Int32Type": d.id,
		},
		Payload: opencdc.Change{After: opencdc.RawData(
			fmt.Sprintf(`{"Int32Type":%d,"StringType":"%s"}`, d.id, uuid.NewString()),
		)},
	}
}

func TestAcceptance(t *testing.T) {
	cfg := prepareConfig(t)
	// The destination rejects parameters it does not declare, so it gets only
	// the ones it has.
	destCfg := map[string]string{
		config.URL:        cfg[config.URL],
		config.Table:      cfg[config.Table],
		config.KeyColumns: cfg[config.KeyColumns],
	}

	sdk.AcceptanceTest(t, &driver{
		ConfigurableAcceptanceTestDriver: sdk.ConfigurableAcceptanceTestDriver{
			Config: sdk.ConfigurableAcceptanceTestDriverConfig{
				Connector:         Connector,
				SourceConfig:      cfg,
				DestinationConfig: destCfg,
				BeforeTest: func(t *testing.T) {
					is := is.New(t)
					err := createTable(cfg[config.URL], cfg[config.Table])
					is.NoErr(err)
				},
				AfterTest: func(t *testing.T) {
					is := is.New(t)
					err := dropTables(cfg[config.URL], cfg[config.Table])
					is.NoErr(err)
				},
			},
		},
	})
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
func createTable(url, table string) error {
	db, err := sqlx.Open(driverName, url)
	if err != nil {
		return fmt.Errorf("open connection: %w", err)
	}
	defer db.Close()

	_, err = db.Exec(fmt.Sprintf(`
	CREATE TABLE %s
	(
		Int32Type Int32,
		StringType String
	) ENGINE ReplacingMergeTree() PRIMARY KEY Int32Type;`, table))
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
