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

//go:generate mockgen -destination mock/destination.go -package mock . Writer

package destination

import (
	"context"
	"fmt"

	"github.com/conduitio-labs/conduit-connector-clickhouse/destination/writer"
	"github.com/conduitio-labs/conduit-connector-clickhouse/internal/tableinfo"
	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/jmoiron/sqlx"
)

// driverName is a database driver name.
const driverName = "clickhouse"

type engineName string

const (
	mergeTree                    engineName = "MergeTree"
	replacingMergeTree           engineName = "ReplacingMergeTree"
	summingMergeTree             engineName = "SummingMergeTree"
	aggregatingMergeTree         engineName = "AggregatingMergeTree"
	collapsingMergeTree          engineName = "CollapsingMergeTree"
	versionedCollapsingMergeTree engineName = "VersionedCollapsingMergeTree"
	graphiteMergeTree            engineName = "GraphiteMergeTree"
	distributed                  engineName = "Distributed"
	merge                        engineName = "Merge"
)

var engines = map[engineName]struct{}{
	mergeTree:                    {},
	replacingMergeTree:           {},
	summingMergeTree:             {},
	aggregatingMergeTree:         {},
	collapsingMergeTree:          {},
	versionedCollapsingMergeTree: {},
	graphiteMergeTree:            {},
	distributed:                  {},
	merge:                        {},
}

// Writer defines a writer interface needed for the Destination.
type Writer interface {
	Insert(context.Context, opencdc.Record) error
	Update(context.Context, opencdc.Record) error
	Delete(context.Context, opencdc.Record) error
}

// Destination is a Clickhouse destination plugin.
type Destination struct {
	sdk.UnimplementedDestination

	config Config
	db     *sqlx.DB
	writer Writer
}

// NewDestination initialises a new Destination.
func NewDestination() sdk.Destination {
	return sdk.DestinationWithMiddleware(&Destination{})
}

// Config returns the destination configuration the SDK decodes into.
func (d *Destination) Config() sdk.DestinationConfig {
	return &d.config
}

// Open initializes a publisher client.
func (d *Destination) Open(ctx context.Context) (err error) {
	sdk.Logger(ctx).Info().Msg("Opening a ClickHouse Destination...")

	db, err := sqlx.Open(driverName, d.config.URL)
	if err != nil {
		return fmt.Errorf("open connection: %w", err)
	}

	d.db = db

	supportsMutations, err := d.checkSupportMutations(ctx)
	if err != nil {
		return fmt.Errorf("check table engine: %w", err)
	}

	d.writer, err = writer.NewWriter(ctx, writer.Params{
		DB:                db,
		Table:             d.config.Table,
		KeyColumns:        d.config.KeyColumns,
		SupportsMutations: supportsMutations,
	})
	if err != nil {
		return fmt.Errorf("new writer: %w", err)
	}

	return nil
}

// Write writes records into a Destination.
func (d *Destination) Write(ctx context.Context, records []opencdc.Record) (int, error) {
	for i := range records {
		sdk.Logger(ctx).Debug().Bytes("record", records[i].Bytes()).
			Msg("Writing a record into ClickHouse Destination...")

		err := sdk.Util.Destination.Route(ctx, records[i],
			d.writer.Insert,
			d.writer.Update,
			d.writer.Delete,
			d.writer.Insert,
		)
		if err != nil {
			if records[i].Key != nil {
				return i, fmt.Errorf("key %s: %w", string(records[i].Key.Bytes()), err)
			}

			return i, fmt.Errorf("record with no key: %w", err)
		}
	}

	return len(records), nil
}

// Teardown gracefully closes connections.
func (d *Destination) Teardown(ctx context.Context) error {
	sdk.Logger(ctx).Info().Msg("Tearing down the ClickHouse Destination")

	if d.db != nil {
		return d.db.Close()
	}

	return nil
}

// checkSupportMutations checks that the table engine supports update or delete operations.
func (d *Destination) checkSupportMutations(ctx context.Context) (bool, error) {
	database, err := d.config.Database(ctx)
	if err != nil {
		return false, err
	}

	engine, err := tableinfo.Engine(ctx, d.db, database, d.config.Table)
	if err != nil {
		return false, err
	}

	_, supportsMutations := engines[engineName(engine)]

	return supportsMutations, nil
}
