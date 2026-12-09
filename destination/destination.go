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

package destination

import (
	"context"
	"fmt"

	"github.com/conduitio-labs/conduit-connector-clickhouse/destination/writer"
	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/jmoiron/sqlx"
)

// driverName is a database driver name.
const driverName = "clickhouse"

// Destination is a Clickhouse destination plugin.
type Destination struct {
	sdk.UnimplementedDestination

	config Config
	db     *sqlx.DB
	writer *writer.Writer
}

// NewDestination initialises a new Destination.
func NewDestination() sdk.Destination {
	return sdk.DestinationWithMiddleware(&Destination{})
}

// Config returns the destination configuration the SDK decodes into.
func (d *Destination) Config() sdk.DestinationConfig {
	return &d.config
}

// Open connects to ClickHouse and checks the table against the configuration.
func (d *Destination) Open(ctx context.Context) (err error) {
	sdk.Logger(ctx).Info().Msg("Opening a ClickHouse Destination...")

	db, err := sqlx.Open(driverName, d.config.URL)
	if err != nil {
		return fmt.Errorf("open connection: %w", err)
	}

	d.db = db

	database, err := d.config.Database(ctx)
	if err != nil {
		return err
	}

	d.writer, err = writer.NewWriter(ctx, writer.Params{
		DB:              db,
		Database:        database,
		Table:           d.config.Table,
		KeyColumns:      d.config.KeyColumns,
		Mode:            writer.Mode(d.config.WriteMode),
		VersionColumn:   d.config.VersionColumn,
		VersionFrom:     d.config.VersionFrom,
		DeletedColumn:   d.config.DeletedColumn,
		AllowedTables:   d.config.TablesAllowed,
		MutationTimeout: d.config.MutationTimeout,
		UseDefaults:     d.config.UseDefaults,
	})
	if err != nil {
		return err
	}

	sdk.Logger(ctx).Info().Str("write.mode", string(d.writer.Mode())).Msg("ClickHouse Destination is open")

	return nil
}

// Write writes records into ClickHouse and returns how many records, from
// the start of the batch, are durably handled.
func (d *Destination) Write(ctx context.Context, records []opencdc.Record) (int, error) {
	return d.writer.Write(ctx, records)
}

// Teardown gracefully closes connections.
func (d *Destination) Teardown(ctx context.Context) error {
	sdk.Logger(ctx).Info().Msg("Tearing down the ClickHouse Destination")

	if d.db != nil {
		return d.db.Close()
	}

	return nil
}
