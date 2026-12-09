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
	"errors"
	"time"

	"github.com/conduitio-labs/conduit-connector-clickhouse/config"
	sdk "github.com/conduitio/conduit-connector-sdk"
)

// Config is the destination configuration.
type Config struct {
	sdk.DefaultDestinationMiddleware
	config.Config

	// WriteMode is how records are applied. `plain` inserts create and
	// snapshot records and refuses update and delete records with
	// CLICKHOUSE_ENGINE_UNSUPPORTED_OP; a record redelivered after a crash is
	// inserted again, so a MergeTree table can hold duplicates. `mutation`
	// applies updates and deletes with ALTER TABLE ... UPDATE/DELETE and
	// waits for each mutation (mutations_sync = 2); mutations rewrite data
	// parts, so use it for low-rate corrections only. `versioned` writes
	// every record, deletes included, as an insert into a ReplacingMergeTree
	// table with a version column (and an is_deleted column for deletes);
	// a redelivered record has the same version and collapses at merge.
	// `auto` (the default) selects `versioned` for a ReplacingMergeTree table
	// when `version.column` is set, and `plain` otherwise.
	WriteMode string `json:"write.mode" default:"auto" validate:"inclusion=auto|plain|mutation|versioned"`
	// VersionColumn is the version column of the ReplacingMergeTree table
	// (the first argument of the engine). Needed by `versioned`.
	VersionColumn string `json:"version.column"`
	// VersionFrom says where the version of a record comes from:
	// `metadata:<key>` reads a record metadata value, `payload:<column>`
	// reads a payload field. The value must be monotonic per key and
	// identical every time the same change is read (a row version, a log
	// sequence number). It is converted to the column's type exactly. The
	// wall clock and opencdc.readAt are never used: readAt is stamped again
	// on every read. Needed by `versioned`.
	VersionFrom string `json:"version.from"`
	// DeletedColumn is the is_deleted column of the ReplacingMergeTree table
	// (the second argument of the engine). A delete record in `versioned`
	// mode is a row with this column set to 1.
	DeletedColumn string `json:"deleted.column"`
	// TablesAllowed lists tables, besides `table`, that the record metadata
	// `clickhouse.table` may name. Any other table name in the metadata is
	// refused with CLICKHOUSE_TABLE_NOT_ALLOWED.
	TablesAllowed []string `json:"tables.allowed"`
	// UseDefaults lets a record that has no value for a column with a DEFAULT
	// be inserted without it, so the server applies the default. Off by
	// default: a record that lacks a column is refused with
	// CLICKHOUSE_COLUMN_MISSING instead of getting the type's zero value or a
	// default nobody chose. A Nullable column with no value is NULL either way.
	UseDefaults bool `json:"columns.useDefaults" default:"false"`
	// MutationTimeout bounds the wait for one mutation in `mutation` mode.
	MutationTimeout time.Duration `json:"mutation.timeout" default:"5m"`
}

// Validate is called by the SDK after the configuration is decoded.
func (c *Config) Validate(ctx context.Context) error {
	var errs []error

	errs = append(errs, c.DefaultDestinationMiddleware.Validate(ctx), c.Config.Validate())

	if c.MutationTimeout <= 0 {
		errs = append(errs, errors.New(`"mutation.timeout" must be positive`))
	}

	return errors.Join(errs...)
}
