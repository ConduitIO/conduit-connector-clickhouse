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

package source

import (
	"context"
	"errors"

	"github.com/conduitio-labs/conduit-connector-clickhouse/config"
	sdk "github.com/conduitio/conduit-connector-sdk"
)

// Config is the source configuration.
type Config struct {
	sdk.DefaultSourceMiddleware
	config.Config

	// OrderingColumn is a name of a column that the connector will use for ordering rows.
	// It must not be Nullable. Rows that tie on it are told apart by the key
	// columns, so the order is total.
	OrderingColumn string `json:"orderingColumn" validate:"required"`
	// OrderingGuarantee is the declaration that the ordering column is
	// insert-monotonic: every row that appears in the table has an ordering
	// value strictly greater than every value this source has read, including
	// after deletes, TTL and truncation. The source cannot verify it, and a
	// row inserted at or below the cursor is never read, so the source
	// refuses to start without it (CLICKHOUSE_SOURCE_ORDERING_UNDECLARED).
	// The only value is `insert-monotonic`. A table that cannot give the
	// guarantee (late inserts, replica lag, a `DateTime` that two inserts can
	// share) is not a table this source can read.
	OrderingGuarantee string `json:"ordering.guarantee" validate:"inclusion=insert-monotonic"`
	// Snapshot determines whether the connector
	// will take a snapshot of the entire table before it starts reading the append-only tail (new rows only).
	Snapshot bool `json:"snapshot" default:"true"`
	// BatchSize is a size of rows batch.
	BatchSize int `json:"batchSize" validate:"gt=0,lt=100001" default:"1000"`
}

// Validate is called by the SDK after the configuration is decoded.
func (c *Config) Validate(ctx context.Context) error {
	return errors.Join(c.DefaultSourceMiddleware.Validate(ctx), c.Config.Validate())
}
