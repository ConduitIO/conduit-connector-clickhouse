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

// Package tableinfo reads what the connector needs to know about a table from
// ClickHouse's system tables.
package tableinfo

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/conduitio-labs/conduit-connector-clickhouse/codes"
	"github.com/jmoiron/sqlx"
)

// Engine returns the table engine name (`system.tables.engine`, for example
// `MergeTree` or `ReplicatedReplacingMergeTree`). database is the database
// named in the connection URL; when it is empty the session's current
// database is used. A table that does not exist, or that the user cannot see,
// is a codes.TableNotFound error.
func Engine(ctx context.Context, db *sqlx.DB, database, table string) (string, error) {
	const query = "SELECT engine FROM system.tables WHERE database = if(? = '', currentDatabase(), ?) AND name = ?"

	var engine string

	err := db.QueryRowxContext(ctx, query, database, database, table).Scan(&engine)
	if errors.Is(err, sql.ErrNoRows) {
		return "", &codes.Error{
			Code:  codes.TableNotFound,
			Param: "table",
			Msg:   fmt.Sprintf("table %q does not exist in database %q, or the user cannot see it", table, database),
			Fix:   "create the table, or fix `table` and the database in `url`; check the user's grants on system.tables",
			Err:   err,
		}
	}

	if err != nil {
		return "", fmt.Errorf("select table engine: %w", err)
	}

	return engine, nil
}
