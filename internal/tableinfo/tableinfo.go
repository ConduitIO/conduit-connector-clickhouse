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

// Info is what system.tables says about a table.
type Info struct {
	// Engine is the engine name, for example `MergeTree` or
	// `ReplicatedReplacingMergeTree`.
	Engine string
	// EngineFull is the engine with its arguments and clauses, for example
	// `ReplacingMergeTree(version, is_deleted) ORDER BY id`.
	EngineFull string
	// SortingKey is the table's sorting key expression, for example `id, ts`.
	SortingKey string
}

// Column is a row of system.columns.
type Column struct {
	Name string
	// Type is the type as ClickHouse prints it, for example `Nullable(String)`.
	Type string
	// DefaultKind is DEFAULT, MATERIALIZED, ALIAS or "" when the column has
	// no default expression.
	DefaultKind string
}

const databaseIs = "database = if(? = '', currentDatabase(), ?)"

// Describe returns the engine of the table. database is the database named
// in the connection URL; when it is empty the session's current database is
// used. A table that does not exist, or that the user cannot see, is a
// codes.TableNotFound error.
func Describe(ctx context.Context, db *sqlx.DB, database, table string) (Info, error) {
	var info Info

	err := db.QueryRowxContext(ctx, "SELECT engine, engine_full, sorting_key FROM system.tables WHERE "+databaseIs+" AND name = ?", //nolint:lll // message text
		database, database, table).Scan(&info.Engine, &info.EngineFull, &info.SortingKey)
	if errors.Is(err, sql.ErrNoRows) {
		return Info{}, &codes.Error{
			Code:  codes.TableNotFound,
			Param: "table",
			Msg:   fmt.Sprintf("table %q does not exist in database %q, or the user cannot see it", table, database),
			Fix:   "create the table, or fix `table` and the database in `url`; check the user's grants on system.tables",
			Err:   err,
		}
	}

	if err != nil {
		return Info{}, fmt.Errorf("select table engine: %w", err)
	}

	return info, nil
}

// Engine returns the engine name of the table; see Describe.
func Engine(ctx context.Context, db *sqlx.DB, database, table string) (string, error) {
	info, err := Describe(ctx, db, database, table)

	return info.Engine, err
}

// Columns returns the columns of the table in table order.
func Columns(ctx context.Context, db *sqlx.DB, database, table string) ([]Column, error) {
	rows, err := db.QueryxContext(ctx,
		"SELECT name, type, default_kind FROM system.columns WHERE "+databaseIs+" AND table = ? ORDER BY position",
		database, database, table)
	if err != nil {
		return nil, fmt.Errorf("select columns: %w", err)
	}
	defer rows.Close()

	var cols []Column

	for rows.Next() {
		var c Column
		if err := rows.Scan(&c.Name, &c.Type, &c.DefaultKind); err != nil {
			return nil, fmt.Errorf("scan column: %w", err)
		}

		cols = append(cols, c)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read columns: %w", err)
	}

	return cols, nil
}
