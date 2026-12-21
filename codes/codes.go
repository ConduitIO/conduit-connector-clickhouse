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

// Package codes holds the connector's stable error codes and the error type
// that carries them. A code is part of the connector's public contract:
// tooling and agents match on it, so a code is never renamed or reused.
package codes

import (
	"errors"
	"fmt"
)

// TableNotFound: the configured table does not exist in the database named by
// the connection URL (or the user cannot see it).
const TableNotFound = "CLICKHOUSE_TABLE_NOT_FOUND"

// EngineUnsupportedOp: the table's engine, or the configured write.mode, cannot
// apply an update or delete record, and the record was not written.
const EngineUnsupportedOp = "CLICKHOUSE_ENGINE_UNSUPPORTED_OP"

// VersionUndefined: write.mode versioned needs a version for every record and
// the configuration or the record does not provide one.
const VersionUndefined = "CLICKHOUSE_VERSION_UNDEFINED"

// ValueUnsupported: a record value cannot be stored in its column exactly
// (type mismatch, out of range, precision or scale that would be lost, a
// column type the connector cannot write).
const ValueUnsupported = "CLICKHOUSE_VALUE_UNSUPPORTED"

// NullViolation: a null for a column that is not Nullable.
const NullViolation = "CLICKHOUSE_NULL_VIOLATION"

// SchemaDrift: a record carries a column the table does not have, or lacks a
// column a versioned write needs.
const SchemaDrift = "CLICKHOUSE_SCHEMA_DRIFT"

// TableNotAllowed: the record's `clickhouse.table` metadata names a table that
// is neither the configured table nor in tables.allowed.
const TableNotAllowed = "CLICKHOUSE_TABLE_NOT_ALLOWED"

// MutationNotApplied: an ALTER TABLE ... UPDATE/DELETE did not finish.
const MutationNotApplied = "CLICKHOUSE_MUTATION_NOT_APPLIED"

// ConfigInvalid: the configuration is inconsistent with the table.
const ConfigInvalid = "CLICKHOUSE_CONFIG_INVALID"

// SourceOrderingUndeclared: the source needs `ordering.guarantee:
// insert-monotonic`, the declaration that every new row has an ordering value
// above every value the source has read.
const SourceOrderingUndeclared = "CLICKHOUSE_SOURCE_ORDERING_UNDECLARED"

// SourceRewound: every row of the table is below the source's cursor, so the
// table was truncated, recreated or restored; rows inserted from here on
// would be skipped.
const SourceRewound = "CLICKHOUSE_SOURCE_REWOUND"

// PositionMismatch: the table or the configuration no longer matches what the
// position was written for (a column the row hash covers was dropped or
// changed type, or orderingColumn or keyColumns changed), so resuming could
// skip or repeat rows.
const PositionMismatch = "CLICKHOUSE_POSITION_MISMATCH"

// PositionUnsupported: the position cannot be read back exactly.
const PositionUnsupported = "CLICKHOUSE_POSITION_UNSUPPORTED"

// PositionConversionFailed: converting a version 1 position failed on the
// server or the connection (a timeout, a dropped connection, a restart). The
// position is valid and unchanged; the error is retryable. It is distinct
// from PositionUnsupported: resetting the position here would skip rows with
// snapshot: false.
const PositionConversionFailed = "CLICKHOUSE_POSITION_CONVERSION_FAILED"

// ColumnMissing: a record lacks a column the table needs; ClickHouse would
// store the type's zero value (0, "", 1970-01-01) in its place.
const ColumnMissing = "CLICKHOUSE_COLUMN_MISSING"

// RowNotFound: an update record names a key with no row in the table; the
// mutation would match nothing and store nothing.
const RowNotFound = "CLICKHOUSE_ROW_NOT_FOUND"

// Error is an error with a stable code, the configuration parameter it
// concerns and a suggested fix.
type Error struct {
	// Code is the stable error code, for example CLICKHOUSE_TABLE_NOT_FOUND.
	Code string
	// Param is the configuration parameter the error concerns, if any.
	Param string
	// Msg says what happened.
	Msg string
	// Fix says what the operator can do about it.
	Fix string
	// Err is the underlying error, if any.
	Err error
}

func (e *Error) Error() string {
	s := fmt.Sprintf("[%s] %s", e.Code, e.Msg)
	if e.Param != "" {
		s += fmt.Sprintf(" (parameter %q)", e.Param)
	}
	if e.Err != nil {
		s += ": " + e.Err.Error()
	}
	if e.Fix != "" {
		s += ". Fix: " + e.Fix
	}

	return s
}

// Unwrap returns the underlying error.
func (e *Error) Unwrap() error { return e.Err }

// Of returns the code of the first *Error in err's chain, or "".
func Of(err error) string {
	var e *Error
	if errors.As(err, &e) {
		return e.Code
	}

	return ""
}
