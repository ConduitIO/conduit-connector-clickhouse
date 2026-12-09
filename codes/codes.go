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
