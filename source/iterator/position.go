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

package iterator

import (
	"encoding/json"
	"fmt"
	"math"
	"strconv"

	"github.com/conduitio-labs/conduit-connector-clickhouse/codes"
	"github.com/conduitio/conduit-commons/opencdc"
)

// positionVersion is the version of the serialized position. Version 1 (no
// version field) kept the last ordering value as a JSON `any`, which lost
// precision above 2^53 and could not tell a tie from a successor.
const positionVersion = 2

// paramPosition names the position in coded errors.
const paramPosition = "position"

// Typed is a value of a ClickHouse type, as the text ClickHouse prints for it
// (toString) and the column type to read it back with (CAST). Nothing in a
// position goes through a float or a JSON number.
type Typed struct {
	Type  string `json:"type"`
	Value string `json:"value"`
}

// Cursor is a point in the table's total order: the ordering value, then the
// key columns that break ties.
type Cursor struct {
	Ordering Typed   `json:"ordering"`
	Keys     []Typed `json:"keys"`
	// Hash is a hash of the whole row (sipHash128 over every column, hex).
	// It orders rows that tie on the ordering and key columns, so two rows
	// that differ in another column are both read.
	Hash string `json:"hash,omitempty"`
	// Seen is how many rows identical to this one (same hash) were already
	// handed out; a restart skips that many identical rows and no more.
	Seen int `json:"seen,omitempty"`

	// inclusive makes the next poll read rows equal to the cursor too. Only
	// a cursor converted from a version 1 position is inclusive.
	inclusive bool
}

// Position represents ClickHouse's position.
type Position struct {
	// Version is the version of the format; 0 is read as a version 1 position.
	Version int `json:"version,omitempty"`
	// Cursor is the last row handed out. The next poll reads rows strictly
	// after it in (ordering, keys) order.
	Cursor *Cursor `json:"cursor,omitempty"`
	// SnapshotEnd bounds the snapshot: while it is set the iterator reads
	// rows up to and including it, then continues as a tail.
	SnapshotEnd *Cursor `json:"snapshotEnd,omitempty"`

	// Hash records what the cursor's row hash covers and what the cursor
	// orders by, so a restart hashes the same columns even if the table has
	// grown new ones since.
	Hash *HashSpec `json:"hashSpec,omitempty"`

	// LastProcessedValue and LatestSnapshotValue are the version 1 fields,
	// read for an upgrade and never written.
	LastProcessedValue  any `json:"lastProcessedValue,omitempty"`
	LatestSnapshotValue any `json:"latestSnapshotValue,omitempty"`
}

// HashSpec is the fixed set of columns the row hash of a cursor covers, with
// the column types it was computed over, and the ordering and key columns the
// cursor was written for.
type HashSpec struct {
	// Columns are the hashed columns in table order, name and type.
	Columns []HashColumn `json:"columns"`
	// Ordering and Keys are orderingColumn and the key columns.
	Ordering string   `json:"ordering"`
	Keys     []string `json:"keys"`
}

// HashColumn is a column the row hash covers.
type HashColumn struct {
	Name string `json:"name"`
	Type string `json:"type"`
}

// legacy reports whether the position is a version 1 position.
func (p Position) legacy() bool {
	return p.Version == 0 && (p.LastProcessedValue != nil || p.LatestSnapshotValue != nil)
}

// ParseSDKPosition parses opencdc.Position and returns Position.
func ParseSDKPosition(position opencdc.Position) (*Position, error) {
	var pos Position

	if position == nil {
		return &pos, nil
	}

	if err := json.Unmarshal(position, &pos); err != nil {
		return nil, fmt.Errorf("unmarshal opencdc.Position into Position: %w", err)
	}

	if pos.Version > positionVersion {
		return nil, &codes.Error{
			Code: codes.PositionUnsupported, Param: paramPosition,
			Msg: fmt.Sprintf("the position has version %d; this connector reads up to %d", pos.Version, positionVersion),
			Fix: "upgrade the connector to the version that wrote the position",
		}
	}

	return &pos, nil
}

// marshal marshals Position and returns opencdc.Position or an error.
func (p Position) marshal() (opencdc.Position, error) {
	p.Version = positionVersion
	p.LastProcessedValue, p.LatestSnapshotValue = nil, nil

	positionBytes, err := json.Marshal(p)
	if err != nil {
		return nil, fmt.Errorf("marshal position: %w", err)
	}

	return positionBytes, nil
}

// legacyText renders a version 1 position value as the text to CAST. A
// number that came through float64 is exact only below 2^53: above that the
// value the position holds may not be the one the source last read, so the
// position is refused instead of guessed at.
func legacyText(v any) (string, error) {
	switch x := v.(type) {
	case string:
		return x, nil
	case float64:
		if math.Abs(x) >= 1<<53 {
			return "", &codes.Error{
				Code: codes.PositionUnsupported, Param: paramPosition,
				Msg: fmt.Sprintf("the version 1 position holds %v, a number above 2^53 that went through a float64 and may not be the last value read", x), //nolint:lll // message text
				Fix: "reset the pipeline's position (snapshot: true re-reads the table), or accept a re-read from a value you choose",                      //nolint:lll // message text
			}
		}

		return strconv.FormatFloat(x, 'f', -1, 64), nil
	case bool:
		return strconv.FormatBool(x), nil
	default:
		return "", &codes.Error{
			Code: codes.PositionUnsupported, Param: paramPosition,
			Msg: fmt.Sprintf("the version 1 position holds a value of type %T that cannot be read back exactly", v),
			Fix: "reset the pipeline's position",
		}
	}
}

// sameRow reports whether two cursors are the same row: the same ordering and
// key values and the same hash of the whole row.
func (c *Cursor) sameRow(o *Cursor) bool {
	if c == nil || o == nil || c.Hash == "" || c.Hash != o.Hash || c.Ordering != o.Ordering || len(c.Keys) != len(o.Keys) {
		return false
	}

	for i := range c.Keys {
		if c.Keys[i] != o.Keys[i] {
			return false
		}
	}

	return true
}
