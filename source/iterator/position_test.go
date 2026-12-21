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

package iterator

import (
	"context"
	"strings"
	"testing"

	"github.com/conduitio-labs/conduit-connector-clickhouse/codes"
	"github.com/conduitio/conduit-commons/opencdc"
)

func TestPosition_RoundTrip(t *testing.T) {
	in := Position{
		Cursor: &Cursor{
			Ordering: Typed{Type: "UInt64", Value: "18446744073709551615"},
			Keys:     []Typed{{Type: "Int64", Value: "9007199254740993"}, {Type: "DateTime64(3, 'UTC')", Value: "2024-01-01 10:00:00.123"}}, //nolint:lll // message text
		},
		SnapshotEnd: &Cursor{Ordering: Typed{Type: "UInt64", Value: "18446744073709551615"}},
	}

	raw, err := in.marshal()
	if err != nil {
		t.Fatal(err)
	}

	out, err := ParseSDKPosition(raw)
	if err != nil {
		t.Fatal(err)
	}

	if out.Version != positionVersion || out.Cursor.Ordering != in.Cursor.Ordering || out.Cursor.Keys[0] != in.Cursor.Keys[0] || //nolint:lll // message text
		out.Cursor.Keys[1] != in.Cursor.Keys[1] || out.SnapshotEnd.Ordering != in.SnapshotEnd.Ordering {
		t.Fatalf("round trip changed the position: %s -> %+v", raw, out)
	}
}

func TestParseSDKPosition_Legacy(t *testing.T) {
	pos, err := ParseSDKPosition(opencdc.Position(`{"lastProcessedValue": 10, "latestSnapshotValue": "abc"}`))
	if err != nil {
		t.Fatal(err)
	}

	if !pos.legacy() {
		t.Fatalf("not read as a version 1 position: %+v", pos)
	}

	if pos, err = ParseSDKPosition(nil); err != nil || pos.legacy() || pos.Cursor != nil {
		t.Fatalf("nil position: %+v, %v", pos, err)
	}

	if _, err = ParseSDKPosition(opencdc.Position(`not json`)); err == nil {
		t.Fatal("garbage was accepted")
	}

	// A position written by a newer connector is refused, not guessed at.
	_, err = ParseSDKPosition(opencdc.Position(`{"version": 99}`))
	if codes.Of(err) != codes.PositionUnsupported {
		t.Fatalf("version 99: %v", err)
	}
}

func TestLegacyText(t *testing.T) {
	for _, tt := range []struct {
		in   any
		want string
		code string
	}{
		{in: float64(10), want: "10"},
		{in: float64(-3), want: "-3"},
		{in: "2024-01-01 10:00:00", want: "2024-01-01 10:00:00"},
		{in: float64(1 << 53), code: codes.PositionUnsupported}, // went through float64: may not be the value read
		{in: float64(1e19), code: codes.PositionUnsupported},
		{in: []any{1}, code: codes.PositionUnsupported},
	} {
		got, err := legacyText(tt.in)
		if codes.Of(err) != tt.code || got != tt.want {
			t.Errorf("legacyText(%v) = %q, %v; want %q, code %q", tt.in, got, err, tt.want, tt.code)
		}
	}
}

// A version 1 time that is not RFC 3339 is refused without quoting it: a position holds
// record data, and the error time.Parse returns repeats its input.
func TestLegacyOrdering_UnparsedTimeNamesNoValue(t *testing.T) {
	iter := &Iterator{orderingType: "DateTime64(3, 'UTC')"}

	for _, value := range []string{"secret-2026-ab", "yesterday", "2026-13-45T99:00:00Z"} {
		_, err := iter.legacyOrdering(context.Background(), value)
		if codes.Of(err) != codes.PositionUnsupported {
			t.Fatalf("%q: got %v, want %s", value, err, codes.PositionUnsupported)
		}

		if strings.Contains(err.Error(), value) {
			t.Fatalf("the error quotes the position's value %q: %v", value, err)
		}
	}
}
