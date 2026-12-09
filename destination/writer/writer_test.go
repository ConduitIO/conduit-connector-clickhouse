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

package writer

import (
	"reflect"
	"testing"
)

func TestSupportsMutations(t *testing.T) {
	// Replicated engines report their own name in system.tables.engine; the
	// connector used to match exact names and so dropped every update and
	// delete on a Replicated table.
	for engine, want := range map[string]bool{
		"MergeTree": true, "ReplacingMergeTree": true, "ReplicatedMergeTree": true, "ReplicatedReplacingMergeTree": true,
		"SharedMergeTree": true, "Log": false, "TinyLog": false, "Memory": false, "Null": false, "Distributed": false,
	} {
		if got := supportsMutations(engine); got != want {
			t.Errorf("supportsMutations(%q) = %v, want %v", engine, got, want)
		}
	}
}

func TestEngineArgs(t *testing.T) {
	for full, want := range map[string][]string{
		"ReplacingMergeTree(version, is_deleted) ORDER BY id":                              {"version", "is_deleted"},
		"ReplacingMergeTree(version) ORDER BY id":                                          {"version"},
		"ReplacingMergeTree ORDER BY id":                                                   nil,
		"ReplacingMergeTree() ORDER BY id":                                                 nil,
		"ReplicatedReplacingMergeTree('/ch/{shard}/t', '{replica}', ver, del) ORDER BY id": {"ver", "del"},
		"MergeTree ORDER BY id SETTINGS index_granularity = 8192":                          nil,
	} {
		if got := engineArgs(full); !reflect.DeepEqual(got, want) {
			t.Errorf("engineArgs(%q) = %v, want %v", full, got, want)
		}
	}
}

func TestParseType(t *testing.T) {
	for in, check := range map[string]func(*chType) bool{
		"Int64":                            func(c *chType) bool { return c.kind == kindInt && c.bits == 64 },
		"UInt8":                            func(c *chType) bool { return c.kind == kindUint && c.bits == 8 },
		"Nullable(String)":                 func(c *chType) bool { return c.kind == kindString && c.nullable },
		"LowCardinality(Nullable(String))": func(c *chType) bool { return c.kind == kindString && c.nullable },
		"Decimal(20, 4)":                   func(c *chType) bool { return c.kind == kindDecimal && c.precision == 20 && c.scale == 4 },                //nolint:lll // message text
		"Decimal64(3)":                     func(c *chType) bool { return c.kind == kindDecimal && c.precision == 18 && c.scale == 3 },                //nolint:lll // message text
		"DateTime64(3, 'Europe/Berlin')":   func(c *chType) bool { return c.kind == kindDateTime64 && c.scale == 3 && c.location == "Europe/Berlin" }, //nolint:lll // message text
		"Array(Nullable(String))":          func(c *chType) bool { return c.kind == kindArray && c.elem.nullable },
		"Map(String, Array(Int32))":        func(c *chType) bool { return c.kind == kindMap && c.elem.kind == kindArray },
		"Enum8('a, b' = 1, 'c' = 2)": func(c *chType) bool {
			_, ok := c.enum["a, b"]

			return c.kind == kindEnum && ok
		},
		"Tuple(Int32, String)": func(c *chType) bool { return c.kind == kindUnsupported },
		"JSON":                 func(c *chType) bool { return c.kind == kindUnsupported },
	} {
		got, err := parseType(in)
		if err != nil || !check(got) {
			t.Errorf("parseType(%q) = %+v, %v", in, got, err)
		}
	}
}

func TestDurableEngine(t *testing.T) {
	for engine, want := range map[string]bool{
		"MergeTree": true, "ReplacingMergeTree": true, "ReplicatedMergeTree": true, "SharedMergeTree": true,
		"Log": true, "TinyLog": true, "StripeLog": true,
		"Null": false, "Memory": false, "Buffer": false, "Distributed": false, "Set": false, "Join": false,
		"URL": false, "File": false, "S3": false, "Kafka": false, "View": false, "MaterializedView": false, "Merge": false,
	} {
		if got := durableEngine(engine); got != want {
			t.Errorf("durableEngine(%q) = %v, want %v", engine, got, want)
		}
	}
}

func TestTimeRange(t *testing.T) {
	for _, tt := range []struct {
		typ, v string
		ok     bool
	}{
		{"Date", "2149-06-06", true}, {"Date", "2149-06-07", false}, {"Date", "2200-01-01", false}, {"Date", "1969-12-31", false}, //nolint:lll // table
		{"Date32", "2299-12-31", true}, {"Date32", "2300-01-01", false}, {"Date32", "1900-01-01", true}, {"Date32", "1899-12-31", false}, //nolint:lll // table
		{"DateTime", "2106-02-07T06:28:15Z", true}, {"DateTime", "2106-02-07T06:28:16Z", false},
		{"DateTime64(3)", "2299-12-31T23:59:59.999Z", true}, {"DateTime64(3)", "2400-01-01T00:00:00Z", false},
		{"DateTime64(3)", "1899-12-31T23:59:59Z", false},
	} {
		typ, err := parseType(tt.typ)
		if err != nil {
			t.Fatal(err)
		}

		_, err = convert("c", typ, tt.v)
		if (err == nil) != tt.ok {
			t.Errorf("%s %s: err %v, want ok=%v", tt.typ, tt.v, err, tt.ok)
		}
	}
}
