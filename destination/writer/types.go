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
	"fmt"
	"strconv"
	"strings"
)

const nameDecimal = "Decimal"

// kind is the family of a ClickHouse column type.
type kind int

const (
	kindInt kind = iota + 1
	kindUint
	kindBigInt
	kindFloat
	kindBool
	kindString
	kindFixedString
	kindDate
	kindDate32
	kindDateTime
	kindDateTime64
	kindUUID
	kindEnum
	kindIP
	kindDecimal
	kindArray
	kindMap
	kindUnsupported
)

// chType is a parsed ClickHouse column type.
type chType struct {
	// raw is the type as DESCRIBE reports it.
	raw  string
	kind kind
	// bits is the width of an integer or float type.
	bits int
	// unsigned is set for UInt*.
	unsigned bool
	// nullable is set for Nullable(T); LowCardinality(T) is transparent.
	nullable bool
	// precision, scale: Decimal(P, S); DateTime64 uses scale as its n.
	precision, scale int
	// length: FixedString(N).
	length int
	// location: the time zone of DateTime and DateTime64, "" for the server's.
	location string
	// enum holds the names of an Enum8/Enum16.
	enum map[string]struct{}
	// elem is the element of an Array, key and value of a Map.
	elem, key *chType
}

// parseType parses the type string DESCRIBE returns.
func parseType(s string) (*chType, error) {
	s = strings.TrimSpace(s)
	name, args := splitCall(s)

	switch name {
	case "Nullable":
		t, err := parseType(args)
		if err != nil {
			return nil, err
		}

		c := *t
		c.nullable = true
		c.raw = s

		return &c, nil
	case "LowCardinality":
		t, err := parseType(args)
		if err != nil {
			return nil, err
		}

		c := *t
		c.raw = s

		return &c, nil
	case "Array":
		el, err := parseType(args)
		if err != nil {
			return nil, err
		}

		return &chType{raw: s, kind: kindArray, elem: el}, nil
	case "Map":
		parts := splitTop(args)
		if len(parts) != 2 {
			return nil, fmt.Errorf("map type %q: want 2 arguments", s)
		}

		k, err := parseType(parts[0])
		if err != nil {
			return nil, err
		}

		v, err := parseType(parts[1])
		if err != nil {
			return nil, err
		}

		return &chType{raw: s, kind: kindMap, key: k, elem: v}, nil
	}

	if t, ok := parseScalar(s, name, args); ok {
		return t, nil
	}

	return &chType{raw: s, kind: kindUnsupported}, nil
}

func parseScalar(s, name, args string) (*chType, bool) {
	t := &chType{raw: s}

	if parseNumber(t, name) {
		return t, true
	}

	switch name {
	case "Bool":
		t.kind = kindBool
	case "String":
		t.kind = kindString
	case "FixedString":
		t.kind = kindFixedString

		n, err := strconv.Atoi(strings.TrimSpace(args))
		if err != nil {
			return nil, false
		}

		t.length = n
	case "Date": //nolint:goconst // type names
		t.kind = kindDate
	case "Date32": //nolint:goconst // type names
		t.kind = kindDate32
	case "DateTime": //nolint:goconst // type names
		t.kind = kindDateTime
		t.location = unquote(strings.TrimSpace(args))
	case "DateTime64":
		t.kind = kindDateTime64

		parts := splitTop(args)

		n, err := strconv.Atoi(parts[0])
		if err != nil {
			return nil, false
		}

		t.scale = n

		if len(parts) > 1 {
			t.location = unquote(parts[1])
		}
	case "UUID":
		t.kind = kindUUID
	case "IPv4", "IPv6":
		t.kind = kindIP
	case "Enum8", "Enum16":
		t.kind = kindEnum
		t.enum = enumNames(args)
	case nameDecimal, "Decimal32", "Decimal64", "Decimal128", "Decimal256":
		t.kind = kindDecimal

		parts := splitTop(args)
		switch {
		case name == nameDecimal && len(parts) == 2:
			t.precision, _ = strconv.Atoi(parts[0])
			t.scale, _ = strconv.Atoi(parts[1])
		case name != nameDecimal && len(parts) == 1:
			t.scale, _ = strconv.Atoi(parts[0])
			t.precision = map[string]int{"Decimal32": 9, "Decimal64": 18, "Decimal128": 38, "Decimal256": 76}[name]
		default:
			return nil, false
		}
	default:
		return nil, false
	}

	return t, true
}

// parseNumber sets the kind and width of the integer and float types.
func parseNumber(t *chType, name string) bool {
	switch name {
	case "Int8", "Int16", "Int32", "Int64":
		t.kind, t.bits = kindInt, bitsOf(name)
	case "UInt8", "UInt16", "UInt32", "UInt64":
		t.kind, t.bits, t.unsigned = kindUint, bitsOf(name), true
	case "Int128", "Int256":
		t.kind, t.bits = kindBigInt, bitsOf(name)
	case "UInt128", "UInt256":
		t.kind, t.bits, t.unsigned = kindBigInt, bitsOf(name), true
	case "Float32", "Float64":
		t.kind, t.bits = kindFloat, bitsOf(name)
	default:
		return false
	}

	return true
}

func bitsOf(name string) int {
	digits := strings.TrimLeft(name, "UIntFloa")

	n, _ := strconv.Atoi(digits)

	return n
}

// splitCall splits "Name(args)" into the name and the text between the
// outermost parentheses. A type without parentheses has empty args.
func splitCall(s string) (name, args string) {
	i := strings.IndexByte(s, '(')
	if i < 0 || !strings.HasSuffix(s, ")") {
		return s, ""
	}

	return s[:i], s[i+1 : len(s)-1]
}

// splitTop splits s at top-level commas, outside parentheses and quotes.
func splitTop(s string) []string {
	var (
		parts   []string
		depth   int
		quote   bool
		escaped bool
		start   int
	)

	for i := range len(s) {
		c := s[i]

		switch {
		case escaped:
			escaped = false
		case quote && c == '\\':
			escaped = true
		case c == '\'':
			quote = !quote
		case quote:
		case c == '(':
			depth++
		case c == ')':
			depth--
		case c == ',' && depth == 0:
			parts = append(parts, strings.TrimSpace(s[start:i]))
			start = i + 1
		}
	}

	return append(parts, strings.TrimSpace(s[start:]))
}

func unquote(s string) string {
	return strings.Trim(strings.TrimSpace(s), "'")
}

// enumNames returns the names of "'a' = 1, 'b' = 2".
func enumNames(args string) map[string]struct{} {
	names := map[string]struct{}{}

	for _, p := range splitTop(args) {
		i := strings.LastIndex(p, "=")
		if i < 0 {
			continue
		}

		names[unquote(p[:i])] = struct{}{}
	}

	return names
}
