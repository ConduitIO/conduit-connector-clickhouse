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
	"encoding/json"
	"fmt"
	"math"
	"math/big"
	"reflect"
	"strconv"
	"strings"
	"time"

	"github.com/conduitio-labs/conduit-connector-clickhouse/codes"
	"github.com/google/uuid"
	"github.com/shopspring/decimal"
)

// unsupported builds the CLICKHOUSE_VALUE_UNSUPPORTED error for a column.
func unsupported(column string, t *chType, value any, why string) error {
	return &codes.Error{
		Code:  codes.ValueUnsupported,
		Param: column,
		Msg:   fmt.Sprintf("value %v (%T) cannot be stored in column %q of type %s exactly: %s", value, value, column, t.raw, why), //nolint:lll // message text
		Fix:   "change the column type, or fix the producer so the value fits; the connector never rounds, truncates or coerces",   //nolint:lll // message text
	}
}

// convert turns a decoded record value into the Go value the ClickHouse
// driver appends to a column of type t, or returns a coded error. Nothing is
// rounded, truncated or coerced (invariant 6): a value that does not fit
// the column is an error.
// guard: exact-values tests=TestDestination_ValuesAreExactOrRefused|TestDestination_FloatNeverRoundsInt
func convert(column string, t *chType, v any) (any, error) {
	if v == nil {
		if t.nullable {
			return nil, nil
		}

		return nil, &codes.Error{
			Code:  codes.NullViolation,
			Param: column,
			Msg:   fmt.Sprintf("null for column %q of type %s, which is not Nullable", column, t.raw),
			Fix:   "make the column Nullable, or give the record a value; the driver would store the type's zero value silently",
		}
	}

	switch t.kind {
	case kindInt, kindUint:
		return convertInt(column, t, v)
	case kindBigInt:
		return convertBigInt(column, t, v)
	case kindFloat:
		return convertFloat(column, t, v)
	case kindBool, kindString, kindFixedString, kindUUID, kindEnum, kindIP:
		return convertText(column, t, v)
	case kindDate, kindDate32, kindDateTime, kindDateTime64:
		return convertTime(column, t, v)
	case kindDecimal:
		return convertDecimal(column, t, v)
	case kindArray:
		return convertArray(column, t, v)
	case kindMap:
		return convertMap(column, t, v)
	default:
		return nil, unsupported(column, t, v, "the connector cannot write this column type")
	}
}

// convertText converts the kinds whose Go value is a bool or a string.
func convertText(column string, t *chType, v any) (any, error) {
	if t.kind == kindBool {
		b, ok := v.(bool)
		if !ok {
			return nil, unsupported(column, t, v, "want a JSON boolean")
		}

		return b, nil
	}

	s, ok := v.(string)
	if !ok {
		return nil, unsupported(column, t, v, "want a string")
	}

	switch t.kind {
	case kindFixedString:
		if len(s) > t.length {
			return nil, unsupported(column, t, v, "longer than the column")
		}
	case kindUUID:
		u, err := uuid.Parse(s)
		if err != nil {
			return nil, unsupported(column, t, v, err.Error())
		}

		return u.String(), nil
	case kindEnum:
		if _, ok := t.enum[s]; !ok {
			return nil, unsupported(column, t, v, "not a name of the enum")
		}
	}

	return s, nil
}

// number returns the exact text of a JSON number or a Go number.
func number(v any) (string, bool) {
	switch n := v.(type) {
	case json.Number:
		return n.String(), true
	case int:
		return strconv.FormatInt(int64(n), 10), true
	case int8:
		return strconv.FormatInt(int64(n), 10), true
	case int16:
		return strconv.FormatInt(int64(n), 10), true
	case int32:
		return strconv.FormatInt(int64(n), 10), true
	case int64:
		return strconv.FormatInt(n, 10), true
	case uint:
		return strconv.FormatUint(uint64(n), 10), true
	case uint8:
		return strconv.FormatUint(uint64(n), 10), true
	case uint16:
		return strconv.FormatUint(uint64(n), 10), true
	case uint32:
		return strconv.FormatUint(uint64(n), 10), true
	case uint64:
		return strconv.FormatUint(n, 10), true
	case float32:
		return strconv.FormatFloat(float64(n), 'g', -1, 32), true
	case float64:
		return strconv.FormatFloat(n, 'g', -1, 64), true
	default:
		return "", false
	}
}

// exactInt parses the text of a number as an integer; "1e3" and "5.0" are
// integers, "5.5" is not.
func exactInt(s string) (*big.Int, bool) {
	r, ok := new(big.Rat).SetString(s)
	if !ok || !r.IsInt() {
		return nil, false
	}

	return new(big.Int).Set(r.Num()), true
}

func convertInt(column string, t *chType, v any) (any, error) {
	s, ok := number(v)
	if !ok {
		return nil, unsupported(column, t, v, "want a number")
	}

	n, ok := exactInt(s)
	if !ok {
		return nil, unsupported(column, t, v, "not an integer")
	}

	if t.unsigned {
		if !n.IsUint64() {
			return nil, unsupported(column, t, v, "out of range")
		}

		u := n.Uint64()
		if t.bits < 64 && u >= uint64(1)<<t.bits {
			return nil, unsupported(column, t, v, "out of range")
		}

		switch t.bits {
		case 8:
			return uint8(u), nil //nolint:gosec // range checked above
		case 16:
			return uint16(u), nil //nolint:gosec // range checked above
		case 32:
			return uint32(u), nil //nolint:gosec // range checked above
		default:
			return u, nil
		}
	}

	if !n.IsInt64() {
		return nil, unsupported(column, t, v, "out of range")
	}

	i := n.Int64()
	if t.bits < 64 {
		limit := int64(1) << (t.bits - 1)
		if i < -limit || i >= limit {
			return nil, unsupported(column, t, v, "out of range")
		}
	}

	switch t.bits {
	case 8:
		return int8(i), nil //nolint:gosec // range checked above
	case 16:
		return int16(i), nil //nolint:gosec // range checked above
	case 32:
		return int32(i), nil //nolint:gosec // range checked above
	default:
		return i, nil
	}
}

func convertBigInt(column string, t *chType, v any) (any, error) {
	s, ok := number(v)
	if !ok {
		return nil, unsupported(column, t, v, "want a number")
	}

	n, ok := exactInt(s)
	if !ok {
		return nil, unsupported(column, t, v, "not an integer")
	}

	var lo, hi *big.Int

	if t.unsigned {
		lo = big.NewInt(0)
		hi = new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), uint(t.bits)), big.NewInt(1))
	} else {
		hi = new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), uint(t.bits-1)), big.NewInt(1))
		lo = new(big.Int).Neg(new(big.Int).Lsh(big.NewInt(1), uint(t.bits-1)))
	}

	if n.Cmp(lo) < 0 || n.Cmp(hi) > 0 {
		return nil, unsupported(column, t, v, "out of range")
	}

	return n, nil
}

func convertFloat(column string, t *chType, v any) (any, error) {
	s, ok := number(v)
	if !ok {
		return nil, unsupported(column, t, v, "want a number")
	}

	f, err := strconv.ParseFloat(s, t.bits)
	if err != nil || math.IsInf(f, 0) {
		return nil, unsupported(column, t, v, "out of range")
	}

	if t.bits == 32 {
		return float32(f), nil
	}

	return f, nil
}

func convertDecimal(column string, t *chType, v any) (any, error) {
	s, ok := v.(string)
	if !ok {
		s, ok = number(v)
	}

	if !ok {
		return nil, unsupported(column, t, v, "want a number or a numeric string")
	}

	d, err := decimal.NewFromString(s)
	if err != nil {
		return nil, unsupported(column, t, v, err.Error())
	}

	// String drops trailing zeros, so "1.50" in Decimal(10, 1) fits and
	// "1.55" does not.
	text := strings.TrimPrefix(d.String(), "-")
	whole, frac, _ := strings.Cut(text, ".")

	if len(frac) > t.scale {
		return nil, unsupported(column, t, v, fmt.Sprintf("more than %d fractional digits", t.scale))
	}

	if whole != "0" && len(whole) > t.precision-t.scale {
		return nil, unsupported(column, t, v, fmt.Sprintf("more than %d integer digits", t.precision-t.scale))
	}

	return d, nil
}

// convertTime converts to a time.Time in UTC. A string carries its own
// offset, so "2024-01-01T10:00:00+05:00" is 05:00:00 UTC. Fractional digits
// beyond the column's precision are an error, not truncated.
func convertTime(column string, t *chType, v any) (any, error) {
	var tm time.Time

	switch x := v.(type) {
	case time.Time:
		tm = x
	case string:
		parsed, err := parseTimeText(x, t)
		if err != nil {
			return nil, unsupported(column, t, v, err.Error())
		}

		tm = parsed
	case json.Number, int, int32, int64:
		if t.kind != kindDateTime {
			return nil, unsupported(column, t, v, "a number is only accepted as unix seconds for DateTime")
		}

		s, _ := number(x)

		n, ok := exactInt(s)
		if !ok || !n.IsInt64() {
			return nil, unsupported(column, t, v, "want integral unix seconds")
		}

		tm = time.Unix(n.Int64(), 0)
	default:
		return nil, unsupported(column, t, v, "want an RFC 3339 string or a timestamp")
	}

	tm = tm.UTC()

	// Invariant 6: a time outside the column's range is wrapped by the
	// driver (a Date of 2200-01-01 is stored as 2020-07-27), never clamped
	// or refused by the server.
	// guard: time-range tests=TestDestination_TimeOutOfRangeRefused|TestTimeRange
	if lo, hi := timeRange(t.kind); tm.Before(lo) || tm.After(hi) {
		return nil, unsupported(column, t, v, fmt.Sprintf("outside the range %s to %s that the column type holds",
			lo.Format("2006-01-02 15:04:05"), hi.Format("2006-01-02 15:04:05")))
	}

	switch t.kind {
	case kindDate, kindDate32:
		if tm.Hour() != 0 || tm.Minute() != 0 || tm.Second() != 0 || tm.Nanosecond() != 0 {
			return nil, unsupported(column, t, v, "has a time of day; a Date column would drop it")
		}
	case kindDateTime:
		if tm.Nanosecond() != 0 {
			return nil, unsupported(column, t, v, "has fractional seconds; a DateTime column would drop them")
		}
	case kindDateTime64:
		unit := time.Duration(math.Pow10(9 - t.scale))
		if tm.Nanosecond()%int(unit) != 0 {
			return nil, unsupported(column, t, v, fmt.Sprintf("has more than %d fractional digits", t.scale))
		}
	}

	return tm, nil
}

// timeRange is the range ClickHouse documents for a time column type.
func timeRange(k kind) (lo, hi time.Time) {
	switch k {
	case kindDate:
		return time.Unix(0, 0).UTC(), time.Date(2149, 6, 6, 23, 59, 59, 999999999, time.UTC)
	case kindDateTime:
		return time.Unix(0, 0).UTC(), time.Unix(1<<32-1, 0).UTC()
	default: // Date32, DateTime64
		return time.Date(1900, 1, 1, 0, 0, 0, 0, time.UTC), time.Date(2299, 12, 31, 23, 59, 59, 999999999, time.UTC)
	}
}

func parseTimeText(s string, t *chType) (time.Time, error) {
	layouts := []string{time.RFC3339Nano}
	if t.kind == kindDate || t.kind == kindDate32 {
		layouts = append(layouts, "2006-01-02")
	} else {
		layouts = append(layouts, "2006-01-02 15:04:05.999999999", "2006-01-02T15:04:05.999999999")
	}

	for _, l := range layouts {
		if tm, err := time.ParseInLocation(l, s, time.UTC); err == nil {
			return tm, nil
		}
	}

	return time.Time{}, fmt.Errorf("not a timestamp in RFC 3339 or YYYY-MM-DD[ hh:mm:ss] form (times without an offset are read as UTC)") //nolint:lll // message text
}

func convertArray(column string, t *chType, v any) (any, error) {
	items, ok := v.([]any)
	if !ok {
		return nil, unsupported(column, t, v, "want a JSON array")
	}

	elemType, err := goType(t.elem)
	if err != nil {
		return nil, unsupported(column, t, v, err.Error())
	}

	out := reflect.MakeSlice(reflect.SliceOf(elemType), 0, len(items))

	for _, it := range items {
		c, err := convert(column, t.elem, it)
		if err != nil {
			return nil, err
		}

		out = reflect.Append(out, wrap(elemType, c))
	}

	return out.Interface(), nil
}

func convertMap(column string, t *chType, v any) (any, error) {
	obj, ok := v.(map[string]any)
	if !ok {
		return nil, unsupported(column, t, v, "want a JSON object")
	}

	keyType, err := goType(t.key)
	if err != nil {
		return nil, unsupported(column, t, v, err.Error())
	}

	valType, err := goType(t.elem)
	if err != nil {
		return nil, unsupported(column, t, v, err.Error())
	}

	out := reflect.MakeMapWithSize(reflect.MapOf(keyType, valType), len(obj))

	for k, val := range obj {
		ck, err := convert(column, t.key, mapKey(t.key, k))
		if err != nil {
			return nil, err
		}

		cv, err := convert(column, t.elem, val)
		if err != nil {
			return nil, err
		}

		out.SetMapIndex(wrap(keyType, ck), wrap(valType, cv))
	}

	return out.Interface(), nil
}

// mapKey reads a JSON object key as the key type of the map: object keys
// are always strings, so an integer key arrives as its decimal text.
func mapKey(t *chType, k string) any {
	switch t.kind {
	case kindInt, kindUint, kindBigInt:
		return json.Number(k)
	default:
		return k
	}
}

// wrap returns v as a reflect.Value of type typ; nil becomes the zero value
// (a nil pointer for a Nullable element).
func wrap(typ reflect.Type, v any) reflect.Value {
	if v == nil {
		return reflect.Zero(typ)
	}

	rv := reflect.ValueOf(v)
	if typ.Kind() == reflect.Pointer && rv.Type() != typ {
		p := reflect.New(typ.Elem())
		p.Elem().Set(rv)

		return p
	}

	return rv
}

// goType is the Go type convert returns for a column type.
func goType(t *chType) (reflect.Type, error) {
	var base reflect.Type

	switch t.kind {
	case kindInt:
		base = map[int]reflect.Type{8: reflect.TypeFor[int8](), 16: reflect.TypeFor[int16](), 32: reflect.TypeFor[int32](), 64: reflect.TypeFor[int64]()}[t.bits] //nolint:lll // message text
	case kindUint:
		base = map[int]reflect.Type{8: reflect.TypeFor[uint8](), 16: reflect.TypeFor[uint16](), 32: reflect.TypeFor[uint32](), 64: reflect.TypeFor[uint64]()}[t.bits] //nolint:lll // message text
	case kindBigInt:
		base = reflect.TypeFor[*big.Int]()
	case kindFloat:
		base = map[int]reflect.Type{32: reflect.TypeFor[float32](), 64: reflect.TypeFor[float64]()}[t.bits]
	case kindBool:
		base = reflect.TypeFor[bool]()
	case kindString, kindFixedString, kindUUID, kindEnum, kindIP:
		base = reflect.TypeFor[string]()
	case kindDate, kindDate32, kindDateTime, kindDateTime64:
		base = reflect.TypeFor[time.Time]()
	case kindDecimal:
		base = reflect.TypeFor[decimal.Decimal]()
	case kindArray:
		el, err := goType(t.elem)
		if err != nil {
			return nil, err
		}

		base = reflect.SliceOf(el)
	case kindMap:
		k, err := goType(t.key)
		if err != nil {
			return nil, err
		}

		v, err := goType(t.elem)
		if err != nil {
			return nil, err
		}

		base = reflect.MapOf(k, v)
	default:
		return nil, fmt.Errorf("the connector cannot write column type %s", t.raw)
	}

	if t.nullable && base.Kind() != reflect.Pointer {
		return reflect.PointerTo(base), nil
	}

	return base, nil
}
