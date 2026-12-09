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
	"math/big"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/shopspring/decimal"
)

var quoter = strings.NewReplacer(`\`, `\\`, "'", `\'`, "\n", `\n`, "\r", `\r`, "\t", `\t`, "\x00", `\0`)

func quote(s string) string { return "'" + quoter.Replace(s) + "'" }

var identQuoter = strings.NewReplacer(`\`, `\\`, "`", "\\`")

// quoteIdent quotes a column name for use in a statement.
func quoteIdent(s string) string { return "`" + identQuoter.Replace(s) + "`" }

// literal renders a value convert returned as a ClickHouse SQL literal for a
// column of type t. Mutations are built from literals rather than driver
// placeholders because the driver formats a time.Time with the precision of
// its own settings, not the column's.
func literal(t *chType, v any) (string, error) {
	if v == nil {
		return "NULL", nil
	}

	rv := reflect.ValueOf(v)
	if rv.Kind() == reflect.Pointer {
		if rv.IsNil() {
			return "NULL", nil
		}

		rv = rv.Elem()
		v = rv.Interface()
	}

	switch t.kind {
	case kindInt, kindUint:
		return fmt.Sprint(v), nil
	case kindBigInt:
		return v.(*big.Int).String(), nil //nolint:forcetypeassert // convert returns *big.Int for this kind
	case kindFloat:
		return strconv.FormatFloat(rv.Float(), 'g', -1, t.bits), nil
	case kindBool:
		return strconv.FormatBool(rv.Bool()), nil
	case kindString, kindFixedString, kindEnum, kindIP:
		return quote(rv.String()), nil
	case kindUUID:
		return "toUUID(" + quote(rv.String()) + ")", nil
	case kindDecimal, kindDate, kindDate32, kindDateTime, kindDateTime64:
		return typedLiteral(t, v)
	case kindArray:
		items := make([]string, rv.Len())

		for i := range items {
			s, err := literal(t.elem, rv.Index(i).Interface())
			if err != nil {
				return "", err
			}

			items[i] = s
		}

		return "[" + strings.Join(items, ", ") + "]", nil
	case kindMap:
		keys := rv.MapKeys()
		sort.Slice(keys, func(i, j int) bool { return fmt.Sprint(keys[i]) < fmt.Sprint(keys[j]) })

		parts := make([]string, 0, 2*len(keys))

		for _, k := range keys {
			ks, err := literal(t.key, k.Interface())
			if err != nil {
				return "", err
			}

			vs, err := literal(t.elem, rv.MapIndex(k).Interface())
			if err != nil {
				return "", err
			}

			parts = append(parts, ks, vs)
		}

		return "map(" + strings.Join(parts, ", ") + ")", nil
	default:
		return "", fmt.Errorf("no literal for column type %s", t.raw)
	}
}

// typedLiteral renders the decimal and time kinds.
func typedLiteral(t *chType, v any) (string, error) {
	if d, ok := v.(decimal.Decimal); ok {
		return "toDecimal256(" + quote(d.String()) + ", " + strconv.Itoa(t.scale) + ")", nil
	}

	tm, ok := v.(time.Time)
	if !ok {
		return "", fmt.Errorf("no literal for %T in column type %s", v, t.raw)
	}

	switch t.kind {
	case kindDate:
		return "toDate(" + quote(tm.Format("2006-01-02")) + ")", nil
	case kindDate32:
		return "toDate32(" + quote(tm.Format("2006-01-02")) + ")", nil
	case kindDateTime:
		return "toDateTime(" + quote(tm.Format("2006-01-02 15:04:05")) + ", 'UTC')", nil
	default:
		layout := "2006-01-02 15:04:05"
		if t.scale > 0 {
			layout += "." + strings.Repeat("0", t.scale)
		}

		return fmt.Sprintf("toDateTime64(%s, %d, 'UTC')", quote(tm.Format(layout)), t.scale), nil
	}
}
