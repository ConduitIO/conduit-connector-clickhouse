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

// Package iterator reads a ClickHouse table as an append-only tail.
//
// The table is read in (ordering column, key columns) order with a tuple
// cursor, `WHERE (ordering, keys) > (last ordering, last keys)`, so rows that
// tie on the ordering value are not skipped at a batch boundary (invariant 3).
// The cursor is stored in the position with the ClickHouse type of every
// value, as text, never as a JSON number (invariant 2).
//
// What no cursor can do: see /docs/external-state.md. A row inserted with an
// ordering value at or below a value already read is never read; that is why
// the source refuses to start without the declaration
// `ordering.guarantee: insert-monotonic`.
package iterator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/conduitio-labs/conduit-connector-clickhouse/codes"
	"github.com/conduitio-labs/conduit-connector-clickhouse/internal/tableinfo"
	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/jmoiron/sqlx"
	"go.uber.org/multierr"
)

// metadataFieldTable is a name of a record metadata field that stores a ClickHouse table name.
const metadataFieldTable = "clickhouse.table"

// GuaranteeInsertMonotonic is the only value of ordering.guarantee.
const GuaranteeInsertMonotonic = "insert-monotonic"

const (
	helperOrdering = "__conduit_ordering"
	helperKey      = "__conduit_key_"
	helperHash     = "__conduit_hash"

	defaultRewindCheckInterval = 30 * time.Second
)

// Params are the settings of the iterator.
type Params struct {
	URL            string
	Table          string
	KeyColumns     []string
	OrderingColumn string
	Snapshot       bool
	BatchSize      int
	// Guarantee must be GuaranteeInsertMonotonic.
	Guarantee string
	// RewindCheckInterval is how often an empty poll also checks whether the
	// table went below the cursor: 0 is 30s, negative checks every empty poll.
	RewindCheckInterval time.Duration
}

// Iterator is an implementation of an iterator for ClickHouse.
type Iterator struct {
	db       *sqlx.DB
	rows     *sqlx.Rows
	position *Position

	table          string
	keyColumns     []string
	orderingColumn string
	batchSize      int

	// types are the ClickHouse types of the ordering column and the key
	// columns, as system.columns prints them.
	orderingType string
	keyTypes     []string
	// orderingUTC and keyUTC mark time-typed cursor columns, whose text is
	// rendered in UTC (see cursorType).
	orderingUTC bool
	keyUTC      []bool

	// rowHash is the SQL expression that hashes a row over hashSpec.
	rowHash  string
	hashSpec *HashSpec

	// pending is the row HasNext found for Next, with its cursor; skip is how
	// many leading rows identical to the position's cursor are still to be
	// skipped after a restart.
	pending       map[string]any
	pendingCursor *Cursor
	skip          int

	rewindEvery time.Duration
	lastRewind  time.Time
}

// New creates a new instance of the iterator.
func New(ctx context.Context, driverName string, pos *Position, p Params) (*Iterator, error) {
	if p.Guarantee != GuaranteeInsertMonotonic {
		return nil, &codes.Error{
			Code: codes.SourceOrderingUndeclared, Param: "ordering.guarantee",
			Msg: fmt.Sprintf("the source needs `ordering.guarantee: %s`; it is %q", GuaranteeInsertMonotonic, p.Guarantee),
			Fix: "declare that every new row has an ordering value strictly greater than every value this source has " +
				"read (including after deletes, TTL and truncation). The source cannot verify it: a row inserted at or " +
				"below the cursor is never read. If your table cannot give the guarantee, do not use this source",
		}
	}

	iterator := &Iterator{
		position:       pos,
		table:          p.Table,
		keyColumns:     p.KeyColumns,
		orderingColumn: p.OrderingColumn,
		batchSize:      p.BatchSize,
		rewindEvery:    p.RewindCheckInterval,
	}

	if iterator.rewindEvery == 0 {
		iterator.rewindEvery = defaultRewindCheckInterval
	}

	db, err := sqlx.Open(driverName, p.URL)
	if err != nil {
		return nil, fmt.Errorf("open db connection: %w", err)
	}

	iterator.db = db

	if err := iterator.init(ctx, p); err != nil {
		_ = db.Close()

		return nil, err
	}

	return iterator, nil
}

func (iter *Iterator) init(ctx context.Context, p Params) error {
	options, err := clickhouse.ParseDSN(p.URL)
	if err != nil {
		return fmt.Errorf("parse dsn: %w", err)
	}

	database := options.Auth.Database

	info, err := tableinfo.Describe(ctx, iter.db, database, p.Table)
	if err != nil {
		return err
	}

	cols, err := tableinfo.Columns(ctx, iter.db, database, p.Table)
	if err != nil {
		return err
	}

	types := map[string]string{}
	current := make([]HashColumn, 0, len(cols))

	for _, c := range cols {
		types[c.Name] = c.Type

		if c.DefaultKind != "MATERIALIZED" && c.DefaultKind != "ALIAS" { // SELECT * does not return those
			current = append(current, HashColumn{Name: c.Name, Type: c.Type})
		}
	}

	if err := iter.populateKeyColumns(ctx, database); err != nil {
		return fmt.Errorf("populate key columns: %w", err)
	}

	ordering, err := sortableType(types, iter.orderingColumn, "orderingColumn")
	if err != nil {
		return err
	}

	iter.orderingType, iter.orderingUTC = cursorType(ordering)

	iter.keyTypes = make([]string, len(iter.keyColumns))
	iter.keyUTC = make([]bool, len(iter.keyColumns))

	for i, k := range iter.keyColumns {
		t, err := sortableType(types, k, "keyColumns")
		if err != nil {
			return err
		}

		iter.keyTypes[i], iter.keyUTC[i] = cursorType(t)
	}

	if lead := strings.TrimSpace(strings.SplitN(info.SortingKey, ",", 2)[0]); lead != iter.orderingColumn {
		sdk.Logger(ctx).Warn().Str("sorting_key", info.SortingKey).Str("orderingColumn", iter.orderingColumn).
			Msg("the ordering column is not the leading column of the table's sorting key: every poll sorts the table")
	}

	if err := iter.useHashSpec(current, types); err != nil {
		return err
	}

	return iter.initialPosition(ctx, p.Snapshot)
}

// useHashSpec fixes the columns the row hash covers: the ones the position
// was written with, or the table's current ones for a position that has none.
// A column added to the table later is not part of the hash, so rows keep the
// hash they had (hashing every column of the moment made every row's hash
// change on ADD COLUMN, and a restart skipped rows). A hashed column that was
// dropped or changed type, or an ordering or key column that changed, makes
// the old hashes meaningless: refuse.
// guard: hash-spec tests=TestSourceResume_AddColumnWhileStopped|TestSourceExternalState_HashSpecMismatch
func (iter *Iterator) useHashSpec(current []HashColumn, types map[string]string) error {
	spec := iter.position.Hash

	switch {
	case spec == nil && iter.positionHasHash():
		return &codes.Error{
			Code: codes.PositionMismatch, Param: paramPosition,
			Msg: "the position holds a row hash but not the columns it covers",
			Fix: "reset the pipeline's position",
		}
	case spec == nil:
		spec = &HashSpec{Columns: current, Ordering: iter.orderingColumn, Keys: iter.keyColumns}
	default:
		if spec.Ordering != iter.orderingColumn || strings.Join(spec.Keys, "\x00") != strings.Join(iter.keyColumns, "\x00") {
			return &codes.Error{
				Code: codes.PositionMismatch, Param: "keyColumns",
				Msg: fmt.Sprintf("the position was written for orderingColumn %q and keyColumns %v; "+
					"the configuration now has %q and %v",
					spec.Ordering, spec.Keys, iter.orderingColumn, iter.keyColumns),
				Fix: "restore orderingColumn and keyColumns, or reset the pipeline's position",
			}
		}

		for _, c := range spec.Columns {
			if t, ok := types[c.Name]; !ok || t != c.Type {
				return &codes.Error{
					Code: codes.PositionMismatch, Param: c.Name,
					Msg: fmt.Sprintf("column %q (%s when the position was written) is now %q: the row hashes in the position no "+
						"longer match the rows", c.Name, c.Type, types[c.Name]),
					Fix: "restore the column, or reset the pipeline's position",
				}
			}
		}
	}

	names := make([]string, len(spec.Columns))
	for i, c := range spec.Columns {
		names[i] = ident(c.Name)
	}

	iter.hashSpec = spec
	iter.position.Hash = spec
	iter.rowHash = "hex(sipHash128(" + strings.Join(names, ", ") + "))"

	return nil
}

func (iter *Iterator) positionHasHash() bool {
	p := iter.position

	return (p.Cursor != nil && p.Cursor.Hash != "") || (p.SnapshotEnd != nil && p.SnapshotEnd.Hash != "")
}

// sortableType returns the type of a column the cursor can compare: it must
// exist and not be Nullable (a null has no place in the order).
func sortableType(types map[string]string, column, param string) (string, error) {
	t, ok := types[column]
	if !ok {
		return "", &codes.Error{
			Code: codes.ConfigInvalid, Param: param,
			Msg: fmt.Sprintf("column %q does not exist in the table", column),
			Fix: "fix the column name",
		}
	}

	if strings.Contains(t, "Nullable(") {
		return "", &codes.Error{
			Code: codes.ConfigInvalid, Param: param,
			Msg: fmt.Sprintf("column %q has type %s: a Nullable column has no place in the cursor's order", column, t),
			Fix: "use a column that is not Nullable",
		}
	}

	return t, nil
}

// cursorType is the type the cursor stores a column's text as, and CASTs it
// back to. A DateTime or DateTime64 column's text is the UTC wall clock, so
// the type is the same type in UTC.
//
// Invariant 2: local wall-clock text is ambiguous in the hour clocks go back
// (02:30 in Europe/Berlin on the last Sunday of October is two instants), and
// CAST picks the earlier one, so a cursor in the second such hour went back
// an hour on every poll and the source re-read that hour forever. UTC text
// names one instant. Comparing a column in its own zone with a UTC value
// compares instants.
func cursorType(t string) (string, bool) {
	switch {
	case t == "DateTime" || strings.HasPrefix(t, "DateTime("):
		return "DateTime('UTC')", true
	case strings.HasPrefix(t, "DateTime64("):
		p := strings.TrimSuffix(strings.TrimPrefix(t, "DateTime64("), ")")
		if i := strings.IndexByte(p, ','); i >= 0 {
			p = p[:i]
		}

		return fmt.Sprintf("DateTime64(%s, 'UTC')", strings.TrimSpace(p)), true
	}

	return t, false
}

// cursorText is the select expression for a cursor column's text: toString,
// in UTC for a time-typed column (see cursorType).
func cursorText(column string, utc bool) string {
	// guard: cursor-utc tests=TestSourceResume_DSTFallBackHour
	if utc {
		return fmt.Sprintf("toString(toTimeZone(%s, 'UTC'))", ident(column))
	}

	return fmt.Sprintf("toString(%s)", ident(column))
}

// initialPosition fills in the position of a source that has none, or
// converts a version 1 position.
func (iter *Iterator) initialPosition(ctx context.Context, snapshot bool) error {
	pos := iter.position

	if pos.legacy() {
		return iter.fromLegacy(ctx)
	}

	if pos.Cursor != nil || pos.SnapshotEnd != nil {
		return iter.checkCursor(pos.Cursor, pos.SnapshotEnd)
	}

	end, err := iter.maxCursor(ctx)
	if err != nil {
		return fmt.Errorf("get latest cursor: %w", err)
	}

	if end == nil {
		return nil // an empty table: read everything that arrives.
	}

	if snapshot {
		pos.SnapshotEnd = end
	} else {
		pos.Cursor = end
	}

	return nil
}

func (iter *Iterator) checkCursor(cs ...*Cursor) error {
	for _, c := range cs {
		if c != nil && len(c.Keys) > len(iter.keyColumns) {
			return &codes.Error{
				Code: codes.PositionUnsupported, Param: paramPosition,
				Msg: "the position has more key columns than the source is configured with",
				Fix: "restore keyColumns to what the position was written with, or reset the position",
			}
		}
	}

	return nil
}

// fromLegacy converts a version 1 position. Version 1 stored the last
// ordering value only, and resumed strictly after it, so rows tying with it
// were skipped. The converted cursor is read inclusively: rows tying with
// the last value are read again (at-least-once), never skipped.
func (iter *Iterator) fromLegacy(ctx context.Context) error {
	pos := iter.position

	if pos.LastProcessedValue != nil {
		text, err := iter.legacyOrdering(ctx, pos.LastProcessedValue)
		if err != nil {
			return err
		}

		// guard: legacy-inclusive tests=TestSourceResume_LegacyPosition|TestUpgrade_FromV010
		pos.Cursor = &Cursor{Ordering: Typed{Type: iter.orderingType, Value: text}, inclusive: true}
	}

	if pos.LatestSnapshotValue != nil {
		text, err := iter.legacyOrdering(ctx, pos.LatestSnapshotValue)
		if err != nil {
			return err
		}

		pos.SnapshotEnd = &Cursor{Ordering: Typed{Type: iter.orderingType, Value: text}}
	}

	pos.LastProcessedValue, pos.LatestSnapshotValue = nil, nil

	return nil
}

// legacyOrdering renders a version 1 ordering value as the text the cursor
// CASTs back to the ordering column's type. v0.1.0 stored a Date, DateTime or
// DateTime64 value as a JSON-encoded Go time (RFC 3339, with the offset it was
// read in), which CAST does not parse under the default
// date_time_input_format. Such a value is converted to the column's own
// toString text: a Date takes the calendar date as written (v0.1.0 read it as
// midnight in its own offset); a DateTime or DateTime64 is converted by the
// server, so the instant is kept exactly and rendered as the UTC wall
// clock at the column's precision (cursorType).
func (iter *Iterator) legacyOrdering(ctx context.Context, v any) (string, error) {
	text, err := legacyText(v)
	if err != nil {
		return "", err
	}

	s, isString := v.(string)
	base := baseType(iter.orderingType)

	if !isString || !isTimeType(base) {
		return text, nil
	}

	t, perr := time.Parse(time.RFC3339Nano, s)
	if perr != nil {
		// Not a JSON-encoded Go time: v0.1.0 did not write it, so it is not
		// guessed at.
		// guard: legacy-time-unparsed tests=TestFromLegacy_TimeOrdering
		// time.Parse's error quotes its input, which is record data: it is dropped.
		return "", legacyTimeError(iter.orderingType)
	}

	if base == "Date" || base == "Date32" {
		return t.Format(time.DateOnly), nil
	}

	var out string

	// iter.orderingType is the cursor's UTC type (cursorType), so the text is
	// the UTC wall clock, which names one instant even in the hour clocks go
	// back. Parsing at the column's own precision keeps dates after 2262,
	// which do not fit DateTime64(9), readable.
	q := fmt.Sprintf("SELECT toString(CAST(parseDateTime64BestEffort(%s, %d, 'UTC') AS %s))",
		quote(t.UTC().Format(time.RFC3339Nano)), timePrecision(iter.orderingType), iter.orderingType)
	// A failure here is the server or the connection, not the position: the
	// server clamps out-of-range values rather than refusing them. Report it
	// as retryable, never with the "reset the position" fix, which with
	// snapshot: false would skip rows.
	// guard: legacy-conversion-retryable tests=TestFromLegacy_ConversionFailureIsRetryable
	if err := iter.db.QueryRowxContext(ctx, q).Scan(&out); err != nil {
		return "", &codes.Error{
			Code: codes.PositionConversionFailed, Param: paramPosition, Err: err,
			Msg: fmt.Sprintf("could not convert the version 1 position to %s on the server", iter.orderingType),
			Fix: "retry: the position is valid and unchanged; do not reset it (with snapshot: false a reset skips rows)",
		}
	}

	return out, nil
}

// timePrecision is the sub-second precision of a DateTime (0) or
// DateTime64(p, ...) type.
func timePrecision(t string) int {
	if baseType(t) != "DateTime64" {
		return 0
	}

	p := strings.TrimPrefix(t, "DateTime64(")
	if i := strings.IndexAny(p, ",)"); i >= 0 {
		p = p[:i]
	}

	n, err := strconv.Atoi(strings.TrimSpace(p))
	if err != nil {
		return 9
	}

	return n
}

// baseType is the type name without its parameters: DateTime64(3, 'UTC') is
// DateTime64.
func baseType(t string) string {
	if i := strings.IndexByte(t, '('); i >= 0 {
		return t[:i]
	}

	return t
}

func isTimeType(base string) bool {
	switch base {
	case "Date", "Date32", "DateTime", "DateTime64":
		return true
	}

	return false
}

// legacyTimeError refuses a version 1 value that is not an RFC 3339 time.
// The message names no value and wraps no cause: a position holds record data, and
// the error time.Parse returns quotes its input.
func legacyTimeError(typ string) error {
	return &codes.Error{
		Code: codes.PositionUnsupported, Param: paramPosition,
		Msg: fmt.Sprintf("the version 1 position's value is not an RFC 3339 time and cannot be converted to %s", typ),
		Fix: "reset the pipeline's position (snapshot: true re-reads the table)",
	}
}

// HasNext returns a bool indicating whether the iterator has the next record to return or not.
func (iter *Iterator) HasNext(ctx context.Context) (bool, error) {
	if iter.pending != nil {
		return true, nil
	}

	for {
		ok, err := iter.advance()
		if err != nil {
			return false, err
		}

		if ok {
			return true, nil
		}

		if err := iter.loadRows(ctx); err != nil {
			return false, fmt.Errorf("load rows: %w", err)
		}

		ok, err = iter.advance()
		if err != nil || ok {
			return ok, err
		}

		if iter.position.SnapshotEnd == nil {
			return false, iter.checkRewound(ctx)
		}

		// The snapshot is done: continue as a tail from the last row read.
		// The cursor is already that row; it is unset only when the snapshot
		// found nothing, and a tail then starts from the beginning.
		iter.position.SnapshotEnd = nil
	}
}

// advance moves to the next row of the current result set that is not one of
// the rows already handed out, and keeps it for Next. A restart re-reads the
// rows identical to the cursor row (they cannot be told apart from it), and
// skips as many of them as were handed out before.
func (iter *Iterator) advance() (bool, error) {
	for iter.rows != nil && iter.rows.Next() {
		row := make(map[string]any)
		if err := iter.rows.MapScan(row); err != nil {
			return false, fmt.Errorf("scan rows: %w", err)
		}

		if _, ok := row[iter.orderingColumn]; !ok {
			return false, fmt.Errorf("ordering column %q not found", iter.orderingColumn)
		}

		cursor, err := iter.cursorOf(row)
		if err != nil {
			return false, err
		}

		if iter.skip > 0 && cursor.sameRow(iter.position.Cursor) {
			iter.skip--

			continue
		}

		iter.skip = 0
		iter.pending, iter.pendingCursor = row, cursor

		return true, nil
	}

	return false, iter.rowsErr()
}

func (iter *Iterator) rowsErr() error {
	if iter.rows == nil {
		return nil
	}

	if err := iter.rows.Err(); err != nil {
		return fmt.Errorf("read rows: %w", err)
	}

	return nil
}

// Next returns the next record. HasNext must have returned true.
func (iter *Iterator) Next(context.Context) (opencdc.Record, error) {
	row, cursor := iter.pending, iter.pendingCursor
	if row == nil {
		return opencdc.Record{}, errors.New("Next called without a row: HasNext returned false")
	}

	cursor.Seen = 1
	if prev := iter.position.Cursor; prev != nil && cursor.sameRow(prev) {
		cursor.Seen = prev.Seen + 1
	}

	key := make(opencdc.StructuredData)

	for _, k := range iter.keyColumns {
		val, ok := row[k]
		if !ok {
			return opencdc.Record{}, fmt.Errorf("key column %q not found", k)
		}

		key[k] = val
	}

	rowBytes, err := json.Marshal(row)
	if err != nil {
		return opencdc.Record{}, fmt.Errorf("marshal row: %w", err)
	}

	// Build the next position in a copy, so the iterator keeps the old one
	// until the new one marshals.
	position := *iter.position
	position.Cursor = cursor

	convertedPosition, err := position.marshal()
	if err != nil {
		return opencdc.Record{}, fmt.Errorf("convert position: %w", err)
	}

	iter.position = &position
	iter.pending, iter.pendingCursor = nil, nil

	metadata := opencdc.Metadata{metadataFieldTable: iter.table}
	metadata.SetCreatedAt(time.Now())

	if position.SnapshotEnd != nil {
		return sdk.Util.Source.NewRecordSnapshot(convertedPosition, metadata, key, opencdc.RawData(rowBytes)), nil
	}

	return sdk.Util.Source.NewRecordCreate(convertedPosition, metadata, key, opencdc.RawData(rowBytes)), nil
}

// cursorOf reads the helper columns the query added, removes them from the
// row and returns the cursor of the row.
func (iter *Iterator) cursorOf(row map[string]any) (*Cursor, error) {
	text := func(name string) (string, error) {
		v, ok := row[name]
		delete(row, name)

		s, isString := v.(string)
		if !ok || !isString {
			return "", fmt.Errorf("cursor column %q missing from the row", name)
		}

		return s, nil
	}

	o, err := text(helperOrdering)
	if err != nil {
		return nil, err
	}

	h, err := text(helperHash)
	if err != nil {
		return nil, err
	}

	c := &Cursor{Ordering: Typed{Type: iter.orderingType, Value: o}, Hash: h}

	for i := range iter.keyColumns {
		v, err := text(fmt.Sprintf("%s%d", helperKey, i))
		if err != nil {
			return nil, err
		}

		c.Keys = append(c.Keys, Typed{Type: iter.keyTypes[i], Value: v})
	}

	return c, nil
}

// Stop stops iterators and closes database connection.
func (iter *Iterator) Stop() error {
	var err error

	if iter.rows != nil {
		// Closing a result set whose context was cancelled reports the
		// cancellation: that is how the source is stopped, not a failure.
		if cerr := iter.rows.Close(); !errors.Is(cerr, context.Canceled) {
			err = cerr
		}
	}

	if iter.db != nil {
		err = multierr.Append(err, iter.db.Close())
	}

	if err != nil {
		return fmt.Errorf("close db rows and db: %w", err)
	}

	return nil
}

func quote(s string) string {
	return "'" + strings.NewReplacer(`\`, `\\`, "'", `\'`).Replace(s) + "'"
}

func ident(s string) string {
	return "`" + strings.NewReplacer(`\`, `\\`, "`", "\\`").Replace(s) + "`"
}

// compare renders `(ordering, keys..., hash) <op> (CAST(...), ..., 'hash')`
// for the part of the tuple the cursor holds. A cursor without a hash (from
// a version 1 position) compares the ordering value only.
// guard: tuple-cursor tests=TestSourceResume_(TiedOrdering|RowsIdenticalOnTheCursorColumns)
func (iter *Iterator) compare(c *Cursor, op string) string {
	cols := []string{ident(iter.orderingColumn)}
	vals := []string{fmt.Sprintf("CAST(%s AS %s)", quote(c.Ordering.Value), c.Ordering.Type)}

	for i, k := range c.Keys {
		cols = append(cols, ident(iter.keyColumns[i]))
		vals = append(vals, fmt.Sprintf("CAST(%s AS %s)", quote(k.Value), k.Type))
	}

	if c.Hash != "" {
		cols = append(cols, iter.rowHash)
		vals = append(vals, quote(c.Hash))
	}

	return fmt.Sprintf("(%s) %s (%s)", strings.Join(cols, ", "), op, strings.Join(vals, ", "))
}

func (iter *Iterator) orderBy(desc bool) string {
	cols := []string{ident(iter.orderingColumn)}
	for _, k := range iter.keyColumns {
		cols = append(cols, ident(k))
	}

	cols = append(cols, iter.rowHash)

	dir := ""
	if desc {
		dir = " DESC"
	}

	return strings.Join(cols, dir+", ") + dir
}

// helperSelect adds the text of the cursor columns to the select list: the
// position is built from what ClickHouse prints, not from the Go values the
// driver decoded.
func (iter *Iterator) helperSelect() string {
	parts := []string{fmt.Sprintf("%s AS %s", cursorText(iter.orderingColumn, iter.orderingUTC), ident(helperOrdering))}

	for i, k := range iter.keyColumns {
		alias := ident(fmt.Sprintf("%s%d", helperKey, i))
		parts = append(parts, fmt.Sprintf("%s AS %s", cursorText(k, iter.keyUTC[i]), alias))
	}

	parts = append(parts, fmt.Sprintf("%s AS %s", iter.rowHash, ident(helperHash)))

	return strings.Join(parts, ", ")
}

// loadRows selects the next batch after the cursor, and closes the previous
// result set first: it holds a connection and a server-side cursor.
// guard: close-rows tests=TestSource_ClosesResultSets
func (iter *Iterator) loadRows(ctx context.Context) error {
	if iter.rows != nil {
		if err := iter.rows.Close(); err != nil {
			return fmt.Errorf("close previous rows: %w", err)
		}

		iter.rows = nil
	}

	var where []string

	iter.skip = 0

	if c := iter.position.Cursor; c != nil {
		// With a hash the comparison is inclusive: the rows identical to the
		// cursor row come first and the ones already handed out are skipped
		// in advance, so a row that was deleted in the meantime cannot make
		// the skip eat a row that was not read.
		op := ">"
		if c.inclusive || c.Hash != "" {
			op = ">="
		}

		where = append(where, iter.compare(c, op))

		if c.Hash != "" {
			iter.skip = c.Seen
		}
	}

	if e := iter.position.SnapshotEnd; e != nil {
		where = append(where, iter.compare(e, "<="))
	}

	query := fmt.Sprintf("SELECT *, %s FROM %s", iter.helperSelect(), iter.table)
	if len(where) > 0 {
		query += " WHERE " + strings.Join(where, " AND ")
	}

	query += fmt.Sprintf(" ORDER BY %s LIMIT %d", iter.orderBy(false), iter.batchSize+iter.skip)

	rows, err := iter.db.QueryxContext(ctx, query)
	if err != nil {
		return fmt.Errorf("execute select query %q: %w", query, err)
	}

	iter.rows = rows

	return nil
}

// maxCursor returns the cursor of the last row in order, or nil for an empty
// table.
func (iter *Iterator) maxCursor(ctx context.Context) (*Cursor, error) {
	query := fmt.Sprintf("SELECT %s FROM %s ORDER BY %s LIMIT 1", iter.helperSelect(), iter.table, iter.orderBy(true))

	//nolint:sqlclosecheck // false positive, see: https://github.com/ryanrolds/sqlclosecheck/issues/35
	rows, err := iter.db.QueryxContext(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("execute %q: %w", query, err)
	}
	defer rows.Close()

	if !rows.Next() {
		return nil, rows.Err()
	}

	row := make(map[string]any)
	if err := rows.MapScan(row); err != nil {
		return nil, fmt.Errorf("scan: %w", err)
	}

	c, err := iter.cursorOf(row)
	if err != nil {
		return nil, err
	}

	// Rows identical to the last one are all in the table already: the
	// cursor counts them as handed out, so a tail does not re-read them.
	query = fmt.Sprintf("SELECT count() FROM %s WHERE %s", iter.table, iter.compare(c, "="))
	if err := iter.db.QueryRowxContext(ctx, query).Scan(&c.Seen); err != nil {
		return nil, fmt.Errorf("count the rows equal to the last one: %w", err)
	}

	return c, nil
}

// checkRewound runs when a poll found nothing: if the table has rows and all
// of them are below the cursor, the table was truncated, recreated or
// restored, and rows inserted from now on would be skipped. It cannot see a
// table that was emptied (a table with no rows has nothing below the cursor),
// and it runs at most every rewindEvery.
// guard: rewound tests=TestSourceExternalState_TableTruncated
func (iter *Iterator) checkRewound(ctx context.Context) error {
	c := iter.position.Cursor
	if c == nil {
		return nil
	}

	if iter.rewindEvery > 0 && time.Since(iter.lastRewind) < iter.rewindEvery {
		return nil
	}

	iter.lastRewind = time.Now()

	query := fmt.Sprintf("SELECT count(), countIf(%s >= CAST(%s AS %s)) FROM %s",
		ident(iter.orderingColumn), quote(c.Ordering.Value), c.Ordering.Type, iter.table)

	var total, atOrAbove uint64
	if err := iter.db.QueryRowxContext(ctx, query).Scan(&total, &atOrAbove); err != nil {
		return fmt.Errorf("check the table against the cursor: %w", err)
	}

	if total > 0 && atOrAbove == 0 {
		return &codes.Error{
			Code: codes.SourceRewound, Param: "table",
			Msg: fmt.Sprintf("all %d rows of %q are below the cursor (ordering %s): the table was truncated, recreated or "+
				"restored, and rows inserted now would be skipped", total, iter.table, c.Ordering.Value),
			Fix: "if the table was reset on purpose, reset the pipeline's position and re-read it; otherwise find what changed the table", //nolint:lll // message text
		}
	}

	return nil
}

// populateKeyColumns populates keyColumn from the database metadata
// or from the orderingColumn configuration field in the described order if it's empty.
func (iter *Iterator) populateKeyColumns(ctx context.Context, database string) error {
	if len(iter.keyColumns) != 0 {
		return nil
	}

	//nolint:sqlclosecheck // false positive, see: https://github.com/ryanrolds/sqlclosecheck/issues/35
	rows, err := iter.db.QueryxContext(ctx,
		"SELECT name FROM system.columns WHERE database = if(? = '', currentDatabase(), ?) AND table = ? "+
			"AND is_in_primary_key = 1 ORDER BY position", database, database, iter.table)
	if err != nil {
		return fmt.Errorf("execute select primary keys query: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var keyColumn string
		if err = rows.Scan(&keyColumn); err != nil {
			return fmt.Errorf("scan key column value: %w", err)
		}

		iter.keyColumns = append(iter.keyColumns, keyColumn)
	}

	if err := rows.Err(); err != nil {
		return fmt.Errorf("failed to iterate over rows: %w", err)
	}

	if len(iter.keyColumns) == 0 {
		iter.keyColumns = []string{iter.orderingColumn}
	}

	return nil
}
