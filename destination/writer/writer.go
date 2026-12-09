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

// Package writer writes OpenCDC records to a ClickHouse table.
//
// Invariants (CLAUDE.md numbering):
//
//  1. A record is acknowledged (counted in the n Write returns) only after its
//     statement returned: an insert batch after the block was accepted
//     (async_insert is forced off), a mutation after mutations_sync=2 reported
//     it applied.
//  3. A record is never dropped: an update or delete the table or the write
//     mode cannot apply is a CLICKHOUSE_ENGINE_UNSUPPORTED_OP error.
//  4. Records of one key reach ClickHouse in arrival order: a run of
//     consecutive inserts is one batch, and that batch is flushed and awaited
//     before the next update or delete is issued.
//  6. A value is stored exactly or the write fails with a coded error.
package writer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/conduitio-labs/conduit-connector-clickhouse/codes"
	"github.com/conduitio-labs/conduit-connector-clickhouse/internal/tableinfo"
	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/jmoiron/sqlx"
)

// metadataFieldTable is a name of a record metadata field that stores a ClickHouse table name.
const metadataFieldTable = "clickhouse.table"

// Names of the configuration parameters an error concerns.
const (
	paramWriteMode     = "write.mode"
	paramVersionColumn = "version.column"
)

// Mode is how the writer applies a record.
type Mode string

const (
	// ModeAuto resolves at Open: versioned for a ReplacingMergeTree table
	// with a version column configured, plain otherwise.
	ModeAuto Mode = "auto"
	// ModePlain inserts create and snapshot records. A redelivered record is
	// inserted again. Update and delete records are refused.
	ModePlain Mode = "plain"
	// ModeMutation applies update and delete records with
	// ALTER TABLE ... UPDATE/DELETE and waits for the mutation.
	ModeMutation Mode = "mutation"
	// ModeVersioned writes every record, deletes included, as an insert into
	// a ReplacingMergeTree table with a version and an is_deleted column.
	ModeVersioned Mode = "versioned"
)

var (
	// ErrNoPayload occurs when there's no payload to insert or update.
	ErrNoPayload = errors.New("no payload")
	// ErrNoKey occurs when there is no value for key.
	ErrNoKey = errors.New("key value must be provided")
)

// Params are the settings of a Writer.
type Params struct {
	DB *sqlx.DB
	// Database is the database named in the connection URL, "" for the
	// session's default.
	Database string
	Table    string
	// KeyColumns are used when a record has no key.
	KeyColumns []string
	Mode       Mode
	// VersionColumn and VersionFrom: see ModeVersioned. VersionFrom is
	// "metadata:<key>" or "payload:<column>".
	VersionColumn string
	VersionFrom   string
	// DeletedColumn is the is_deleted column of a versioned table.
	DeletedColumn string
	// AllowedTables are tables, besides Table, that a record's
	// clickhouse.table metadata may name.
	AllowedTables []string
	// MutationTimeout bounds the wait for one mutation.
	MutationTimeout time.Duration
	// UseDefaults leaves a column with a DEFAULT out of an insert when the
	// record has no value for it, so the server applies the default.
	UseDefaults bool
}

type column struct {
	name        string
	typ         *chType
	defaultKind string
}

type tableState struct {
	columns map[string]*column
	order   []string
}

// Writer writes records to ClickHouse.
type Writer struct {
	p       Params
	mode    Mode
	allowed map[string]struct{}

	versionKind string
	versionKey  string

	mu     sync.Mutex
	tables map[string]*tableState
}

// NewWriter checks the table against the configuration and resolves the
// write mode. Every refusal is a coded error at Open, before a record is
// read.
func NewWriter(ctx context.Context, p Params) (*Writer, error) {
	w := &Writer{p: p, tables: map[string]*tableState{}, allowed: map[string]struct{}{p.Table: {}}}
	for _, t := range p.AllowedTables {
		w.allowed[t] = struct{}{}
	}

	info, err := tableinfo.Describe(ctx, p.DB, p.Database, p.Table)
	if err != nil {
		return nil, err
	}

	if err := w.checkDurable(p.Table, info.Engine); err != nil {
		return nil, err
	}

	for _, t := range p.AllowedTables {
		other, err := tableinfo.Describe(ctx, p.DB, p.Database, t)
		if err != nil {
			return nil, err
		}

		if err := w.checkDurable(t, other.Engine); err != nil {
			return nil, err
		}
	}

	if err := w.resolveMode(info); err != nil {
		return nil, err
	}

	if w.mode == ModeVersioned {
		kind, key, ok := strings.Cut(p.VersionFrom, ":")
		if !ok || (kind != "metadata" && kind != "payload") || key == "" {
			return nil, &codes.Error{
				Code: codes.VersionUndefined, Param: "version.from",
				Msg: fmt.Sprintf("version.from %q must be metadata:<key> or payload:<column>", p.VersionFrom),
				Fix: "name where the order of a change comes from, for example payload:version; the wall clock and opencdc.readAt are never used", //nolint:lll // message text
			}
		}

		w.versionKind, w.versionKey = kind, key
	}

	// Load the configured table's columns now so a missing column named in
	// the configuration is an Open error.
	st, err := w.table(ctx, p.Table)
	if err != nil {
		return nil, err
	}

	if w.mode == ModeVersioned {
		for _, name := range []string{p.VersionColumn, p.DeletedColumn} {
			if name == "" {
				continue
			}

			if _, ok := st.columns[name]; !ok {
				return nil, &codes.Error{
					Code: codes.ConfigInvalid, Param: paramVersionColumn,
					Msg: fmt.Sprintf("column %q does not exist in table %q", name, p.Table),
					Fix: "fix version.column and deleted.column",
				}
			}
		}
	}

	return w, nil
}

// Mode returns the resolved write mode.
func (w *Writer) Mode() Mode { return w.mode }

// durableEngine reports whether an INSERT the server acknowledged is stored
// on disk. Everything else acknowledges rows it drops (Null), holds in memory
// (Memory, Buffer, Set, Join), or hands to something else (Distributed
// forwards to shards, a View or MaterializedView to other tables, URL, S3, Kafka and the
// other external engines write elsewhere). The MergeTree family and the Log
// family write to local disk.
func durableEngine(engine string) bool {
	switch engine {
	case "Log", "TinyLog", "StripeLog": //nolint:goconst // engine names
		return true
	default:
		return strings.HasSuffix(engine, "MergeTree")
	}
}

// checkDurable refuses a table whose engine can acknowledge an insert that is
// never stored.
// guard: durable-engine tests=TestDestination_NonDurableEnginesRefused|TestDurableEngine
func (w *Writer) checkDurable(table, engine string) error {
	if durableEngine(engine) {
		return nil
	}

	return &codes.Error{
		Code: codes.EngineUnsupportedOp, Param: "table",
		Msg: fmt.Sprintf("table %q uses engine %s, which can acknowledge an insert that is never stored durably "+
			"(Null drops rows, Memory, Buffer, Set and Join hold them in memory, Distributed forwards them to shards "+
			"asynchronously, and the external engines write elsewhere)", table, engine),
		Fix: "write to the MergeTree (or Log family) table itself; a Distributed or Buffer table in front of it is not " +
			"something this connector can confirm reached disk",
	}
}

func supportsMutations(engine string) bool { return strings.HasSuffix(engine, "MergeTree") }

func isReplacing(engine string) bool { return strings.HasSuffix(engine, "ReplacingMergeTree") }

func (w *Writer) resolveMode(info tableinfo.Info) error {
	mode := w.p.Mode
	if mode == "" || mode == ModeAuto {
		mode = ModePlain
		if isReplacing(info.Engine) && w.p.VersionColumn != "" {
			mode = ModeVersioned
		}
	}

	switch mode {
	case ModePlain:
	case ModeMutation:
		if !supportsMutations(info.Engine) {
			return &codes.Error{
				Code: codes.EngineUnsupportedOp, Param: paramWriteMode,
				Msg: fmt.Sprintf("write.mode mutation needs a MergeTree-family table; %q uses engine %s, which has no mutations",
					w.p.Table, info.Engine),
				Fix: "use a MergeTree table, or write.mode plain for a table that only receives inserts",
			}
		}
	case ModeVersioned:
		if !isReplacing(info.Engine) {
			return &codes.Error{
				Code: codes.EngineUnsupportedOp, Param: paramWriteMode,
				Msg: fmt.Sprintf("write.mode versioned needs a ReplacingMergeTree table; %q uses engine %s", w.p.Table, info.Engine), //nolint:lll // message text
				Fix: "create the table with ENGINE = ReplacingMergeTree(version, is_deleted)",
			}
		}

		if w.p.VersionColumn == "" {
			return &codes.Error{
				Code: codes.VersionUndefined, Param: paramVersionColumn,
				Msg: "write.mode versioned needs version.column",
				Fix: "set version.column to the version column of the ReplacingMergeTree table",
			}
		}

		args := engineArgs(info.EngineFull)
		if len(args) == 0 || args[0] != w.p.VersionColumn {
			return &codes.Error{
				Code: codes.ConfigInvalid, Param: paramVersionColumn,
				Msg: fmt.Sprintf("version.column %q is not the version column of the table's engine (%s)", w.p.VersionColumn, info.EngineFull), //nolint:lll // message text
				Fix: "set version.column to the first argument of ReplacingMergeTree(...)",
			}
		}

		if w.p.DeletedColumn != "" && (len(args) < 2 || args[1] != w.p.DeletedColumn) {
			return &codes.Error{
				Code: codes.ConfigInvalid, Param: "deleted.column",
				Msg: fmt.Sprintf("deleted.column %q is not the is_deleted column of the table's engine (%s)", w.p.DeletedColumn, info.EngineFull), //nolint:lll // message text
				Fix: "set deleted.column to the second argument of ReplacingMergeTree(version, is_deleted)",
			}
		}
	default:
		return &codes.Error{
			Code: codes.ConfigInvalid, Param: paramWriteMode,
			Msg: fmt.Sprintf("unknown write.mode %q", mode),
			Fix: "use auto, plain, mutation or versioned",
		}
	}

	w.mode = mode

	return nil
}

// engineArgs returns the arguments of the engine in engine_full that name
// columns: ReplacingMergeTree(version, is_deleted) gives [version is_deleted];
// the Replicated variant has two leading path arguments, which are dropped.
func engineArgs(full string) []string {
	i := strings.IndexByte(full, '(')
	if i < 0 {
		return nil
	}

	name := full[:i]

	j := strings.IndexByte(full, ')')
	if j < i {
		return nil
	}

	args := splitTop(full[i+1 : j])
	if strings.HasPrefix(name, "Replicated") && len(args) >= 2 {
		args = args[2:]
	}

	for k := range args {
		args[k] = strings.Trim(args[k], "'` ")
	}

	if len(args) == 1 && args[0] == "" {
		return nil
	}

	return args
}

// table returns the cached columns of a table, loading them on first use.
func (w *Writer) table(ctx context.Context, name string) (*tableState, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	if st, ok := w.tables[name]; ok {
		return st, nil
	}

	cols, err := tableinfo.Columns(ctx, w.p.DB, w.p.Database, name)
	if err != nil {
		return nil, err
	}

	if len(cols) == 0 {
		return nil, &codes.Error{
			Code: codes.TableNotFound, Param: "table",
			Msg: fmt.Sprintf("table %q does not exist or has no columns visible to the user", name),
			Fix: "create the table or fix the table name",
		}
	}

	st := &tableState{columns: map[string]*column{}}

	for _, c := range cols {
		t, err := parseType(c.Type)
		if err != nil {
			return nil, fmt.Errorf("column %q type %q: %w", c.Name, c.Type, err)
		}

		st.columns[c.Name] = &column{name: c.Name, typ: t, defaultKind: c.DefaultKind}
		st.order = append(st.order, c.Name)
	}

	w.tables[name] = st

	return st, nil
}

// forget drops the cached columns of a table, so the next write describes it
// again (the table may have been recreated or altered).
func (w *Writer) forget(name string) {
	w.mu.Lock()
	defer w.mu.Unlock()

	delete(w.tables, name)
}

func (w *Writer) tableName(rec opencdc.Record) (string, error) {
	name, ok := rec.Metadata[metadataFieldTable]
	if !ok || name == "" {
		return w.p.Table, nil
	}

	if _, ok := w.allowed[name]; !ok {
		return "", &codes.Error{
			Code: codes.TableNotAllowed, Param: "tables.allowed",
			Msg: fmt.Sprintf("record metadata %s names table %q, which is not the configured table %q and not in tables.allowed",
				metadataFieldTable, name, w.p.Table),
			Fix: "add the table to tables.allowed, or stop the source writing the metadata; the column types of the configured table are not valid for another table", //nolint:lll // message text
		}
	}

	return name, nil
}

// decode returns the fields of record data: structured data as is, raw data
// as a JSON object with numbers kept exact (json.Number).
func decode(d opencdc.Data) (map[string]any, error) {
	switch v := d.(type) {
	case nil:
		return nil, nil
	case opencdc.StructuredData:
		if len(v) == 0 {
			return nil, nil
		}

		return map[string]any(v), nil
	default:
		b := d.Bytes()
		if len(b) == 0 {
			return nil, nil
		}

		dec := json.NewDecoder(strings.NewReader(string(b)))
		dec.UseNumber()

		var out map[string]any
		if err := dec.Decode(&out); err != nil {
			return nil, fmt.Errorf("data is not a JSON object: %w", err)
		}

		if dec.More() {
			return nil, errors.New("data is not a single JSON object")
		}

		return out, nil
	}
}

// insertLike reports whether the record is written as an insert in this mode.
func (w *Writer) insertLike(op opencdc.Operation) bool {
	switch op {
	case opencdc.OperationCreate, opencdc.OperationSnapshot:
		return true
	case opencdc.OperationUpdate, opencdc.OperationDelete:
		return w.mode == ModeVersioned
	default:
		return false
	}
}

// Write writes the records in order and returns how many, from the start,
// are durably handled. It returns n < len(records) with an error for the
// record at index n.
func (w *Writer) Write(ctx context.Context, records []opencdc.Record) (int, error) {
	i := 0

	for i < len(records) {
		rec := records[i]

		table, err := w.tableName(rec)
		if err != nil {
			return i, err
		}

		if w.insertLike(rec.Operation) {
			// Invariant 4: only a run of consecutive inserts into one table
			// is batched; the run ends at the first update or delete.
			// guard: ordered-runs tests=TestDestinationOrdering_RandomOpsMatchModel
			j := i + 1
			for j < len(records) && w.insertLike(records[j].Operation) {
				next, err := w.tableName(records[j])
				if err != nil || next != table {
					break
				}

				j++
			}

			n, err := w.insertRun(ctx, table, records[i:j])
			i += n

			if err != nil {
				return i, withKey(records[i], err)
			}

			continue
		}

		if err := w.applyOther(ctx, table, rec); err != nil {
			return i, withKey(rec, err)
		}

		// Invariant 1: applyOther returned after the mutation was applied.
		i++
	}

	return i, nil
}

func withKey(rec opencdc.Record, err error) error {
	if rec.Key != nil {
		return fmt.Errorf("key %s: %w", string(rec.Key.Bytes()), err)
	}

	return fmt.Errorf("record with no key: %w", err)
}

func (w *Writer) applyOther(ctx context.Context, table string, rec opencdc.Record) error {
	switch rec.Operation {
	case opencdc.OperationUpdate, opencdc.OperationDelete:
		// Invariant 3: an update or delete the mode cannot apply is refused, not acknowledged.
		// guard: refuse-update-delete tests=TestDestination_(PlainRefuses|EngineWithout)
		if w.mode != ModeMutation {
			return &codes.Error{
				Code: codes.EngineUnsupportedOp, Param: paramWriteMode,
				Msg: fmt.Sprintf("%s record refused: write.mode is %s, which only inserts", rec.Operation, w.mode),
				Fix: "use write.mode versioned on a ReplacingMergeTree table, or write.mode mutation on a MergeTree table",
			}
		}

		return w.mutate(ctx, table, rec)
	default:
		return fmt.Errorf("unsupported operation %q", rec.Operation)
	}
}

type row struct {
	cols []string
	vals []any
}

// insertRun inserts the records as batches, one per run of identical column
// sets, and returns how many records are in inserted batches. A record that
// cannot be converted ends the run: the records before it are inserted first.
func (w *Writer) insertRun(ctx context.Context, table string, recs []opencdc.Record) (int, error) {
	var (
		done    int
		pending []row
		key     string
	)

	flush := func() error {
		if len(pending) == 0 {
			return nil
		}

		if err := w.flush(ctx, table, pending); err != nil {
			return err
		}

		done += len(pending)
		pending = nil

		return nil
	}

	for _, rec := range recs {
		r, err := w.buildRow(ctx, table, rec)
		if err != nil {
			if ferr := flush(); ferr != nil {
				return done, ferr
			}

			return done, err
		}

		k := strings.Join(r.cols, "\x00")
		if len(pending) > 0 && k != key {
			if err := flush(); err != nil {
				return done, err
			}
		}

		key = k

		pending = append(pending, r)
	}

	if err := flush(); err != nil {
		return done, err
	}

	return done, nil
}

// flush inserts the rows as one block and waits for the server to accept it.
func (w *Writer) flush(ctx context.Context, table string, rows []row) (err error) {
	cols := make([]string, len(rows[0].cols))
	for i, c := range rows[0].cols {
		cols[i] = quoteIdent(c)
	}

	//nolint:gosec // table is configuration, columns are quoted
	query := fmt.Sprintf("INSERT INTO %s (%s)", table, strings.Join(cols, ","))

	// async_insert=0: with the server default of asynchronous inserts the
	// statement can return before the data is durable (invariant 1).
	// Invariant 1: with asynchronous inserts on (a profile, or the URL) the
	// server acknowledges before the data is stored.
	// guard: async-insert tests=TestDestination_AsyncInsertProfileDoesNotAckEarly
	ctx = clickhouse.Context(ctx, clickhouse.WithSettings(clickhouse.Settings{"async_insert": 0}))

	tx, err := w.p.DB.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin insert: %w", err)
	}

	defer func() {
		if err != nil {
			_ = tx.Rollback()
			// The table may have been dropped, recreated or altered.
			w.forget(table)
		}
	}()

	stmt, err := tx.PrepareContext(ctx, query)
	if err != nil {
		return fmt.Errorf("prepare %q: %w", query, err)
	}

	for _, r := range rows {
		if _, err = stmt.ExecContext(ctx, r.vals...); err != nil {
			return fmt.Errorf("append row to %q: %w", query, err)
		}
	}

	if err = tx.Commit(); err != nil {
		return fmt.Errorf("send insert %q: %w", query, err)
	}

	return nil
}

// buildRow converts a record into the columns and values to insert.
func (w *Writer) buildRow(ctx context.Context, table string, rec opencdc.Record) (row, error) {
	st, err := w.table(ctx, table)
	if err != nil {
		return row{}, err
	}

	if rec.Operation == opencdc.OperationDelete {
		return w.deleteRow(ctx, table, st, rec)
	}

	payload, err := decode(rec.Payload.After)
	if err != nil {
		return row{}, fmt.Errorf("decode payload: %w", err)
	}

	if payload == nil {
		return row{}, ErrNoPayload
	}

	vals := map[string]any{}

	for name, v := range payload {
		col, err := w.column(ctx, table, name)
		if err != nil {
			return row{}, err
		}

		c, err := convert(name, col.typ, v)
		if err != nil {
			return row{}, err
		}

		vals[name] = c
	}

	if w.mode == ModeVersioned {
		if err := w.versionedRow(ctx, table, st, rec, payload, vals, false); err != nil {
			return row{}, err
		}
	}

	if err := w.requireColumns(st, vals, table); err != nil {
		return row{}, err
	}

	return sortedRow(vals), nil
}

// requireColumns refuses a row that leaves out a column ClickHouse would fill
// with the type's zero value (invariant 6). A Nullable column is NULL when
// the field is absent; a column with a DEFAULT is left out of the insert, so
// the server applies the default, only when columns.useDefaults is set;
// MATERIALIZED, ALIAS and EPHEMERAL columns are the server's.
// guard: missing-column tests=TestDestination_MissingColumnsRefused
func (w *Writer) requireColumns(st *tableState, vals map[string]any, table string) error {
	for _, name := range st.order {
		c := st.columns[name]
		if _, ok := vals[name]; ok || name == w.p.VersionColumn || name == w.p.DeletedColumn {
			continue
		}

		switch {
		case c.defaultKind == "MATERIALIZED" || c.defaultKind == "ALIAS" || c.defaultKind == "EPHEMERAL":
			continue
		case c.defaultKind == "DEFAULT" && w.p.UseDefaults:
			continue
		case c.typ.nullable && c.defaultKind == "" && w.mode != ModeVersioned:
			continue // the field is absent: NULL
		case c.defaultKind == "DEFAULT":
			return &codes.Error{
				Code: codes.ColumnMissing, Param: name,
				Msg: fmt.Sprintf("the record has no value for column %q of table %q, which has a DEFAULT; whether the "+
					"default is what you want is the operator's decision", name, table),
				Fix: "send the field, or set columns.useDefaults: true to let the server apply the DEFAULT",
			}
		default:
			return &codes.Error{
				Code: codes.ColumnMissing, Param: name,
				Msg: fmt.Sprintf("the record has no value for column %q of table %q (%s); ClickHouse would store the "+
					"type's zero value", name, table, c.typ.raw),
				Fix: "send the field, make the column Nullable, or give it a DEFAULT and set columns.useDefaults: true",
			}
		}
	}

	return nil
}

// deleteRow is the row of a delete record in versioned mode: the key, the
// version and is_deleted = 1.
func (w *Writer) deleteRow(ctx context.Context, table string, st *tableState, rec opencdc.Record) (row, error) {
	keys, err := w.keyValues(ctx, table, rec, nil)
	if err != nil {
		return row{}, err
	}

	vals := map[string]any{}

	for name, k := range keys {
		vals[name] = k.value
	}

	before, err := decode(rec.Payload.Before)
	if err != nil {
		return row{}, fmt.Errorf("decode payload before: %w", err)
	}

	if err := w.versionedRow(ctx, table, st, rec, before, vals, true); err != nil {
		return row{}, err
	}

	return sortedRow(vals), nil
}

func sortedRow(vals map[string]any) row {
	r := row{cols: make([]string, 0, len(vals))}
	for c := range vals {
		r.cols = append(r.cols, c)
	}

	sort.Strings(r.cols)

	r.vals = make([]any, len(r.cols))
	for i, c := range r.cols {
		r.vals[i] = vals[c]
	}

	return r
}

// column returns a column of the table; an unknown column is looked up again
// once, in case it was added after the table was described.
func (w *Writer) column(ctx context.Context, table, name string) (*column, error) {
	st, err := w.table(ctx, table)
	if err != nil {
		return nil, err
	}

	if c, ok := st.columns[name]; ok {
		return c, nil
	}

	w.forget(table)

	st, err = w.table(ctx, table)
	if err != nil {
		return nil, err
	}

	if c, ok := st.columns[name]; ok {
		return c, nil
	}

	return nil, &codes.Error{
		Code: codes.SchemaDrift, Param: name,
		Msg: fmt.Sprintf("the record has column %q, which table %q does not have", name, table),
		Fix: "add the column to the table, or remove the field from the records; the connector never adds, renames or drops columns", //nolint:lll // message text
	}
}

// versionedRow adds the version and is_deleted values to vals. For an upsert
// it also requires every column without a default to be present: a row that
// leaves one out would reset that column to its type's zero value when it
// replaces the row it supersedes.
func (w *Writer) versionedRow(ctx context.Context, table string, _ *tableState, rec opencdc.Record,
	fields map[string]any, vals map[string]any, deleted bool,
) error {
	// Invariant 4/6: no version, no write: never the wall clock or readAt.
	// guard: version-defined tests=TestDestination_VersionedUndefinedVersionRefused
	version, err := w.versionValue(ctx, table, rec, fields)
	if err != nil {
		return err
	}

	vals[w.p.VersionColumn] = version

	if w.p.DeletedColumn != "" {
		dcol, err := w.column(ctx, table, w.p.DeletedColumn)
		if err != nil {
			return err
		}

		flag := json.Number("0")
		if deleted {
			flag = json.Number("1")
		}

		d, err := convert(w.p.DeletedColumn, dcol.typ, flag)
		if err != nil {
			return err
		}

		vals[w.p.DeletedColumn] = d
	} else if deleted {
		return &codes.Error{
			Code: codes.EngineUnsupportedOp, Param: "deleted.column",
			Msg: "delete record refused: versioned mode has no deleted.column to mark it with",
			Fix: "create the table with ReplacingMergeTree(version, is_deleted) and set deleted.column",
		}
	}

	if deleted {
		return nil
	}

	return nil
}

// versionValue reads the version of a record from where version.from says
// and converts it to the version column's type exactly.
func (w *Writer) versionValue(ctx context.Context, table string, rec opencdc.Record, fields map[string]any) (any, error) { //nolint:lll // message text
	var raw any

	switch w.versionKind {
	case "metadata":
		s, ok := rec.Metadata[w.versionKey]
		if !ok {
			return nil, versionMissing(w.p.VersionFrom, rec)
		}

		raw = s
	default:
		v, ok := fields[w.versionKey]
		if !ok {
			// A delete may carry its version only in the payload after.
			if after, err := decode(rec.Payload.After); err == nil {
				v, ok = after[w.versionKey]
			}
		}

		if !ok || v == nil {
			return nil, versionMissing(w.p.VersionFrom, rec)
		}

		raw = v
	}

	vcol, err := w.column(ctx, table, w.p.VersionColumn)
	if err != nil {
		return nil, err
	}

	// Metadata values are strings; a numeric version column reads the text
	// as the number it spells.
	if s, ok := raw.(string); ok {
		switch vcol.typ.kind {
		case kindInt, kindUint, kindBigInt, kindDecimal, kindFloat:
			raw = json.Number(s)
		}
	}

	return convert(w.p.VersionColumn, vcol.typ, raw)
}

func versionMissing(from string, rec opencdc.Record) error {
	return &codes.Error{
		Code: codes.VersionUndefined, Param: "version.from",
		Msg: fmt.Sprintf("the %s record has no value for version.from %q", rec.Operation, from),
		Fix: "make the source write the order of a change into the record, for example a row version column, or use write.mode plain", //nolint:lll // message text
	}
}

type keyValue struct {
	value any
	typ   *chType
}

// keyValues returns the key columns of the record with their converted
// values: from the record key, or from the payload by the configured key
// columns.
func (w *Writer) keyValues(ctx context.Context, table string, rec opencdc.Record,
	payload map[string]any,
) (map[string]keyValue, error) {
	key, err := decode(rec.Key)
	if err != nil {
		return nil, fmt.Errorf("decode key: %w", err)
	}

	if key == nil {
		key = map[string]any{}

		for _, name := range w.p.KeyColumns {
			v, ok := payload[name]
			if !ok {
				return nil, fmt.Errorf("key column %q not found", name)
			}

			key[name] = v
		}
	}

	if len(key) == 0 {
		return nil, ErrNoKey
	}

	out := make(map[string]keyValue, len(key))

	for name, v := range key {
		col, err := w.column(ctx, table, name)
		if err != nil {
			return nil, err
		}

		if v == nil {
			return nil, &codes.Error{
				Code: codes.NullViolation, Param: name,
				Msg: fmt.Sprintf("key column %q is null; a mutation on it would match no row", name),
				Fix: "fix the key of the record",
			}
		}

		c, err := convert(name, col.typ, v)
		if err != nil {
			return nil, err
		}

		out[name] = keyValue{value: c, typ: col.typ}
	}

	return out, nil
}

// mutate applies an update or delete as ALTER TABLE ... UPDATE/DELETE and
// returns after the mutation was applied.
func (w *Writer) mutate(ctx context.Context, table string, rec opencdc.Record) error { //nolint:gocyclo,lll // one statement builder per operation
	var payload map[string]any

	if rec.Operation == opencdc.OperationUpdate {
		var err error

		payload, err = decode(rec.Payload.After)
		if err != nil {
			return fmt.Errorf("decode payload: %w", err)
		}

		if payload == nil {
			return ErrNoPayload
		}
	}

	keys, err := w.keyValues(ctx, table, rec, payload)
	if err != nil {
		return err
	}

	names := make([]string, 0, len(keys))
	for n := range keys {
		names = append(names, n)
	}

	sort.Strings(names)

	where := make([]string, len(names))

	for i, n := range names {
		lit, err := literal(keys[n].typ, keys[n].value)
		if err != nil {
			return err
		}

		where[i] = quoteIdent(n) + " = " + lit
	}

	var query string

	if rec.Operation == opencdc.OperationDelete {
		query = fmt.Sprintf("ALTER TABLE %s DELETE WHERE %s", table, strings.Join(where, " AND "))
	} else {
		set := make([]string, 0, len(payload))

		fields := make([]string, 0, len(payload))
		for n := range payload {
			if _, isKey := keys[n]; !isKey {
				fields = append(fields, n)
			}
		}

		sort.Strings(fields)

		for _, n := range fields {
			col, err := w.column(ctx, table, n)
			if err != nil {
				return err
			}

			c, err := convert(n, col.typ, payload[n])
			if err != nil {
				return err
			}

			lit, err := literal(col.typ, c)
			if err != nil {
				return err
			}

			set = append(set, quoteIdent(n)+" = "+lit)
		}

		if len(set) == 0 {
			return nil // only key columns: there is nothing to change.
		}

		// Invariant 3: a mutation reports no affected rows, so an update for
		// a key with no row is acknowledged and stores nothing. Look first;
		// a delete of a missing key is not an error (a redelivered delete).
		// guard: update-row-exists tests=TestDestination_MutationUpdateOfMissingRowRefused
		if err := w.requireRow(ctx, table, where); err != nil {
			return err
		}

		query = fmt.Sprintf("ALTER TABLE %s UPDATE %s WHERE %s", table, strings.Join(set, ", "), strings.Join(where, " AND "))
	}

	// Invariant 1: mutations are asynchronous by default, and the record
	// must not be acknowledged while its change is queued. mutations_sync=2
	// makes the statement wait until every replica applied it.
	// guard: mutations-sync tests=TestDestination_MutationNotAcknowledgedWhilePending
	query += " SETTINGS mutations_sync = 2"

	timeout := w.p.MutationTimeout
	if timeout <= 0 {
		timeout = 5 * time.Minute
	}

	mctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	if _, err := w.p.DB.ExecContext(mctx, query); err != nil {
		w.forget(table)

		if errors.Is(err, context.DeadlineExceeded) || errors.Is(mctx.Err(), context.DeadlineExceeded) {
			return &codes.Error{
				Code: codes.MutationNotApplied, Param: "mutation.timeout",
				Msg: fmt.Sprintf("the mutation was not applied within %s; it may still be queued", timeout),
				Fix: "check system.mutations for the table (is_done, latest_fail_reason); the record is redelivered and the mutation is idempotent", //nolint:lll // message text
				Err: err,
			}
		}

		return fmt.Errorf("exec %s: %w", firstWords(query), err)
	}

	return nil
}

// requireRow fails with CLICKHOUSE_ROW_NOT_FOUND when no row matches.
func (w *Writer) requireRow(ctx context.Context, table string, where []string) error {
	var n uint64

	query := fmt.Sprintf("SELECT count() FROM %s WHERE %s", table, strings.Join(where, " AND "))
	if err := w.p.DB.QueryRowxContext(ctx, query).Scan(&n); err != nil {
		return fmt.Errorf("look for the row to update: %w", err)
	}

	if n == 0 {
		return &codes.Error{
			Code: codes.RowNotFound, Param: "keyColumns",
			Msg: fmt.Sprintf("the update record names a key with no row in %q (%s); ALTER TABLE ... UPDATE would match "+
				"nothing and store nothing", table, strings.Join(where, " AND ")),
			Fix: "send the create (or snapshot) record first, or use write.mode versioned, where an update is an insert",
		}
	}

	return nil
}

func firstWords(q string) string {
	if i := strings.Index(q, " WHERE "); i > 0 {
		return q[:i]
	}

	return q
}
