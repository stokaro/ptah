// Package datadiff computes row-level differences between the desired managed
// (reference/seed) data declared in Go sources and the rows currently stored in
// a database table.
//
// It is a pure computation layer with no database or filesystem dependencies. A
// caller in a later phase composes the full pipeline: load desired rows with
// manageddata.LoadRows, read the live rows with dbschema.ReadTableRows, and
// hand both to [Compute]. Rendering the resulting diff into DML and wiring it
// into the migrate/apply commands are separate, later phases; this package only
// reports what changed.
//
// # Value comparison
//
// ComputeWithOptions uses column types to compare keys and managed values
// across driver representations. When a type has no comparison rule,
// strings and bytes compare by content and Go numeric types with the same
// spelling compare equally. A SQL NULL remains distinct from an empty string.
package datadiff

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"ptah.run/core/platform"
	"ptah.run/core/platform/descriptor"
)

// Row is a single table row keyed by column name. It matches the shape returned
// by manageddata.LoadRows and dbschema.ReadTableRows.
type Row = map[string]any

// RowUpdate describes a row present in both the desired and live data whose
// managed columns differ. Both Desired and Live are carried so a later phase can
// render a reversible UPDATE (Desired drives the forward statement, Live the
// rollback). Key holds only the key-column values that identify the row.
type RowUpdate struct {
	Key     map[string]any
	Desired Row
	Live    Row
}

// DataDiff is the set of row-level changes needed to bring a table's live rows
// in line with the desired managed data.
//
// Inserts are rows present in the desired data but absent live. Deletes are
// rows present live but absent from the desired data. Updates are rows present
// in both whose managed columns differ. Inserts, Updates, and Deletes are each
// sorted by their composite key so the output is deterministic and testable.
type DataDiff struct {
	// IdentityColumns names columns that reject ordinary explicit inserts.
	IdentityColumns []string
	// Schema is the database schema the table belongs to, or empty for the
	// connection's default schema. It does not affect the diff computation (rows
	// are matched by key regardless of schema); it identifies the target table so
	// [Render] can emit a schema-qualified name.
	Schema string
	Table  string
	Keys   []string
	// ColumnTypes maps a column to the type its table declares for it. Compute
	// leaves it empty; ComputeWithOptions takes it from its caller. [Render]
	// reads it where a dialect refuses the literal a value would
	// otherwise take: declared text for an Oracle DATE or TIMESTAMP column. A
	// column the map does not name renders from its Go value alone.
	//
	// For an owner that writes typed literals, as an engine that types every
	// literal needs, it holds each column's type as the table has it on the
	// target, and [Render] writes each value in that type. The type a
	// declaration lands on can depend on the target's release line, so the
	// caller resolves it: from the live table where it exists, and otherwise
	// through the target's capabilities.
	ColumnTypes map[string]string
	Inserts     []Row
	Updates     []RowUpdate
	Deletes     []Row
}

// Compute computes the row-level diff for schema.table between the desired rows
// and the live rows, keyed by the key columns in keys. schema may be empty for
// the connection's default schema; it is recorded on the returned diff so
// [Render] can emit a schema-qualified name but does not affect matching.
//
// keys must be non-empty and every desired and live row must contain a value
// for each key column; a missing key column is a validation error. Rows are
// matched by the tuple of their key-column values, compared by their normalized
// string form (see the package documentation). A row is:
//
//   - an Insert if its key appears in desired but not live;
//   - a Delete if its key appears in live but not desired;
//   - an Update if its key appears in both and any managed column differs. Only
//     the columns present in the desired row (the managed columns) are compared,
//     so columns that exist only in the live row never trigger an update.
//
// A repeated key in either input is an error. Applying or rolling back by
// that key could affect several live rows while restoring only one of them.
func Compute(schema, table string, keys []string, desired, live []Row) (*DataDiff, error) {
	return ComputeWithOptions(schema, table, keys, desired, live, ComputeOptions{})
}

// ComputeOptions supplies the column types and dialect needed to compare
// values whose database representation differs from their declared spelling.
// A MySQL-family DATETIME has no time zone: its wall clock is compared even
// when the driver reads it as text or assigns a connection location to it.
type ComputeOptions struct {
	// Mode limits the writes. INSERT adds missing keys, UPSERT also updates
	// declared cells, and SYNC (the default) also removes absent keys.
	Mode string
	// UniqueColumns maps a unique constraint or index to its ordered columns.
	UniqueColumns map[string][]string
	Dialect       string
	ColumnTypes   map[string]string
}

// ComputeWithOptions computes the same row diff as [Compute], using the
// declared column types where the database's value needs type-aware matching.
// The returned diff carries ColumnTypes for [Render].
func ComputeWithOptions(schema, table string, keys []string, desired, live []Row, options ComputeOptions) (*DataDiff, error) {
	if len(keys) == 0 {
		return nil, errors.New("datadiff: keys must be non-empty")
	}
	switch options.Mode {
	case "", "SYNC", "INSERT", "UPSERT":
	default:
		return nil, fmt.Errorf("datadiff: unsupported data mode %q", options.Mode)
	}
	described, _ := platform.Lookup(options.Dialect)
	comparison := columnComparison{
		types: options.ColumnTypes, storage: described.ManagedData, typeAffinity: described.Comparison.TypeAffinity,
	}

	desiredByKey, err := indexByKey(keys, desired, "desired", comparison)
	if err != nil {
		return nil, err
	}
	liveByKey, err := indexByKey(keys, live, "live", comparison)
	if err != nil {
		return nil, err
	}

	diff := &DataDiff{
		Schema:      schema,
		Table:       table,
		Keys:        slices.Clone(keys),
		ColumnTypes: maps.Clone(options.ColumnTypes),
	}

	for _, k := range sortedKeys(desiredByKey) {
		desiredRow := desiredByKey[k]
		liveRow, ok := liveByKey[k]
		if !ok {
			diff.Inserts = append(diff.Inserts, desiredRow)
			continue
		}
		if options.Mode != "INSERT" && managedColumnsDiffer(desiredRow, liveRow, comparison) {
			diff.Updates = append(diff.Updates, RowUpdate{
				Key:     keyValues(keys, liveRow),
				Desired: desiredRow,
				Live:    liveRow,
			})
		}
	}

	if options.Mode == "INSERT" || options.Mode == "UPSERT" {
		return diff, nil
	}
	for _, k := range sortedKeys(liveByKey) {
		if _, ok := desiredByKey[k]; !ok {
			diff.Deletes = append(diff.Deletes, liveByKey[k])
		}
	}

	for _, name := range sortedKeys(options.UniqueColumns) {
		if err := diff.refuseKeyConflict(name, options.UniqueColumns[name], comparison); err != nil {
			return nil, err
		}
	}
	return diff, nil
}

type columnComparison struct {
	types        map[string]string
	storage      descriptor.ManagedData
	typeAffinity bool
}

func (c columnComparison) wallClockDateTime(column string) bool {
	return c.storage.DateTimeWallClock && wallClockDateTimeType(c.types[column])
}

func wallClockDateTimeType(declaredType string) bool {
	declared := strings.ToUpper(strings.TrimSpace(declaredType))
	return declared == "DATETIME" || strings.HasPrefix(declared, "DATETIME(")
}

// indexByKey checks both inputs before any change can be planned.
func indexByKey(keys []string, rows []Row, side string, comparison columnComparison) (map[string]Row, error) {
	out := make(map[string]Row, len(rows))
	for i, row := range rows {
		k, err := keyString(keys, row, comparison)
		if err != nil {
			return nil, fmt.Errorf("datadiff: %s row %d: %w", side, i+1, err)
		}
		if _, seen := out[k]; seen {
			if side == "live" {
				return nil, fmt.Errorf("datadiff: two live rows share the key %s", describeKey(keys, row))
			}
			return nil, fmt.Errorf("datadiff: two desired rows declare the key %s", describeKey(keys, row))
		}
		out[k] = row
	}
	return out, nil
}

// describeKey writes the key of row for a reader.
func describeKey(keys []string, row Row) string {
	values := make([]string, 0, len(keys))
	for _, key := range keys {
		values = append(values, fmt.Sprintf("%s=%v", key, row[key]))
	}
	return strings.Join(values, ", ")
}

// keyString builds a collision-free composite key from the key columns of row.
// Each normalized key value is length-prefixed and NUL-terminated so that no
// combination of values can produce the same string as a different tuple.
func keyString(keys []string, row Row, comparison columnComparison) (string, error) {
	var b strings.Builder
	for _, k := range keys {
		v, ok := row[k]
		if !ok {
			return "", fmt.Errorf("missing key column %q", k)
		}
		n := comparison.normalize(k, v)
		b.WriteString(strconv.Itoa(len(n)))
		b.WriteByte(':')
		b.WriteString(n)
		b.WriteByte(0)
	}
	return b.String(), nil
}

// keyValues returns a copy of just the key-column values of row.
func keyValues(keys []string, row Row) map[string]any {
	out := make(map[string]any, len(keys))
	for _, k := range keys {
		out[k] = row[k]
	}
	return out
}

// managedColumnsDiffer reports whether any column present in desired has a
// different normalized value than the same column in live. Columns present only
// in live are ignored, so a live row that is a superset of the managed columns
// does not spuriously register as an update.
func managedColumnsDiffer(desired, live Row, comparison columnComparison) bool {
	for col, desiredValue := range desired {
		if !comparison.equal(col, desiredValue, live[col]) {
			return true
		}
	}
	return false
}

func (c columnComparison) equal(column string, desired, live any) bool {
	normalized, ok := c.typedValue(column, desired)
	observed, liveOK := c.typedValue(column, live)
	if ok || liveOK {
		return ok && liveOK && normalized == observed
	}
	return valuesEqual(desired, live)
}

func (c columnComparison) normalize(column string, value any) string {
	if typed, ok := c.typedValue(column, value); ok {
		return "T" + typed
	}
	return normalizeValue(value)
}

func dateTimeWallClock(value any) (string, bool) {
	moment, ok := momentValue(value)
	if !ok {
		return "", false
	}
	return moment.Format("2006-01-02 15:04:05.999999999"), true
}

// valuesEqual answers whether a declared value and the value the database
// returned are the same value.
//
// The two arrive in different shapes. A declaration carries text -- the YAML
// says `2026-01-02T03:04:05Z` -- while a driver decides for itself what a
// timestamp column scans into, and pgx makes it a time.Time. Compared as
// strings those can never pair, so every reconciliation of a date or timestamp
// column plans the same UPDATE again and the convergence the reference-data
// page promises never arrives (stokaro/ptah#3261).
//
// The instant comparison is entered only where one side is a time and the other
// is text. Two texts stay two texts: in a text column `2026-01-02T03:04:05Z`
// and `2026-01-02T04:04:05+01:00` are different values, and folding them would
// report a converged row the author never wrote.
//
// A declared number or boolean meets text the same way. Measured on Oracle
// 23.26, the driver scans NUMBER(10) as "30" and NUMBER(1) as "1", so a
// declared 30 or true never paired with its own column and every
// reconciliation planned the same UPDATE again. The pair is equal only when the
// text is exactly what the renderer writes for the value, a boolean as 1 or 0,
// so "030" and "1.0" stay different values.
func valuesEqual(desired, live any) bool {
	if desiredTime, liveText, ok := timeAndText(desired, live); ok {
		return sameInstant(desiredTime, liveText)
	}
	if liveTime, desiredText, ok := timeAndText(live, desired); ok {
		return sameInstant(liveTime, desiredText)
	}
	if number, ok := numericText(desired); ok {
		if text, isText := textValue(live); isText {
			return number == text
		}
	}
	return normalizeValue(desired) == normalizeValue(live)
}

// numericText is the text a numeric column hands back for a declared number or
// boolean: the literal the renderer writes for it, with a boolean as 1 or 0.
func numericText(v any) (string, bool) {
	if flag, ok := v.(bool); ok {
		if flag {
			return "1", true
		}
		return "0", true
	}
	literal, ok, err := numericLiteral(v)
	return literal, ok && err == nil
}

// timeAndText reports the pair where one value is a time and the other is text.
func timeAndText(candidate, other any) (time.Time, string, bool) {
	moment, ok := candidate.(time.Time)
	if !ok {
		return time.Time{}, "", false
	}
	switch text := other.(type) {
	case string:
		return moment, text, true
	case []byte:
		return moment, string(text), true
	}
	return time.Time{}, "", false
}

// timeLayouts are the spellings a declaration writes a moment in. A value that
// parses in none of them is not a moment, and the comparison falls back to the
// text it is.
var timeLayouts = []string{
	time.RFC3339Nano,
	time.RFC3339,
	"2006-01-02 15:04:05.999999999-07:00",
	"2006-01-02 15:04:05.999999999",
	"2006-01-02 15:04:05",
	"2006-01-02",
}

func sameInstant(moment time.Time, text string) bool {
	parsed, ok := parseMoment(text)
	return ok && parsed.UTC().Equal(moment.UTC())
}

// parseMoment reads text as the moment a declaration names, in the first of
// timeLayouts it parses in. The comparison and the renderer both read a
// declared moment through it, so the text a row is compared as is the text it
// is written as.
func parseMoment(text string) (time.Time, bool) {
	trimmed := strings.TrimSpace(text)
	for _, layout := range timeLayouts {
		// A layout without a zone reads as UTC, which is the zone the readers
		// hand back for a column that carries none.
		parsed, err := time.Parse(layout, trimmed)
		if err == nil {
			return parsed, true
		}
	}
	return time.Time{}, false
}

// sortedKeys returns the map keys in ascending order.
func sortedKeys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}

// normalizeValue reduces a value to a comparable string form, prefixed with a
// one-byte type tag so distinct kinds can never collide: "N" for nil (a SQL
// NULL), "S" for a string or a []byte, and "V" for any other value via fmt's
// default verb. A []byte shares the string tag because a declaration writes a
// binary column's value as text while dbschema.ReadTableRows returns it as
// bytes; with a tag of its own, every such row would plan the same UPDATE on
// every run. The tag keeps a NULL distinct from an empty string, so a live
// NULL versus a desired "" is correctly reported as a change rather than
// silently matching. A time and the text naming it are paired before this is
// reached, and so are a number and the text naming it; see valuesEqual. The
// package documentation carries the remaining cross-dialect limitations (numeric
// scale, decimal precision) of the "V" form.
func normalizeValue(v any) string {
	switch value := v.(type) {
	case nil:
		return "N"
	case []byte:
		return "S" + string(value)
	case string:
		return "S" + value
	default:
		return "V" + fmt.Sprintf("%v", value)
	}
}

// A delete before inserts can break foreign keys. Refuse an overlapping
// rename while both rows are known and before either statement can run.
func (d *DataDiff) refuseKeyConflict(name string, columns []string, comparison columnComparison) error {
	if len(columns) == 0 || len(d.Inserts) == 0 || len(d.Deletes) == 0 {
		return nil
	}
	key := func(row Row) (string, bool) {
		for _, column := range columns {
			if row[column] == nil {
				return "", false
			}
		}
		value, err := keyString(columns, row, comparison)
		return value, err == nil
	}
	removed := make(map[string]Row, len(d.Deletes))
	for _, row := range d.Deletes {
		if value, ok := key(row); ok {
			removed[value] = row
		}
	}
	for _, row := range d.Inserts {
		value, ok := key(row)
		if old := removed[value]; ok && old != nil {
			return fmt.Errorf("datadiff: cannot insert row %s before deleting row %s on %s. Both use the same value for unique constraint %q (%s)", describeKey(d.Keys, row), describeKey(d.Keys, old), d.Table, name, strings.Join(columns, ", "))
		}
	}
	return nil
}
