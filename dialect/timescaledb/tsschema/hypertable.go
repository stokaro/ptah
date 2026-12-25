package tsschema

import (
	"fmt"
	"math"
	"strconv"
	"strings"

	"ptah.run/core/objectidentity"
	"ptah.run/core/schemaext"
)

// DesiredHypertable declares that its table is a TimescaleDB hypertable
// partitioned by range on one column.
//
// It is a facet of the table rather than an object of its own: the declaration
// is about a table, and a target without the extension has the same table
// without it rather than a different table. Nothing outside TimescaleDB's own
// catalog can see one. Measured on 2.29.2 / PostgreSQL 17.11 after
// `create_hypertable('conditions', by_range('time'))`, `pg_class.relkind`
// answers `r`, `pg_depend` reports no extension ownership, and the index the
// call created carries `deptype 'a'` (stokaro/ptah#1026).
//
// One range dimension. A second is a separate call -- `add_dimension` with
// `by_hash` -- and a separate concept that no declaration carries.
type DesiredHypertable struct {
	// Column is the range dimension: the column chunks are cut on.
	Column string `json:"column"`
	// ChunkInterval is the width of one chunk, written as a PostgreSQL interval
	// -- `7 days`, `1 hour`, `01:30:00`, `1 month`. Empty requests TimescaleDB's
	// own default, which is 7 days for a timestamptz column, and is never
	// compared against the interval a server reports.
	//
	// It stays a string because the server's spelling is what
	// `timescaledb_information.dimensions` reports back. A comparison reads both
	// spellings as the same interval (see [SamePartitioning]), so `1 hour` and
	// the server's `01:00:00` agree.
	ChunkInterval string `json:"chunk_interval,omitempty"`
	// IfNotExists renders `if_not_exists => TRUE`, which turns the server's
	// `table "x" is already a hypertable` error into a skipped notice.
	IfNotExists bool `json:"if_not_exists,omitempty"`
	// Comment is written before the call. It is source documentation, not a
	// catalog property, and never takes part in a comparison.
	Comment string `json:"comment,omitempty"`
}

// ObservedHypertable is a hypertable as the extension's catalog reports it:
// its first dimension, and how many dimensions it has in all.
type ObservedHypertable struct {
	// Column is the column the hypertable partitions on first. A read that
	// finds no dimension for a hypertable records that as a coverage limit
	// rather than an observation, because a declaration cannot carry it.
	Column string `json:"column"`
	// ColumnType is that column's type as the catalog spells it.
	ColumnType string `json:"column_type,omitempty"`
	// ChunkInterval is the width of one chunk on the first dimension, in the
	// server's own spelling. It is empty for a dimension the catalog reports no
	// time interval for, which is every hash dimension and an integer range one.
	ChunkInterval string `json:"chunk_interval,omitempty"`
	// Dimensions counts the partitioning dimensions. A declaration carries one,
	// so a hypertable with more is described with its first only.
	Dimensions int `json:"dimensions"`
}

// Kind returns the hypertable model identity.
func (*DesiredHypertable) Kind() schemaext.Kind { return HypertableKind }

// Kind returns the hypertable model identity.
func (*ObservedHypertable) Kind() schemaext.Kind { return HypertableKind }

// Requires names the timescaledb extension, which a hypertable cannot exist
// without; see [schemaext.Requirer].
func (*DesiredHypertable) Requires() ([]objectidentity.ID, error) { return requiresExtension(), nil }

// Clone returns an independent declaration. A nil receiver remains typed nil.
func (v *DesiredHypertable) Clone() schemaext.Value {
	if v == nil {
		return (*DesiredHypertable)(nil)
	}
	return new(*v)
}

// Clone returns an independent observation. A nil receiver remains typed nil.
func (v *ObservedHypertable) Clone() schemaext.Value {
	if v == nil {
		return (*ObservedHypertable)(nil)
	}
	return new(*v)
}

// Equal compares declarations field by field, without resolving defaults.
func (v *DesiredHypertable) Equal(other schemaext.Value) bool {
	right, ok := other.(*DesiredHypertable)
	if !ok || v == nil || right == nil {
		return ok && v == nil && right == nil
	}
	return *v == *right
}

// Equal compares observations field by field.
func (v *ObservedHypertable) Equal(other schemaext.Value) bool {
	right, ok := other.(*ObservedHypertable)
	if !ok || v == nil || right == nil {
		return ok && v == nil && right == nil
	}
	return *v == *right
}

// Desired declares the observed first dimension and its chunk interval. A
// further dimension has no declaration and is not carried; the read surfaces
// name such a table instead.
func (v *ObservedHypertable) Desired() (*DesiredHypertable, error) {
	if err := ValidateObservedHypertable(v); err != nil {
		return nil, err
	}
	return &DesiredHypertable{Column: v.Column, ChunkInterval: v.ChunkInterval}, nil
}

// Observed predicts the hypertable a declaration creates: one dimension, and
// the declared interval. An omitted interval predicts an unreported one, which
// is what a comparison treats as unknown rather than as a difference.
func (v *DesiredHypertable) Observed() (*ObservedHypertable, error) {
	if err := ValidateDesiredHypertable(v); err != nil {
		return nil, err
	}
	return &ObservedHypertable{Column: v.Column, ChunkInterval: v.ChunkInterval, Dimensions: 1}, nil
}

// SamePartitioning reports whether a declaration asks for the partitioning
// the observation describes.
//
// The column is compared without letter case, the way PostgreSQL folds an
// unquoted column name. The interval is compared as an interval, not as text:
// `1 hour`, `01:00:00` and `60 minutes` are one interval, and so are `1 week`
// and `7 days`. An empty declared interval always matches: it takes
// TimescaleDB's own default, and comparing it against the interval the catalog
// reports would plan a change on every run for a declaration that asked for
// whatever the server chose.
func SamePartitioning(declared *DesiredHypertable, observed *ObservedHypertable) bool {
	sameColumn := strings.EqualFold(strings.TrimSpace(declared.Column), strings.TrimSpace(observed.Column))
	sameInterval := strings.TrimSpace(declared.ChunkInterval) == "" || sameChunkInterval(declared.ChunkInterval, observed.ChunkInterval)
	return sameColumn && sameInterval
}

// sameChunkInterval reports whether two spellings name the same interval. Each
// is read into PostgreSQL's own components, months and clock time, so calendar
// months stay apart from days. A spelling that is not an interval this reader
// recognises falls back to comparing its text without letter case, which
// refuses a real difference instead of accepting one it cannot read.
func sameChunkInterval(declared, observed string) bool {
	left, leftErr := parseChunkInterval(declared)
	right, rightErr := parseChunkInterval(observed)
	if leftErr != nil || rightErr != nil {
		return strings.EqualFold(strings.TrimSpace(declared), strings.TrimSpace(observed))
	}
	return left == right
}

// chunkInterval is an interval in PostgreSQL's two non-comparable parts: a
// count of months, and a span of clock time in microseconds. A day is 24 hours
// here, which is how TimescaleDB counts a chunk.
type chunkInterval struct {
	months int64
	micros int64
}

const (
	microsPerSecond = 1_000_000
	microsPerMinute = 60 * microsPerSecond
	microsPerHour   = 60 * microsPerMinute
	microsPerDay    = 24 * microsPerHour
)

// intervalUnit is the size of one unit: whole months for a calendar unit, or
// microseconds for a clock unit.
type intervalUnit struct {
	months int64
	micros int64
}

// intervalUnits maps the lower-case names PostgreSQL accepts. A plural is
// found by dropping a trailing `s`, so `hours` and `mons` need no entry.
var intervalUnits = map[string]intervalUnit{
	"microsecond": {micros: 1}, "usec": {micros: 1}, "us": {micros: 1},
	"millisecond": {micros: 1000}, "msec": {micros: 1000}, "ms": {micros: 1000},
	"second": {micros: microsPerSecond}, "sec": {micros: microsPerSecond}, "s": {micros: microsPerSecond},
	"minute": {micros: microsPerMinute}, "min": {micros: microsPerMinute}, "m": {micros: microsPerMinute},
	"hour": {micros: microsPerHour}, "hr": {micros: microsPerHour}, "h": {micros: microsPerHour},
	"day": {micros: microsPerDay}, "d": {micros: microsPerDay},
	"week": {micros: 7 * microsPerDay}, "w": {micros: 7 * microsPerDay},
	"month": {months: 1}, "mon": {months: 1},
	"year": {months: 12}, "yr": {months: 12}, "y": {months: 12},
	"decade": {months: 120}, "dec": {months: 120},
	"century": {months: 1200}, "cent": {months: 1200}, "c": {months: 1200},
	"millennium": {months: 12000}, "mil": {months: 12000},
}

// parseChunkInterval reads an interval in either of PostgreSQL's forms: the
// input form (`1 hour`, `90 minutes`, `1 year 2 mons`) and the output form
// (`01:30:00`, `1 day 12:00:00`, `-1 days +01:00:00`). It refuses what it does
// not model: an empty text, an unknown unit, a fraction of a calendar unit, and
// `ago`.
func parseChunkInterval(text string) (chunkInterval, error) {
	fields := strings.Fields(strings.TrimPrefix(strings.TrimSpace(text), "@"))
	if len(fields) == 0 {
		return chunkInterval{}, fmt.Errorf("%w: an empty interval", schemaext.ErrInvalidValue)
	}
	var value chunkInterval
	for i := 0; i < len(fields); i++ {
		if strings.Contains(fields[i], ":") {
			micros, err := parseClockTime(fields[i])
			if err != nil {
				return chunkInterval{}, err
			}
			value.micros += micros
			continue
		}
		if i+1 == len(fields) {
			return chunkInterval{}, fmt.Errorf("%w: interval %q has an amount without a unit", schemaext.ErrInvalidValue, text)
		}
		amount, err := strconv.ParseFloat(fields[i], 64)
		if err != nil || math.IsNaN(amount) || math.IsInf(amount, 0) {
			return chunkInterval{}, fmt.Errorf("%w: interval %q has an amount %q that is not a number", schemaext.ErrInvalidValue, text, fields[i])
		}
		unit, ok := intervalUnitNamed(fields[i+1])
		if !ok {
			return chunkInterval{}, fmt.Errorf("%w: interval %q has an unknown unit %q", schemaext.ErrInvalidValue, text, fields[i+1])
		}
		i++
		if unit.months != 0 {
			if amount != math.Trunc(amount) {
				return chunkInterval{}, fmt.Errorf("%w: interval %q has a fraction of a calendar unit", schemaext.ErrInvalidValue, text)
			}
			value.months += int64(amount) * unit.months
			continue
		}
		value.micros += int64(math.Round(amount * float64(unit.micros)))
	}
	return value, nil
}

// intervalUnitNamed finds a unit by its lower-case name or, failing that, by
// the name without a trailing `s`.
func intervalUnitNamed(word string) (intervalUnit, bool) {
	name := strings.ToLower(word)
	if unit, ok := intervalUnits[name]; ok {
		return unit, true
	}
	unit, ok := intervalUnits[strings.TrimSuffix(name, "s")]
	return unit, ok
}

// parseClockTime reads a `[-+]hh:mm[:ss[.ffffff]]` token into microseconds.
// The hours may exceed 23, as PostgreSQL writes `100:00:00`.
func parseClockTime(field string) (int64, error) {
	sign := int64(1)
	switch {
	case strings.HasPrefix(field, "-"):
		sign, field = -1, field[1:]
	case strings.HasPrefix(field, "+"):
		field = field[1:]
	}
	parts := strings.Split(field, ":")
	if len(parts) < 2 || len(parts) > 3 {
		return 0, fmt.Errorf("%w: clock time %q is not hh:mm or hh:mm:ss", schemaext.ErrInvalidValue, field)
	}
	hours, errHours := strconv.ParseInt(parts[0], 10, 64)
	minutes, errMinutes := strconv.ParseInt(parts[1], 10, 64)
	if errHours != nil || errMinutes != nil || hours < 0 || minutes < 0 {
		return 0, fmt.Errorf("%w: clock time %q has a part that is not a count", schemaext.ErrInvalidValue, field)
	}
	var seconds float64
	if len(parts) == 3 {
		value, err := strconv.ParseFloat(parts[2], 64)
		if err != nil || math.IsNaN(value) || math.IsInf(value, 0) || !startsWithDigit(parts[2]) {
			return 0, fmt.Errorf("%w: clock time %q has seconds that are not a count", schemaext.ErrInvalidValue, field)
		}
		seconds = value
	}
	micros := hours*microsPerHour + minutes*microsPerMinute + int64(math.Round(seconds*microsPerSecond))
	return sign * micros, nil
}

// startsWithDigit reports whether text begins with an ASCII digit, which
// excludes the signs and the spellings strconv accepts beyond a count.
func startsWithDigit(text string) bool {
	return text != "" && text[0] >= '0' && text[0] <= '9'
}

// ValidateDesiredHypertable checks representation invariants without claiming
// target support: a nil declaration and an empty column are invalid.
func ValidateDesiredHypertable(v *DesiredHypertable) error {
	if v == nil {
		return modelError(HypertableKind, schemaext.Desired, fmt.Errorf("%w: nil hypertable declaration", schemaext.ErrInvalidValue))
	}
	if strings.TrimSpace(v.Column) == "" {
		return modelError(HypertableKind, schemaext.Desired, fmt.Errorf("%w: a hypertable requires a column to partition on", schemaext.ErrInvalidValue))
	}
	if err := validTexts("column", v.Column, "chunk interval", v.ChunkInterval, "comment", v.Comment); err != nil {
		return modelError(HypertableKind, schemaext.Desired, err)
	}
	return nil
}

// ValidateObservedHypertable checks that an observation names its first
// dimension, counts at least that one, and carries representable text.
func ValidateObservedHypertable(v *ObservedHypertable) error {
	if v == nil {
		return modelError(HypertableKind, schemaext.Observed, fmt.Errorf("%w: nil hypertable observation", schemaext.ErrInvalidValue))
	}
	if strings.TrimSpace(v.Column) == "" {
		return modelError(HypertableKind, schemaext.Observed, fmt.Errorf("%w: a hypertable observation requires its first dimension", schemaext.ErrInvalidValue))
	}
	if v.Dimensions < 1 {
		return modelError(HypertableKind, schemaext.Observed, fmt.Errorf("%w: a hypertable has at least one dimension", schemaext.ErrInvalidValue))
	}
	if err := validTexts("column", v.Column, "column type", v.ColumnType, "chunk interval", v.ChunkInterval); err != nil {
		return modelError(HypertableKind, schemaext.Observed, err)
	}
	return nil
}

// HypertableSubject is the identity of a table's hypertable settings in a
// plan's effects: the table's own identity under the hypertable kind, so a
// partitioning change and a change to the table's definition stay separate
// writers of separate subjects.
func HypertableSubject(table objectidentity.ID) objectidentity.ID {
	table.Kind = objectidentity.Kind(HypertableKind)
	return table
}

func modelError(kind schemaext.Kind, representation schemaext.Representation, err error) error {
	return &schemaext.InvalidModelError{Kind: kind, Representation: representation, Message: err.Error()}
}
