package tsschema

import (
	"fmt"
	"math"
	"regexp"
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
	// ChunkInterval is the width of one chunk, written as a positive integer
	// for integer columns or a PostgreSQL interval such as "7 days" for time columns. Empty requests TimescaleDB's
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
	// server's own spelling. An integer range reports its numeric width.
	// A hash dimension has no chunk width.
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
	sameInterval := strings.TrimSpace(declared.ChunkInterval) == "" || sameChunkInterval(declared.ChunkInterval, observed.ChunkInterval, observed.ColumnType)
	return sameColumn && sameInterval
}

// IntegerDimension reports whether a range dimension counts integer units.
// Temporal dimensions instead accept PostgreSQL interval literals, including
// a bare count of seconds.
func IntegerDimension(columnType string) bool {
	switch strings.TrimPrefix(strings.ToLower(strings.TrimSpace(columnType)), "pg_catalog.") {
	case "int", "int2", "int4", "int8", "integer", "bigint", "smallint", "serial", "smallserial", "bigserial":
		return true
	default:
		return false
	}
}

// sameChunkInterval reports whether two spellings name the same interval. Each
// is read into microseconds the way TimescaleDB counts a chunk: a month is 30
// days, a year is 360 days, and a day is 24 hours. A spelling that is not an
// interval this reader recognizes falls back to comparing its text without
// letter case, which refuses a real difference instead of accepting one it
// cannot read.
func sameChunkInterval(declared, observed, columnType string) bool {
	if IntegerDimension(columnType) {
		left, lerr := strconv.ParseUint(strings.TrimSpace(declared), 10, 63)
		right, rerr := strconv.ParseUint(strings.TrimSpace(observed), 10, 63)
		return lerr == nil && rerr == nil && left == right
	}
	left, leftErr := parseChunkInterval(declared)
	right, rightErr := parseChunkInterval(observed)
	if leftErr != nil || rightErr != nil {
		return strings.EqualFold(strings.TrimSpace(declared), strings.TrimSpace(observed))
	}
	return left == right
}

const (
	microsPerSecond = 1_000_000
	microsPerMinute = 60 * microsPerSecond
	microsPerHour   = 60 * microsPerMinute
	microsPerDay    = 24 * microsPerHour
	microsPerMonth  = 30 * microsPerDay
	microsPerYear   = 12 * microsPerMonth
)

// intervalUnits maps the lower-case names PostgreSQL accepts to the length of
// one unit in microseconds. A plural is found by dropping a trailing `s`, so
// `hours` and `mons` need no entry.
var intervalUnits = map[string]int64{
	"microsecond": 1, "usec": 1, "us": 1,
	"millisecond": 1000, "msec": 1000, "ms": 1000,
	"second": microsPerSecond, "sec": microsPerSecond, "s": microsPerSecond,
	"minute": microsPerMinute, "min": microsPerMinute, "m": microsPerMinute,
	"hour": microsPerHour, "hr": microsPerHour, "h": microsPerHour,
	"day": microsPerDay, "d": microsPerDay,
	"week": 7 * microsPerDay, "w": 7 * microsPerDay,
	"month": microsPerMonth, "mon": microsPerMonth,
	"year": microsPerYear, "yr": microsPerYear, "y": microsPerYear,
	"decade": 10 * microsPerYear, "dec": 10 * microsPerYear,
	"century": 100 * microsPerYear, "cent": 100 * microsPerYear, "c": 100 * microsPerYear,
	"millennium": 1000 * microsPerYear, "mil": 1000 * microsPerYear,
}

// amountAndUnit splits a field written without a space, such as `1h` or `7d`.
var amountAndUnit = regexp.MustCompile(`^([+-]?[0-9]*\.?[0-9]+)([A-Za-z]+)$`)

// parseChunkInterval reads an interval in either of PostgreSQL's forms: the
// input form (`1 hour`, `90 minutes`, `1h`, `1 year 2 mons`) and the output
// form (`01:30:00`, `1 day 12:00:00`, `-1 days +01:00:00`), and returns its
// length in microseconds. It refuses what it does not model: an empty text, an
// unknown unit, an ISO 8601 duration, and `ago`.
func parseChunkInterval(text string) (int64, error) {
	if seconds, err := strconv.ParseInt(strings.TrimSpace(text), 10, 64); err == nil && seconds <= math.MaxInt64/microsPerSecond && seconds >= math.MinInt64/microsPerSecond {
		return seconds * microsPerSecond, nil
	}
	var fields []string
	for field := range strings.FieldsSeq(strings.TrimPrefix(strings.TrimSpace(text), "@")) {
		if parts := amountAndUnit.FindStringSubmatch(field); parts != nil {
			fields = append(fields, parts[1], parts[2])
			continue
		}
		fields = append(fields, field)
	}
	if len(fields) == 0 {
		return 0, fmt.Errorf("%w: an empty interval", schemaext.ErrInvalidValue)
	}
	var total int64
	for i := 0; i < len(fields); i++ {
		if strings.Contains(fields[i], ":") {
			micros, err := parseClockTime(fields[i])
			if err != nil {
				return 0, err
			}
			total += micros
			continue
		}
		if i+1 == len(fields) {
			return 0, fmt.Errorf("%w: interval %q has an amount without a unit", schemaext.ErrInvalidValue, text)
		}
		amount, err := strconv.ParseFloat(fields[i], 64)
		if err != nil || math.IsNaN(amount) || math.IsInf(amount, 0) {
			return 0, fmt.Errorf("%w: interval %q has an amount %q that is not a number", schemaext.ErrInvalidValue, text, fields[i])
		}
		unit, ok := intervalUnitNamed(fields[i+1])
		if !ok {
			return 0, fmt.Errorf("%w: interval %q has an unknown unit %q", schemaext.ErrInvalidValue, text, fields[i+1])
		}
		i++
		total += int64(math.Round(amount * float64(unit)))
	}
	return total, nil
}

// intervalUnitNamed finds a unit by its lower-case name or, failing that, by
// the name without a trailing `s`.
func intervalUnitNamed(word string) (int64, bool) {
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
