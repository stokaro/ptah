// Package pgidentity compares the sequence options of a PostgreSQL identity
// column and writes SET clauses for a sequence that already exists.
package pgidentity

import (
	"cmp"
	"fmt"
	"math"
	"strconv"
	"strings"

	"ptah.run/internal/pgname"
)

// Options lists only values PostgreSQL accepts in ALTER COLUMN SET.
// Empty bounds select the type's defaults in the direction of the increment.
type Options struct {
	start, min, max, cache string
	increment              int64
	cycle                  bool
}

// Parse reads the full option list or the separate start and increment
// supplied by a source that does not carry a list.
func Parse(columnType, options, start, increment string) (Options, error) {
	if strings.TrimSpace(options) == "" {
		if start != "" {
			options = "START WITH " + start
		}
		if increment != "" {
			options += " INCREMENT BY " + increment
		}
	}
	name, options, named := pgname.SplitIdentitySequence(options)
	if named && name == "" {
		return Options{}, fmt.Errorf("invalid SEQUENCE NAME in identity options")
	}
	var o Options
	o.increment = 1
	o.cache = "1"
	tokens := strings.Fields(strings.ToUpper(options))
	for len(tokens) > 0 {
		keyword := tokens[0]
		tokens = tokens[1:]
		if keyword == "NO" && len(tokens) > 0 {
			keyword += " " + tokens[0]
			tokens = tokens[1:]
		}
		switch keyword {
		case "CYCLE", "NO CYCLE":
			o.cycle = keyword == "CYCLE"
			continue
		case "NO MINVALUE":
			o.min = ""
			continue
		case "NO MAXVALUE":
			o.max = ""
			continue
		}
		var err error
		tokens, err = o.numericOption(keyword, tokens)
		if err != nil {
			return Options{}, err
		}
	}
	minimum, maximum := DefaultBounds(columnType, o.increment)
	defaultMin, defaultMax := strconv.FormatInt(minimum, 10), strconv.FormatInt(maximum, 10)
	if o.start == "" {
		o.start = DefaultStart(o.increment, cmp.Or(o.min, defaultMin), cmp.Or(o.max, defaultMax))
	}
	if o.min == defaultMin {
		o.min = ""
	}
	if o.max == defaultMax {
		o.max = ""
	}
	return o, nil
}

// String spells every option, including the defaults that clear an old value.
func (o Options) String() string {
	return strings.Join(o.clauses(), " ")
}

func (o Options) clauses() []string {
	minimum, maximum, cycle := "NO MINVALUE", "NO MAXVALUE", "NO CYCLE"
	if o.min != "" {
		minimum = "MINVALUE " + o.min
	}
	if o.max != "" {
		maximum = "MAXVALUE " + o.max
	}
	if o.cycle {
		cycle = "CYCLE"
	}
	return []string{"START WITH " + o.start, "INCREMENT BY " + strconv.FormatInt(o.increment, 10), minimum, maximum, "CACHE " + o.cache, cycle}
}

// Changes returns the SET clauses that change held into desired. START
// changes the default for a future RESTART without moving the live counter.
func (o Options) Changes(held Options) []string {
	var changes []string
	before := held.clauses()
	for i, clause := range o.clauses() {
		// An explicit change of direction also changes both implicit bounds.
		resetBound := (i == 2 || i == 3) && (o.increment < 0) != (held.increment < 0)
		if before[i] != clause || resetBound {
			changes = append(changes, "SET "+clause)
		}
	}
	return changes
}

func (o *Options) numericOption(keyword string, tokens []string) ([]string, error) {
	if len(tokens) > 0 && (keyword == "START" && tokens[0] == "WITH" || keyword == "INCREMENT" && tokens[0] == "BY") {
		tokens = tokens[1:]
	}
	if len(tokens) == 0 {
		return nil, fmt.Errorf("missing value for identity sequence option %q", keyword)
	}
	n, err := strconv.ParseInt(tokens[0], 10, 64)
	if err != nil {
		return nil, fmt.Errorf("unsupported identity sequence option %q: %w", keyword, err)
	}
	value := strconv.FormatInt(n, 10)
	tokens = tokens[1:]
	switch keyword {
	case "START":
		o.start = value
	case "INCREMENT":
		o.increment = n
	case "MINVALUE":
		o.min = value
	case "MAXVALUE":
		o.max = value
	case "CACHE":
		o.cache = value
	default:
		return nil, fmt.Errorf("unsupported identity sequence option %q", keyword)
	}
	return tokens, nil
}

// DefaultBounds gives the catalog limits of an identity sequence. Both
// the reader and comparison omit explicit bounds that equal those limits.
func DefaultBounds(columnType string, increment int64) (minimum, maximum int64) {
	minimum, maximum = math.MinInt64, math.MaxInt64
	switch strings.TrimPrefix(strings.ToLower(strings.TrimSpace(columnType)), "pg_catalog.") {
	case "smallint", "int2":
		minimum, maximum = math.MinInt16, math.MaxInt16
	case "integer", "int", "int4":
		minimum, maximum = math.MinInt32, math.MaxInt32
	}
	if increment < 0 {
		return minimum, -1
	}
	return 1, maximum
}

// DefaultStart selects the bound used when START WITH is absent. The
// reader has catalog integers and the comparator has normalized SQL values.
// Both need the same rule to tell when the reader can omit the start.
func DefaultStart[T int64 | string](increment int64, minimum, maximum T) T {
	if increment < 0 {
		return maximum
	}
	return minimum
}
