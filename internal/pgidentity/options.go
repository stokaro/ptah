// Package pgidentity compares the sequence options of a PostgreSQL identity
// column and writes SET clauses for a sequence that already exists.
package pgidentity

import (
	"fmt"
	"strconv"
	"strings"
)

// Options lists only values PostgreSQL accepts in ALTER COLUMN SET.
// Empty bounds select the type's defaults in the direction of the increment.
type Options struct {
	start, increment, min, max, cache string
	cycle                             bool
}

// Parse reads the full option list or the separate start and increment
// supplied by a source that does not carry a list.
func Parse(options, start, increment string) (Options, error) {
	if strings.TrimSpace(options) == "" {
		if start != "" {
			options = "START WITH " + start
		}
		if increment != "" {
			options += " INCREMENT BY " + increment
		}
	}
	var o Options
	o.increment = "1"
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
	if o.start == "" {
		o.start = "1"
		if strings.HasPrefix(o.increment, "-") {
			o.start = "-1"
			if o.max != "" {
				o.start = o.max
			}
		} else if o.min != "" {
			o.start = o.min
		}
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
	return []string{"START WITH " + o.start, "INCREMENT BY " + o.increment, minimum, maximum, "CACHE " + o.cache, cycle}
}

// Changes returns the SET clauses that change held into desired. START
// changes the default for a future RESTART without moving the live counter.
func (o Options) Changes(held Options) []string {
	var changes []string
	before := held.clauses()
	for i, clause := range o.clauses() {
		if before[i] != clause {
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
		o.increment = value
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
