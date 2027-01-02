// Package oracleidentity reads the sequence options of an Oracle identity
// column, from a declaration's option list and from the catalog, compares the
// two, and writes the options a MODIFY changes.
package oracleidentity

import (
	"cmp"
	"fmt"
	"math/big"
	"strings"
)

// The bounds and the cache Oracle gives a sequence declared with none,
// measured on Oracle Free 23.26: an ascending one counts from 1 up, and a
// descending one from -1 down, whatever the type of its column.
const (
	ascendingMax  = "9999999999999999999999999999"
	descendingMin = "-999999999999999999999999999"
	defaultCache  = "20"
)

// flag is an option that is on or off: the words a declaration writes for
// each, and the name the catalog reports it under.
type flag struct{ on, off, catalog string }

var flags = [...]flag{
	{on: "CYCLE", off: "NOCYCLE", catalog: "CYCLE_FLAG"},
	{on: "ORDER", off: "NOORDER", catalog: "ORDER_FLAG"},
	{on: "KEEP", off: "NOKEEP", catalog: "KEEP_VALUE"},
	{on: "SCALE", off: "NOSCALE", catalog: "SCALE_FLAG"},
	{on: "EXTEND", off: "NOEXTEND", catalog: "EXTEND_FLAG"},
	{on: "SESSION", off: "GLOBAL", catalog: "SESSION_FLAG"},
}

// Options is the sequence behind an identity column. An empty bound or start
// is the one Oracle gives in the direction of the increment.
type Options struct {
	start, increment, min, max, cache string
	set                               [len(flags)]bool
}

// Parse reads the option list of a declaration, or the start and the
// increment of a source that carries no list. An option it does not know is
// an error.
func Parse(options, start, increment string) (Options, error) {
	parsed := Options{increment: "1", cache: defaultCache}
	if strings.TrimSpace(options) == "" {
		if start = strings.TrimSpace(start); start != "" {
			options = "START WITH " + start
		}
		if increment = strings.TrimSpace(increment); increment != "" {
			options += " INCREMENT BY " + increment
		}
	}
	tokens := strings.Fields(strings.ToUpper(options))
	for len(tokens) > 0 {
		rest, err := parsed.read(tokens)
		if err != nil {
			return Options{}, err
		}
		tokens = rest
	}
	return parsed.normalized(), nil
}

// FromCatalog reads ALL_TAB_IDENTITY_COLS.IDENTITY_OPTIONS, such as
//
//	START WITH: 5, INCREMENT BY: 2, MAX_VALUE: 9999999999999999999999999999, MIN_VALUE: 1, CYCLE_FLAG: N, CACHE_SIZE: 30, ...
//
// A name it does not know is left out, since a later release may report more.
func FromCatalog(text string) (Options, error) {
	parsed := Options{increment: "1", cache: defaultCache}
	for entry := range strings.SplitSeq(text, ",") {
		name, value, found := strings.Cut(entry, ":")
		if !found {
			return Options{}, fmt.Errorf("unreadable Oracle identity option %q", strings.TrimSpace(entry))
		}
		name, value = strings.TrimSpace(name), strings.TrimSpace(value)
		for i := range flags {
			if flags[i].catalog == name {
				parsed.set[i] = value == "Y"
			}
		}
		target := parsed.number(name)
		if target == nil {
			continue
		}
		number, err := canonical(value)
		if err != nil {
			return Options{}, fmt.Errorf("oracle identity option %s: %w", name, err)
		}
		*target = number
	}
	return parsed.normalized(), nil
}

// number is the option the catalog, or a declaration, names name.
func (o *Options) number(name string) *string {
	switch name {
	case "START WITH":
		return &o.start
	case "INCREMENT BY":
		return &o.increment
	case "MAX_VALUE", "MAXVALUE":
		return &o.max
	case "MIN_VALUE", "MINVALUE":
		return &o.min
	case "CACHE_SIZE", "CACHE":
		return &o.cache
	default:
		return nil
	}
}

// read takes one option off the front of tokens.
func (o *Options) read(tokens []string) ([]string, error) {
	word, rest := tokens[0], tokens[1:]
	switch word {
	case "NOMAXVALUE":
		o.max = ""
		return rest, nil
	case "NOMINVALUE":
		o.min = ""
		return rest, nil
	case "NOCACHE":
		o.cache = "0"
		return rest, nil
	case "START", "INCREMENT":
		if len(rest) > 0 && (rest[0] == "WITH" || rest[0] == "BY") {
			word, rest = word+" "+rest[0], rest[1:]
		}
		// A start the values of the column decide is no number to compare.
		if word == "START WITH" && len(rest) > 1 && rest[0] == "LIMIT" && rest[1] == "VALUE" {
			return rest[2:], nil
		}
	}
	for i := range flags {
		switch word {
		case flags[i].on:
			o.set[i] = true
			return rest, nil
		case flags[i].off:
			o.set[i] = false
			return rest, nil
		}
	}
	target := o.number(word)
	if target == nil || len(rest) == 0 {
		return nil, fmt.Errorf("unsupported Oracle identity option %q", word)
	}
	number, err := canonical(rest[0])
	if err != nil {
		return nil, fmt.Errorf("oracle identity option %s: %w", word, err)
	}
	*target = number
	return rest[1:], nil
}

// canonical spells a number without the sign and the zeros that do not change
// it. The bounds are wider than an int64.
func canonical(text string) (string, error) {
	number, ok := new(big.Int).SetString(strings.TrimPrefix(text, "+"), 10)
	if !ok {
		return "", fmt.Errorf("%q is not an integer", text)
	}
	return number.String(), nil
}

func (o Options) descending() bool { return strings.HasPrefix(o.increment, "-") }

// defaultBounds is the bounds Oracle gives a sequence of o's direction.
func (o Options) defaultBounds() (minimum, maximum string) {
	if o.descending() {
		return descendingMin, "-1"
	}
	return "1", ascendingMax
}

// normalized is o with each bound, and the start, Oracle would give it
// anyway left empty.
func (o Options) normalized() Options {
	minimum, maximum := o.defaultBounds()
	if o.min == minimum {
		o.min = ""
	}
	if o.max == maximum {
		o.max = ""
	}
	first := cmp.Or(o.min, minimum)
	if o.descending() {
		first = cmp.Or(o.max, maximum)
	}
	if o.start == first {
		o.start = ""
	}
	return o
}

// Start and Increment are the two options a source names apart from the list,
// each empty where it is the one Oracle gives.
func (o Options) Start() string { return o.start }

// Increment is the step of the sequence, empty for 1.
func (o Options) Increment() string {
	if o.increment == "1" {
		return ""
	}
	return o.increment
}

// List spells the options a CREATE TABLE has to name for the sequence o
// describes, and nothing where START WITH and INCREMENT BY say all of it.
func (o Options) List() string {
	var clauses []string
	if o.start != "" {
		clauses = append(clauses, "START WITH "+o.start)
	}
	if o.Increment() != "" {
		clauses = append(clauses, "INCREMENT BY "+o.increment)
	}
	named := len(clauses)
	if o.min != "" {
		clauses = append(clauses, "MINVALUE "+o.min)
	}
	if o.max != "" {
		clauses = append(clauses, "MAXVALUE "+o.max)
	}
	if o.cache != defaultCache {
		clauses = append(clauses, cacheClause(o.cache))
	}
	for i := range flags {
		if o.set[i] {
			clauses = append(clauses, flags[i].on)
		}
	}
	if len(clauses) == named {
		return ""
	}
	return strings.Join(clauses, " ")
}

// Changes spells the options a MODIFY names to change held into o, and nothing
// where the two agree. An option a MODIFY leaves out stays as the column holds
// it. The start is not among them: given to an existing identity it restarts
// the counter, and the next insert fails with ORA-00001 where a row holds the
// value.
func (o Options) Changes(held Options) string {
	// A new direction leaves the old direction's bounds in place, so both are
	// named, the ones Oracle would choose included.
	turned := o.descending() != held.descending()
	var clauses []string
	if o.increment != held.increment {
		clauses = append(clauses, "INCREMENT BY "+o.increment)
	}
	if o.min != held.min || turned {
		clauses = append(clauses, bound("MINVALUE", o.min))
	}
	if o.max != held.max || turned {
		clauses = append(clauses, bound("MAXVALUE", o.max))
	}
	if o.cache != held.cache {
		clauses = append(clauses, cacheClause(o.cache))
	}
	for i := range flags {
		switch {
		case o.set[i] == held.set[i]:
		case o.set[i]:
			clauses = append(clauses, flags[i].on)
		default:
			clauses = append(clauses, flags[i].off)
		}
	}
	return strings.Join(clauses, " ")
}

func bound(word, value string) string {
	if value == "" {
		return "NO" + word
	}
	return word + " " + value
}

func cacheClause(size string) string {
	if size == "0" {
		return "NOCACHE"
	}
	return "CACHE " + size
}

// HoldsCounterOf reports whether the bounds of o leave room for a counter that
// counted within the bounds the column holds. heldChanges is the held side of a
// change, which [Options.Changes] spells with o and the held options the other way
// round: the options it leaves out are o's.
//
// Oracle keeps the counter at a MODIFY and refuses a bound that leaves it outside.
// Measured on Oracle Free 23.26, INCREMENT BY -1 NOMINVALUE NOMAXVALUE over a column
// that has counted from 1 up answers ORA-04009, and INCREMENT BY 1 over one that
// has counted from -1 down ORA-04007. Only a START WITH in the same statement moves
// the counter, to a value the declaration did not ask for.
func (o Options) HoldsCounterOf(heldChanges string) (bool, error) {
	held := o
	tokens := strings.Fields(strings.ToUpper(heldChanges))
	for len(tokens) > 0 {
		rest, err := held.read(tokens)
		if err != nil {
			return false, err
		}
		tokens = rest
	}
	minimum, maximum := o.bounds()
	heldMinimum, heldMaximum := held.bounds()
	return minimum.Cmp(heldMaximum) <= 0 && heldMinimum.Cmp(maximum) <= 0, nil
}

// bounds is the lowest and the highest value of the sequence.
func (o Options) bounds() (minimum, maximum *big.Int) {
	lowest, highest := o.defaultBounds()
	// Every number of an Options is canonical, and the defaults are numbers.
	minimum, _ = new(big.Int).SetString(cmp.Or(o.min, lowest), 10)
	maximum, _ = new(big.Int).SetString(cmp.Or(o.max, highest), 10)
	return minimum, maximum
}
