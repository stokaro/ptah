package pgname

import (
	"strconv"
	"strings"
)

// checkLabel is the label PostgreSQL ends the name of an unnamed CHECK with.
const checkLabel = "check"

// Check answers the name PostgreSQL gives an unnamed CHECK constraint on
// table, as AddRelationNewConstraints chooses it: `<table>_<column>_check`
// when expression references exactly one distinct column of the table, and
// `<table>_check` when it references none or more than one. The name is fitted
// into 63 bytes and numbered past the names taken answers true for, as
// [Constraint] does. Whether the CHECK was written on a column or on the table
// makes no difference.
//
// columns are the table's column names as the server stores them, and table is
// the bare relation name. expression is the condition as written; an unquoted
// name in it is folded to lower case, as the server folds it.
//
// Measured on PostgreSQL 18.6, `CREATE TABLE d (lo int CHECK (lo > 0), hi int,
// CHECK (lo < hi), CHECK (hi > 0))` names the three `d_lo_check`, `d_check`
// and `d_hi_check`; a column-level `CHECK (a IS NULL OR b IS NOT NULL)` on
// `e` is `e_check`; `CHECK (true)` on `f` is `f_check`.
//
// A reference is a name the table declares as a column. A string literal, a
// function name, a type name after `::` or in CAST, a collation, the field of
// EXTRACT and the words of AT TIME ZONE are not references, whatever they are
// spelled like. The table's own name where no column carries it is a
// whole-row reference, which the server counts as one more distinct
// reference.
func Check(table, expression string, columns []string, taken func(string) bool) string {
	var addition []string
	if column, ok := checkColumn(table, expression, columns); ok {
		addition = []string{column}
	}
	return Constraint(table, addition, checkLabel, taken)
}

// CockroachCheck answers the name CockroachDB gives an unnamed CHECK
// constraint: `check`, then `_<column>` for each reference expression makes to
// a column of the table, in the order they appear and once per reference, and
// a number from 1 on appended while taken answers true for the name. The name
// is not cut to any length, and whether the CHECK was written on a column or
// on the table makes no difference.
//
// Measured on v26.4.1 and v25.4.21 on a table `t2`: `CHECK (b > 0)` is
// `check_b`, the next three on b are `check_b1` to `check_b3`, `CHECK (t2.b >
// 5)` counts b too, `CHECK (d > b)` is `check_d_b`, `CHECK (a > 1 AND a > 2)`
// is `check_a_a`, `CHECK ("E" IS NULL OR e > 0)` is `check_E_e`, `CHECK (1 =
// 1)` is `check`, and a 62-character column gives a 68-character name.
//
// columns are the table's column names as the server stores them, and
// expression is the condition as written; a reference is read as [Check]
// reads one, with an unquoted name folded to lower case.
func CockroachCheck(table, expression string, columns []string, taken func(string) bool) string {
	reader := newCheckReader(table, expression, columns)
	reader.read()
	base := strings.Join(append([]string{checkLabel}, reader.order...), "_")
	name := base
	for pass := 1; taken != nil && taken(name); pass++ {
		name = base + strconv.Itoa(pass)
	}
	return name
}

// checkColumn answers the one column of table that expression references,
// and false when it references none, more than one, or the whole row.
func checkColumn(table, expression string, columns []string) (string, bool) {
	reader := newCheckReader(table, expression, columns)
	reader.read()
	if reader.wholeRow || len(reader.found) != 1 {
		return "", false
	}
	for column := range reader.found {
		return column, true
	}
	return "", false
}

// newCheckReader is the reader of expression, a CHECK on table whose column
// names are columns.
// CheckReadsAny reports whether a PostgreSQL CHECK expression reads any
// of the given columns. Selection and implicit names must agree on which
// identifiers denote columns, including around casts and function calls.
func CheckReadsAny(table, expression string, columns []string) bool {
	if len(columns) == 0 || expression == "" {
		return false
	}
	reader := newCheckReader(table, expression, columns)
	reader.read()
	return len(reader.found) > 0
}

func newCheckReader(table, expression string, columns []string) *checkReader {
	declared := make(map[string]bool, len(columns))
	for _, column := range columns {
		declared[column] = true
	}
	return &checkReader{
		tokens:   significantTokens(expression),
		table:    table,
		declared: declared,
		found:    make(map[string]bool),
	}
}

// checkReader walks the tokens of one CHECK expression and records the
// columns it references: once each in found, and every reference in order.
type checkReader struct {
	tokens   tokenList
	table    string
	declared map[string]bool
	found    map[string]bool
	order    []string
	wholeRow bool
}

func (r *checkReader) read() {
	for position := 0; position < len(r.tokens); {
		position = r.readAt(position)
	}
}

// readAt reads the construct that starts at position and returns the position
// after it.
func (r *checkReader) readAt(position int) int {
	if r.tokens.operatorAt(position, ":") && r.tokens.operatorAt(position+1, ":") {
		return r.skipTypeName(position + 2)
	}
	name, ok := r.tokens.nameAt(position)
	if !ok {
		return position + 1
	}
	if next, skipped := r.skipKeywordConstruct(position); skipped {
		return next
	}
	switch {
	case r.tokens.operatorAt(position+1, "=") && r.tokens.operatorAt(position+2, ">"),
		r.tokens.operatorAt(position+1, ":") && r.tokens.operatorAt(position+2, "="):
		// Named argument.
	case r.tokens.operatorAt(position-1, ".") && (r.tokens.operatorAt(position-2, ")") || r.tokens.operatorAt(position-2, "]")):
		// Field of a composite value.
	case r.tokens.operatorAt(position+1, "("):
		// A function call.
	case r.tokens.operatorAt(position+1, "."):
		// A qualifier: the column, if any, is the part after the dot. The
		// table's own name before `.*` is the whole row.
		if name == r.table && r.tokens.operatorAt(position+2, "*") {
			r.wholeRow = true
		}
	case r.tokens.stringLiteralAt(position + 1):
		// A typed literal, such as `date '2000-01-01'`.
		return r.skipWords(position+2, intervalFields)
	case r.declared[name]:
		r.found[name] = true
		r.order = append(r.order, name)
	case name == r.table && !r.tokens.operatorAt(position-1, "."):
		r.wholeRow = true
	}
	return position + 1
}

// skipKeywordConstruct steps over the keyword syntaxes whose words could be
// spelled like a column: a type name after AS in CAST, a collation name, the
// words of AT TIME ZONE and the field of EXTRACT. Measured on PostgreSQL 18.6
// with columns named `year` and `zone`, `extract(year from ts) > 2000` and
// `ts AT TIME ZONE 'UTC' > '2000-01-01'` each reference `ts` alone.
func (r *checkReader) skipKeywordConstruct(position int) (int, bool) {
	switch {
	case r.tokens.keywordAt(position, "is"):
		i := position + 1
		if r.tokens.keywordAt(i, "not") {
			i++
		}
		switch {
		case r.tokens.keywordAt(i, "json"):
			return r.skipWords(i+1, []string{"value", "object", "array", "scalar", "with", "without", "unique", "keys"}), true
		case r.tokens.keywordIn(i, []string{"nfc", "nfd", "nfkc", "nfkd", "normalized", "document"}):
			return r.skipWords(i+1, []string{"normalized"}), true
		default:
			return i, true
		}
	case r.tokens.keywordAt(position, "xmlparse") && r.tokens.operatorAt(position+1, "("):
		return position + 3, true
	case r.tokens.keywordIn(position, []string{"timestamp", "time", "interval", "character", "double", "numeric", "bit"}):
		next := r.skipTypeName(position)
		if r.tokens.stringLiteralAt(next) {
			return r.skipWords(next+1, intervalFields), true
		}
		return position, false
	case r.tokens.keywordAt(position, "as"):
		return r.skipTypeName(position + 1), true
	case r.tokens.keywordAt(position, "collate"):
		return r.tokens.skipQualifiedName(position + 1), true
	case r.tokens.keywordAt(position, "at") && r.tokens.keywordAt(position+1, "time") && r.tokens.keywordAt(position+2, "zone"):
		return position + 3, true
	case r.tokens.keywordAt(position, "extract") && r.tokens.operatorAt(position+1, "("):
		return position + 3, true
	default:
		return position, false
	}
}

// typeNameWords continue a type name after its first word, as in
// `character varying`, `double precision` and `timestamp with time zone`, and
// intervalFields qualify an interval, as in `interval '1' day to second`.
var (
	typeNameWords  = []string{"varying", "precision", "with", "without", "time", "zone"}
	intervalFields = []string{"year", "month", "day", "hour", "minute", "second", "to"}
)

// skipTypeName returns the position after the type name that starts at
// position: a possibly qualified name, the words that continue it, a
// parenthesized modifier and array brackets, in any order after the name.
func (r *checkReader) skipTypeName(position int) int {
	position = r.tokens.skipQualifiedName(position)
	for {
		switch {
		case r.tokens.operatorAt(position, "("):
			position = r.tokens.skipBalanced(position, "(", ")")
		case r.tokens.operatorAt(position, "["):
			position = r.tokens.skipBalanced(position, "[", "]")
		case r.tokens.keywordIn(position, typeNameWords), r.tokens.keywordIn(position, intervalFields):
			position++
		default:
			return position
		}
	}
}

// skipWords returns the first position from position on that is not one of
// words.
func (r *checkReader) skipWords(position int, words []string) int {
	for r.tokens.keywordIn(position, words) {
		position++
	}
	return position
}
