package storedexpr

import (
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/indexkey"
	"ptah.run/internal/sqlident"
)

// Key is one key of an index, over a column or over an expression.
type Key struct {
	// Column is the column the key is over, as a schema model names it, and
	// empty for an expression.
	Column string
	// Expression is what a key without a column is over.
	Expression string
	// Stored is the expression the catalog keeps for a key that has a Column
	// all the same. Oracle lists the key of an index over `price * qty` by the
	// virtual column with that expression, and keeps a key over a column of type
	// TIMESTAMP WITH TIME ZONE as SYS_EXTRACT_UTC of it.
	Stored string
	Desc   bool
}

// DeclaredKeys are the keys index declares for dialect. A key written as an
// expression that is a column, such as the `"A"` of an HCL file, is over that
// column.
func DeclaredKeys(index schemamodel.Index, dialect string) []Key {
	if len(index.Parts) == 0 {
		return columnKeys(index.Fields)
	}
	keys := make([]Key, len(index.Parts))
	for position, part := range index.Parts {
		keys[position] = Key{Column: part.Name, Expression: part.Expr, Desc: part.Desc}
		if part.Expr == "" {
			continue
		}
		keys[position].Column = columnOf(part.Expr, dialect)
		if keys[position].Column != "" {
			keys[position].Expression = ""
		}
	}
	return keys
}

// columnOf names the column expression is, and is empty where it is another one
// or more than a column.
func columnOf(expression, dialect string) string {
	keys, suffixed, ok := indexkey.Read(expression, dialect)
	switch {
	case !ok || suffixed || len(keys) != 1 || keys[0].Column == "":
		return ""
	case strings.HasPrefix(keys[0].Column, `"`):
		return sqlident.CatalogName(dialect, sqlident.UnquoteDoubleQuoted(keys[0].Column))
	default:
		return sqlident.UnquotedName(dialect, keys[0].Column)
	}
}

// HeldKeys are the keys the catalog reports of index.
func HeldKeys(index catalog.Index) []Key {
	if len(index.Parts) == 0 {
		return columnKeys(index.Columns)
	}
	keys := make([]Key, len(index.Parts))
	for position, part := range index.Parts {
		keys[position] = Key{Column: part.Name, Expression: part.Expr, Stored: part.StoredExpr, Desc: part.Desc}
	}
	return keys
}

func columnKeys(columns []string) []Key {
	keys := make([]Key, len(columns))
	for position, column := range columns {
		keys[position] = Key{Column: column}
	}
	return keys
}

// CompareKeys compares as many declared keys as held ones, in order: Different
// where one pair is, Undecided where none is and one pair is undecided.
func CompareKeys(declared, held []Key, dialect string) Verdict {
	verdict := Same
	for position, key := range declared {
		switch CompareKey(key, held[position], dialect) {
		case Different:
			return Different
		case Undecided:
			verdict = Undecided
		}
	}
	return verdict
}

// CompareKey compares a declared key with the one the catalog of dialect
// reports. A key the catalog spells in a way that does not prove another one
// is undecided, and an index is not rebuilt for it: the rebuilt one would be
// spelled the same.
func CompareKey(declared, held Key, dialect string) Verdict {
	if declared.Desc != held.Desc {
		return Different
	}
	if declared.Expression != "" {
		return Compare(declared.Expression, held.text(dialect), dialect)
	}
	if held.Column != "" {
		if sqlident.StoredName(dialect, declared.Column) == sqlident.StoredName(dialect, held.Column) {
			return Same
		}
		return Different
	}
	if constant(declared.Column, dialect) {
		return Compare(declared.Column, held.Expression, dialect)
	}
	return compareColumn(sqlident.StoredName(dialect, declared.Column), words(held.Expression, dialect))
}

// compareColumn compares a declared column with an expression the catalog
// holds. The server keeps an index over TO_CHAR(b) as one over the expression
// "B" where b is a text, and a schema file written from the read names the
// column: the two order the rows alike.
func compareColumn(column string, held []word) Verdict {
	switch {
	case len(held) == 1 && held[0].kind == quotedName && held[0].text == column:
		return Same
	case wraps(held, column):
		return Undecided
	default:
		return Different
	}
}

// text is the expression the catalog holds for the key.
func (k Key) text(dialect string) string {
	switch {
	case k.Expression != "":
		return k.Expression
	case k.Stored != "":
		return k.Stored
	default:
		return sqlident.Quote(dialect, sqlident.UnquoteDoubleQuoted(k.Column))
	}
}

// constant reports a name that is a constant where a key takes one, as in
// `(b, 1)`, the usual way to index the rows where b is NULL. A source that
// reads a list of names gives it as a name.
func constant(name, dialect string) bool {
	read := words(name, dialect)
	return len(read) == 1 && (read[0].kind == number || read[0].keyword("NULL"))
}

// wraps reports an expression that only passes column to functions, each of
// which the server may have put around it: it stores a key over some columns
// as a call of its own, such as SYS_EXTRACT_UTC("TZ") and NLSSORT("C",'...').
func wraps(read []word, column string) bool {
	named := false
	for _, w := range read {
		switch {
		case w.kind == quotedName && w.text == column:
			named = true
		case w.kind == quotedName, w.calls && w.keyword(keptFunctions...), w.compares(), w.calculates():
			return false
		}
	}
	return named && slices.ContainsFunc(read, func(w word) bool { return w.calls })
}
