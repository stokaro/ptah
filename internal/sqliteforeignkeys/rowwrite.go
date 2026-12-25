package sqliteforeignkeys

import (
	"slices"
	"strings"
)

// RowWrite is what a statement does to the rows of one table, as far as the
// foreign keys that reference the table are concerned.
type RowWrite struct {
	// Table is the written table, without quotes and without its schema.
	Table string
	// Adds reports a statement that only adds rows: an INSERT that neither
	// replaces the row it conflicts with nor updates it.
	Adds bool
	// Replaces reports OR REPLACE, or REPLACE itself, which deletes the rows
	// the new one conflicts with.
	Replaces bool
}

// Setting reports the value statement gives the foreign_keys setting, and
// whether it is a pragma that gives one at all.
func Setting(statement string) (enabled, ok bool) {
	return parse(statement)
}

// ReadRowWrite reads the INSERT, UPDATE, DELETE or REPLACE that statement is,
// with or without a WITH clause ahead of it, and answers false for any other
// statement.
func ReadRowWrite(statement string) (RowWrite, bool) {
	tokens := significantTokens(statement)
	if len(tokens) == 0 {
		return RowWrite{}, false
	}
	if strings.EqualFold(tokens[0], "with") {
		start := indexAtTopLevel(tokens, "insert", "update", "delete", "replace", "select", "values")
		if start < 0 {
			return RowWrite{}, false
		}
		tokens = tokens[start:]
	}
	verb := strings.ToLower(tokens[0])
	if !slices.Contains([]string{"insert", "update", "delete", "replace"}, verb) {
		return RowWrite{}, false
	}
	write := RowWrite{Replaces: verb == "replace"}
	rest := tokens[1:]
	if len(rest) > 1 && strings.EqualFold(rest[0], "or") {
		write.Replaces = write.Replaces || strings.EqualFold(rest[1], "replace")
		rest = rest[2:]
	}
	write.Adds = verb == "insert" && !write.Replaces && indexAtTopLevel(rest, "set") < 0
	if verb != "update" && len(rest) > 0 {
		rest = rest[1:] // INTO or FROM
	}
	if len(rest) == 0 {
		return RowWrite{}, false
	}
	write.Table = readTableName(rest)
	return write, true
}

// ReadDropTable reads the table a DROP TABLE names, and answers false for any
// other statement.
func ReadDropTable(statement string) (table string, ok bool) {
	tokens := significantTokens(statement)
	if len(tokens) < 3 || !strings.EqualFold(tokens[0], "drop") || !strings.EqualFold(tokens[1], "table") {
		return "", false
	}
	name := tokens[2:]
	if len(name) > 2 && strings.EqualFold(name[0], "if") && strings.EqualFold(name[1], "exists") {
		name = name[2:]
	}
	return readTableName(name), true
}

// readTableName reads the name that starts at the first of tokens, without
// its schema and its quotes.
func readTableName(tokens []string) string {
	if len(tokens) > 2 && tokens[1] == "." {
		return unquote(tokens[2])
	}
	return unquote(tokens[0])
}

// indexAtTopLevel returns the position of the first of words in tokens that
// stands outside parentheses, or -1.
func indexAtTopLevel(tokens []string, words ...string) int {
	depth := 0
	for index, token := range tokens {
		switch token {
		case "(":
			depth++
		case ")":
			depth--
		}
		if depth == 0 && slices.Contains(words, strings.ToLower(token)) {
			return index
		}
	}
	return -1
}
