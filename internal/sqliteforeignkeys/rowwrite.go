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
	// Removes reports that the statement can take a row away: a DELETE, a write
	// that replaces the row it conflicts with, or a DROP TABLE, which deletes
	// the rows first.
	Removes bool
	// Assigned holds every word of the statement's SET clause, without quotes:
	// the assigned columns, and whatever the values name.
	Assigned []string
}

// Setting reports the value statement gives the foreign_keys setting, and
// whether it is a pragma that gives one at all.
func Setting(statement string) (enabled, ok bool) {
	return parse(statement)
}

// ReadRowWrite reads the INSERT, UPDATE, DELETE or REPLACE that statement is,
// with or without a WITH clause ahead of it, or the DROP TABLE, and answers
// false for any other statement.
func ReadRowWrite(statement string) (RowWrite, bool) {
	tokens := significantTokens(statement)
	if len(tokens) == 0 {
		return RowWrite{}, false
	}
	if strings.EqualFold(tokens[0], "drop") {
		return readDropTable(tokens)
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
	write := RowWrite{Removes: verb == "delete" || verb == "replace"}
	rest := tokens[1:]
	if len(rest) > 2 && strings.EqualFold(rest[0], "or") {
		write.Removes = write.Removes || strings.EqualFold(rest[1], "replace")
		rest = rest[2:]
	}
	if verb != "update" && len(rest) > 0 {
		rest = rest[1:] // INTO or FROM
	}
	if len(rest) > 2 && rest[1] == "." {
		rest = rest[2:]
	}
	if len(rest) == 0 {
		return RowWrite{}, false
	}
	write.Table = unquote(rest[0])
	if set := indexAtTopLevel(rest, "set"); set >= 0 {
		assigned := rest[set+1:]
		if end := indexAtTopLevel(assigned, "where", "from", "returning", "order", "limit"); end >= 0 {
			assigned = assigned[:end]
		}
		for _, token := range assigned {
			write.Assigned = append(write.Assigned, unquote(token))
		}
	}
	return write, true
}

func readDropTable(tokens []string) (RowWrite, bool) {
	if len(tokens) < 3 || !strings.EqualFold(tokens[1], "table") {
		return RowWrite{}, false
	}
	name := tokens[2:]
	if len(name) > 2 && strings.EqualFold(name[0], "if") && strings.EqualFold(name[1], "exists") {
		name = name[2:]
	}
	if len(name) > 2 && name[1] == "." {
		name = name[2:]
	}
	return RowWrite{Table: unquote(name[0]), Removes: true}, true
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
