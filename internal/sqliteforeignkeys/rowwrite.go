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
	// Deletes reports a DELETE, which conflicts with no row.
	Deletes bool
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
	return readRowWrite(significantTokens(statement))
}

// ReadTriggerWrites reads what the statements between BEGIN and END of a
// CREATE TRIGGER statement do to the rows of tables.
func ReadTriggerWrites(definition string) []RowWrite {
	tokens := significantTokens(definition)
	// The name of the trigger, its columns and its table stand ahead of the
	// body, and each of them can be the word BEGIN.
	table := indexAtTopLevel(tokens, "on")
	if table < 0 || table+2 > len(tokens) {
		return nil
	}
	body := tokens[table+2:]
	start := indexAtTopLevel(body, "begin")
	if start < 0 {
		return nil
	}
	body = body[start+1:]
	var writes []RowWrite
	for end := slices.Index(body, ";"); end >= 0; end = slices.Index(body, ";") {
		if write, ok := readRowWrite(body[:end]); ok {
			writes = append(writes, write)
		}
		body = body[end+1:]
	}
	return writes
}

// ReplacesRows reports whether the CREATE TABLE statement definition gives a
// key of the table the conflict clause REPLACE, so that a statement without
// such a clause deletes the rows it conflicts with. On NOT NULL the clause puts
// the default of the column in place of NULL and deletes nothing.
func ReplacesRows(definition string) bool {
	tokens := significantTokens(definition)
	for index := range tokens {
		onNull := index > 1 && startsWith(tokens[index-2:], "not", "null")
		if startsWith(tokens[index:], "on", "conflict", "replace") && !onNull {
			return true
		}
	}
	return false
}

func readRowWrite(tokens []string) (RowWrite, bool) {
	if len(tokens) == 0 {
		return RowWrite{}, false
	}
	if strings.EqualFold(tokens[0], "with") {
		start := statementAfterWith(tokens)
		if start < 0 {
			return RowWrite{}, false
		}
		tokens = tokens[start:]
	}
	verb := strings.ToLower(tokens[0])
	if !slices.Contains([]string{"insert", "update", "delete", "replace"}, verb) {
		return RowWrite{}, false
	}
	write := RowWrite{Replaces: verb == "replace", Deletes: verb == "delete"}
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
	if len(tokens) < 3 || !startsWith(tokens, "drop", "table") {
		return "", false
	}
	name := tokens[2:]
	if len(name) > 2 && startsWith(name, "if", "exists") {
		name = name[2:]
	}
	return readTableName(name), true
}

// ReadTableRename reads the table an ALTER TABLE renames, and answers false for
// any other statement.
func ReadTableRename(statement string) (table string, ok bool) {
	tokens := significantTokens(statement)
	if !startsWith(tokens, "alter", "table") || len(tokens) < 3 {
		return "", false
	}
	name := tokens[2:]
	change := name[1:]
	if len(name) > 2 && name[1] == "." {
		change = name[3:]
	}
	if !startsWith(change, "rename", "to") {
		return "", false
	}
	return readTableName(name), true
}

// statementAfterWith returns the position of the statement that follows the
// WITH clause at the start of tokens, or -1. It stands behind the parenthesis
// that closes the last common table expression, and REPLACE can also be the
// name of one.
func statementAfterWith(tokens []string) int {
	depth := 0
	for index, token := range tokens {
		switch token {
		case "(":
			depth++
			continue
		case ")":
			depth--
			continue
		}
		if depth == 0 && index > 0 && tokens[index-1] == ")" && !strings.EqualFold(token, "as") && token != "," {
			return index
		}
	}
	return -1
}

// startsWith reports whether tokens start with words, in any case.
func startsWith(tokens []string, words ...string) bool {
	return len(tokens) >= len(words) && slices.EqualFunc(tokens[:len(words)], words, strings.EqualFold)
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
