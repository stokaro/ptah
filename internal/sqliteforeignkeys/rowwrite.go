package sqliteforeignkeys

import (
	"slices"
	"strings"
)

// RowWrite is what a statement does to the rows of one table, as far as the
// foreign keys that reference the table are concerned.
type RowWrite struct {
	// Schema and Table name the written table, without quotes. Schema is empty
	// where the statement names none.
	Schema, Table string
	// Inserts reports an INSERT or a REPLACE.
	Inserts bool
	// Deletes reports a DELETE, which conflicts with no row.
	Deletes bool
	// Replaces reports OR REPLACE, or REPLACE itself, which deletes the rows
	// the new one conflicts with.
	Replaces bool
	// Sets holds the columns that an UPDATE, or the DO UPDATE of an INSERT,
	// gives a value, without quotes.
	Sets []string
}

// Adds reports a statement that only adds rows: an INSERT that neither replaces
// the row it conflicts with nor updates it.
func (w RowWrite) Adds() bool {
	return w.Inserts && !w.Replaces && len(w.Sets) == 0
}

// Equal reports whether w and other do the same.
func (w RowWrite) Equal(other RowWrite) bool {
	return w.Schema == other.Schema && w.Table == other.Table && w.Inserts == other.Inserts &&
		w.Deletes == other.Deletes && w.Replaces == other.Replaces && slices.Equal(w.Sets, other.Sets)
}

// Trigger is what a CREATE TRIGGER statement declares.
type Trigger struct {
	event string
	// Writes holds what the statements of its body do to the rows of tables.
	Writes []RowWrite
}

// FiredBy reports whether write, on the table of the trigger, can fire it. The
// row that REPLACE deletes fires a trigger only under PRAGMA
// recursive_triggers, and is counted always.
func (t Trigger) FiredBy(write RowWrite) bool {
	switch t.event {
	case "insert":
		return write.Inserts
	case "delete":
		return write.Deletes || write.Replaces
	}
	return len(write.Sets) > 0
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

// ReadTrigger reads the CREATE TRIGGER statement definition.
func ReadTrigger(definition string) Trigger {
	tokens := significantTokens(definition)
	// The name of the trigger, its columns and its table stand ahead of the
	// body, and each of them can be the word BEGIN.
	table := indexAtTopLevel(tokens, "on")
	if table < 1 || table+2 > len(tokens) {
		return Trigger{}
	}
	body := tokens[table+2:]
	// So can a column in the condition, as in WHEN NEW.begin > 1.
	start := indexAtTopLevel(body, "begin")
	for start > 0 && body[start-1] == "." {
		body = body[start+1:]
		start = indexAtTopLevel(body, "begin")
	}
	if start < 0 {
		return Trigger{}
	}
	body = body[start+1:]
	read := Trigger{event: strings.ToLower(tokens[table-1])}
	for end := slices.Index(body, ";"); end >= 0; end = slices.Index(body, ";") {
		if write, ok := readRowWrite(body[:end]); ok {
			read.Writes = append(read.Writes, write)
		}
		body = body[end+1:]
	}
	return read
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
	write := RowWrite{Inserts: verb == "insert" || verb == "replace", Replaces: verb == "replace", Deletes: verb == "delete"}
	rest := tokens[1:]
	if len(rest) > 1 && strings.EqualFold(rest[0], "or") {
		write.Replaces = write.Replaces || strings.EqualFold(rest[1], "replace")
		rest = rest[2:]
	}
	write.Sets = setColumns(rest)
	if verb != "update" && len(rest) > 0 {
		rest = rest[1:] // INTO or FROM
	}
	if len(rest) == 0 {
		return RowWrite{}, false
	}
	write.Schema, write.Table = readTableName(rest)
	return write, true
}

// setColumns returns the columns that the SET clauses of a statement give a
// value. Behind SET each comma outside parentheses can start an assignment, and
// only an equals sign behind the name, or behind a list of names, makes it one.
func setColumns(tokens []string) []string {
	var columns []string
	depth, set := 0, false
	for index, token := range tokens {
		switch token {
		case "(":
			depth++
		case ")":
			depth--
		}
		if depth != 0 || !strings.EqualFold(token, "set") && (!set || token != ",") {
			continue
		}
		set = true
		columns = append(columns, assignedColumns(tokens[index+1:])...)
	}
	return columns
}

// assignedColumns returns the columns of the assignment that starts at the
// first of tokens, or nothing when none does.
func assignedColumns(tokens []string) []string {
	end := 1
	if len(tokens) > 0 && tokens[0] == "(" {
		end = slices.Index(tokens, ")") + 1
	}
	if end == 0 || end >= len(tokens) || tokens[end] != "=" {
		return nil
	}
	var columns []string
	for _, token := range tokens[:end] {
		if token != "(" && token != ")" && token != "," {
			columns = append(columns, unquote(token))
		}
	}
	return columns
}

// ReadDropTable reads the table a DROP TABLE names, and answers false for any
// other statement. The schema is empty where the statement names none.
func ReadDropTable(statement string) (schema, table string, ok bool) {
	tokens := significantTokens(statement)
	if len(tokens) < 3 || !startsWith(tokens, "drop", "table") {
		return "", "", false
	}
	name := tokens[2:]
	if len(name) > 2 && startsWith(name, "if", "exists") {
		name = name[2:]
	}
	schema, table = readTableName(name)
	return schema, table, true
}

// ReadTableRename reads the table an ALTER TABLE renames, and answers false for
// any other statement. The schema is empty where the statement names none.
func ReadTableRename(statement string) (schema, table string, ok bool) {
	tokens := significantTokens(statement)
	if !startsWith(tokens, "alter", "table") || len(tokens) < 3 {
		return "", "", false
	}
	name := tokens[2:]
	change := name[1:]
	if len(name) > 2 && name[1] == "." {
		change = name[3:]
	}
	if !startsWith(change, "rename", "to") {
		return "", "", false
	}
	schema, table = readTableName(name)
	return schema, table, true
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
// quotes.
func readTableName(tokens []string) (schema, table string) {
	if len(tokens) > 2 && tokens[1] == "." {
		return unquote(tokens[0]), unquote(tokens[2])
	}
	return "", unquote(tokens[0])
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
