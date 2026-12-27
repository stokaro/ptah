package chengine

import (
	"slices"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
)

// Name is the name of a table engine without its arguments and its quotes:
// Null for the "`Null`" ClickHouse 26.12 stores, and Distributed for
// Distributed('c', 'db', 't').
func Name(engine string) string {
	name, _, _ := strings.Cut(strings.TrimSpace(engine), "(")
	name = strings.TrimSpace(name)
	if unquoted, ok := lexer.StringValue(name, dialectlexer.Options(platform.ClickHouse)); ok {
		return unquoted
	}
	return strings.Trim(name, "`")
}

// StoresRows reports whether a table of engine keeps its rows on the server
// that holds it, so that a copy of the table holds the same rows: the MergeTree
// family, Memory and the Log family. A Distributed or a Kafka table reads its
// rows from elsewhere, and a Null table has none.
func StoresRows(engine string) bool {
	name := strings.ToUpper(Name(engine))
	return strings.HasSuffix(name, "MERGETREE") || slices.Contains([]string{"MEMORY", "LOG", "TINYLOG", "STRIPELOG"}, name)
}

// AltersColumns reports whether ALTER TABLE adds, drops and modifies the columns
// of a table of engine. Measured on 24.10 and 26.12, every other engine answers
// code 48, "Alter of type 'ADD_COLUMN' is not supported by storage Kafka", and
// takes a change of a comment alone.
func AltersColumns(engine string) bool {
	name := strings.ToUpper(Name(engine))
	return strings.HasSuffix(name, "MERGETREE") || slices.Contains([]string{"MEMORY", "DISTRIBUTED", "BUFFER", "MERGE", "NULL"}, name)
}

// databaseArguments is where an engine names the database of the table it reads
// or writes on the same server, or on the servers of a cluster.
var databaseArguments = map[string]int{"DISTRIBUTED": 1, "BUFFER": 0, "MERGE": 0}

// WithoutDatabase is engine, as the server stores it for a table of database,
// with currentDatabase() where it names that database. The server evaluates the
// call when it creates the table and stores the name, so the two are one
// declaration, and the call is the one that means the same in another database.
func WithoutDatabase(engine, database string) string {
	position, names := databaseArguments[strings.ToUpper(Name(engine))]
	if !names || database == "" {
		return engine
	}
	tokens := Tokens(engine)
	depth, argument := 0, 0
	for i, token := range tokens {
		switch {
		case token.MatchOperatorValue("("), token.MatchOperatorValue("["):
			depth++
		case token.MatchOperatorValue(")"), token.MatchOperatorValue("]"):
			depth--
		case depth == 1 && token.MatchOperatorValue(","):
			argument++
		case depth == 1 && argument == position && token.Type == lexer.TokenString:
			name, ok := lexer.StringValue(token.Value, dialectlexer.Options(platform.ClickHouse))
			whole := (tokens[i-1].MatchOperatorValue("(") || tokens[i-1].MatchOperatorValue(",")) && i+1 < len(tokens) &&
				(tokens[i+1].MatchOperatorValue(")") || tokens[i+1].MatchOperatorValue(","))
			if ok && whole && name == database {
				return engine[:token.Start] + "currentDatabase()" + engine[token.End:]
			}
		}
	}
	return engine
}

// WithDatabase is engine with the name of database, as a string, where it calls
// currentDatabase(). A MergeTree engine has no such call. Measured on 24.10 and
// 26.12, the server stores the name for an empty string too in Buffer(”, 't', ...)
// and Merge(”, '^t'), and keeps the empty string of a Distributed table, whose
// servers each have a default database of their own.
func WithDatabase(engine, database string) string {
	tokens := Tokens(engine)
	unnamed := slices.Contains([]string{"BUFFER", "MERGE"}, strings.ToUpper(Name(engine))) && len(tokens) > 3 && tokens[2].Value == "''" &&
		tokens[3].MatchOperatorValue(",")
	if database == "" || !unnamed && !strings.Contains(engine, "currentDatabase") {
		return engine
	}
	name := "'" + strings.ReplaceAll(strings.ReplaceAll(database, `\`, `\\`), "'", "''") + "'"
	if unnamed {
		return engine[:tokens[2].Start] + name + engine[tokens[2].End:]
	}
	for i := len(tokens) - 3; i >= 0; i-- {
		if tokens[i].MatchIdentifierValue("currentDatabase") && tokens[i+1].MatchOperatorValue("(") && tokens[i+2].MatchOperatorValue(")") {
			engine = engine[:tokens[i].Start] + name + engine[tokens[i+2].End:]
		}
	}
	return engine
}
