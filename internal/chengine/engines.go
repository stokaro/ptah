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
