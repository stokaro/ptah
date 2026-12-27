// Package unreadtables writes what a command says about the tables a database
// holds and a read does not describe, such as a YDB replica table no
// replication writes any more. The read keeps them in
// [ptah.run/catalog.Database.UnreadTables], and no document made from it
// names them, so without the note of [Report] the output of a read command
// cannot tell such a table from one the database does not have. A command that
// compares a schema names the ones the schema declares with [ReportDeclared].
package unreadtables

import (
	"fmt"
	"io"
	"strings"

	"ptah.run/catalog"
)

// Report writes one note naming each table the read found and does not
// describe, with the reader's reason, and nothing when there is none. One
// table fits on the note's line; several follow it, one per line.
//
// w may be nil, which is how the read surfaces spell "no diagnostics
// stream". Write errors are dropped: a diagnostic that fails to print must
// not fail a read that succeeded.
func Report(w io.Writer, schema *catalog.Database) {
	if w == nil || schema == nil || len(schema.UnreadTables) == 0 {
		return
	}
	entries := make([]string, 0, len(schema.UnreadTables))
	for _, table := range schema.UnreadTables {
		entries = append(entries, table.Identity.Path()+": "+table.Reason)
	}
	if len(entries) == 1 {
		_, _ = fmt.Fprintf(w, "note: 1 table this read does not describe: %s\n", entries[0])
		return
	}
	_, _ = fmt.Fprintf(w, "note: %d tables this read does not describe:\n  %s\n", len(entries), strings.Join(entries, "\n  "))
}

// ReportDeclared writes one line that names the declared tables a comparison
// left out because the server keeps each for another object
// ([ptah.run/core/difftypes.SchemaDiff.KeptTablesDeclared]), and nothing when
// there is none. w may be nil, as for [Report].
func ReportDeclared(w io.Writer, tables []string) {
	if w == nil || len(tables) == 0 {
		return
	}
	_, _ = fmt.Fprintf(w, "warning: declared table left out: %s; the server keeps such a table for another object, such as the log of a "+
		"materialized view, and creates and drops it with that object, so remove its CREATE TABLE and its indexes from the schema\n", strings.Join(tables, ", "))
}
