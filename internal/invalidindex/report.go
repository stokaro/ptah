// Package invalidindex words what Ptah says about an index the server holds
// and does not use: PostgreSQL's pg_index.indisvalid false, which a
// CREATE INDEX CONCURRENTLY leaves behind when it fails and sets while it
// still runs. Such an index answers no query, and a unique one may let
// duplicates in, so a reader who sees its definition alone takes it for an
// index that works. The description marks it as [catalog.Index.Invalid], and a
// comparison plans a declared one for a rebuild
// ([difftypes.SchemaDiff.InvalidIndexesReplaced]).
package invalidindex

import (
	"fmt"
	"io"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
)

// causes says what leaves an index invalid. A read cannot tell the two apart:
// the build of another session holds the same flag until it ends.
const causes = "a concurrent build of it failed, or is still running in another session"

// ReportDescribed writes a line for each invalid index in the description, and
// nothing at all when there are none. It belongs on the read surfaces, whose
// output is a definition that says nothing about the state of the index.
//
// w may be nil, which drops the lines. Write errors are dropped too: a
// diagnostic that fails to print must not fail a read that succeeded.
func ReportDescribed(w io.Writer, schema *catalog.Database) {
	if w == nil || schema == nil {
		return
	}
	var names []string
	for _, index := range schema.Indexes {
		if index.Invalid {
			names = append(names, qualified(index.Schema, index.TableName, index.Name))
		}
	}
	slices.Sort(names)
	for _, name := range names {
		_, _ = fmt.Fprintf(w, "warning: index %s is invalid, so the server does not use it: %s\n", name, causes)
	}
}

// ReportReplaced writes a line for each invalid index a comparison plans to
// drop and build again, which is otherwise a rebuild of an index whose
// definition did not change. w may be nil, as for [ReportDescribed].
func ReportReplaced(w io.Writer, indexes []difftypes.IndexRef) {
	if w == nil {
		return
	}
	for _, index := range indexes {
		_, _ = fmt.Fprintf(w,
			"warning: index %s.%s is invalid, so it does not satisfy its declaration and is dropped and built again: %s; "+
				"let a running build finish before you apply\n",
			index.TableName, index.Name, causes)
	}
}

// qualified names an index by its table, and by its schema too when the read
// recorded one outside the connection's default.
func qualified(schema, table, name string) string {
	return strings.TrimPrefix(schema+"."+table+"."+name, ".")
}
