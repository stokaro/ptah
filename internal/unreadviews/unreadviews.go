// Package unreadviews writes the note a read command prints when its read
// found views it holds no definition of, such as a SQL Server view created
// WITH ENCRYPTION. The read keeps them in
// [ptah.run/catalog.Database.UnreadViews], and no document made from it names
// them, so without the note the output cannot tell such a view from one the
// database does not have. A comparison refuses the same read; a selection that
// leaves the view out takes it out of both.
package unreadviews

import (
	"fmt"
	"io"
	"strings"

	"ptah.run/catalog"
)

// Report writes one note naming each view the read holds no definition of,
// with the reader's reason, and nothing when there is none. One view fits on
// the note's line; several follow it, one per line.
//
// w may be nil, which is how the read surfaces spell "no diagnostics stream".
// Write errors are dropped: a diagnostic that fails to print must not fail a
// read that succeeded.
func Report(w io.Writer, schema *catalog.Database) {
	if w == nil || schema == nil || len(schema.UnreadViews) == 0 {
		return
	}
	entries := make([]string, 0, len(schema.UnreadViews))
	for _, view := range schema.UnreadViews {
		entries = append(entries, view.QualifiedName()+": "+view.Reason)
	}
	if len(entries) == 1 {
		_, _ = fmt.Fprintf(w, "note: 1 view this read holds no definition of, which no statement below creates: %s\n", entries[0])
		return
	}
	_, _ = fmt.Fprintf(w, "note: %d views this read holds no definition of, which no statement below creates:\n  %s\n",
		len(entries), strings.Join(entries, "\n  "))
}
