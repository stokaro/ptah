// Package viewrename names the views a plan replaces for nothing but the names
// of their columns.
package viewrename

import (
	"fmt"
	"io"
	"strings"

	"ptah.run/core/difftypes"
	"ptah.run/core/platform/descriptor"
	"ptah.run/internal/descriptortable"
	"ptah.run/internal/viewcolumns"
)

// listedApart holds each descriptor's ViewColumnNames.ListedApart.
var listedApart = descriptortable.New(func(described descriptor.Dialect) bool { return described.ViewColumnNames.ListedApart })

// Report writes one warning to w for each view and materialized view of diff
// that the plan replaces although its query is the held one but for the names it
// gives the columns, with both lists of names. It writes nothing on a target
// whose catalog keeps those names in the query. There a schema file always has
// them, and a file without them states a change its author made. w may be nil,
// and nothing is written then.
func Report(w io.Writer, diff *difftypes.SchemaDiff, dialect string) {
	if w == nil || diff == nil || !listedApart.Get(dialect) {
		return
	}
	for _, view := range diff.ViewsModified {
		report(w, "view "+view.ViewName, view.Changes, view.PreviousBody, view.Desired.Body, dialect)
	}
	for _, view := range diff.MaterializedViewsModified {
		report(w, "materialized view "+view.ViewName, view.Changes, view.PreviousBody, view.Desired.Body, dialect)
	}
}

func report(w io.Writer, subject string, changes map[string]string, held, declared, dialect string) {
	if _, body := changes["body"]; !body || len(changes) != 1 {
		return
	}
	from, to, renamed := viewcolumns.Renamed(held, declared, dialect)
	if !renamed {
		return
	}
	_, _ = fmt.Fprintf(w, "warning: %s changes in nothing but the names of its columns, from (%s) to (%s); a schema file that an earlier version of "+
		"Ptah wrote leaves the names out, so inspect the database again if the change is not meant\n", subject, strings.Join(from, ", "), strings.Join(to, ", "))
}
