// Package routineloss names what a plan takes from a SQL Server routine because
// the declaration leaves it out.
package routineloss

import (
	"fmt"
	"io"
	"strings"

	"ptah.run/core/difftypes"
	"ptah.run/core/platform/descriptor"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/descriptortable"
	"ptah.run/internal/tsqlsignature"
)

// comparesTransactSQL holds whether the dialect's routine signatures are
// compared by [tsqlsignature].
var comparesTransactSQL = descriptortable.New(func(described descriptor.Dialect) bool {
	return described.Comparison.RoutineTypeAliases == "tsqlsignature"
})

// Report writes one warning to w for each routine of diff that a plan replaces
// with fewer attributes than the database holds: a parameter without its
// OUTPUT, READONLY, default or size, or a function without its result table.
// The file states the change, so the plan makes it. The warning is for a file
// that lacks the attribute only because an earlier version of Ptah, which did
// not read it, wrote the file. w may be nil, and nothing is written then.
func Report(w io.Writer, diff *difftypes.SchemaDiff, dialect string) {
	if w == nil || diff == nil || !comparesTransactSQL.Get(dialect) {
		return
	}
	for _, change := range diff.FunctionsModified {
		var losses []string
		for _, dropped := range droppedBy(change) {
			loss := dropped.Attribute
			if dropped.Parameter != "" {
				loss = "parameter " + dropped.Parameter + " loses " + loss
			} else {
				loss = "it loses " + loss
			}
			losses = append(losses, loss)
		}
		if len(losses) == 0 {
			continue
		}
		word := "function"
		if change.Desired.Kind == schemamodel.FunctionKindProcedure {
			word = "procedure"
		}
		_, _ = fmt.Fprintf(w, "warning: the plan replaces %s %s, and %s, because the schema file leaves it out; a schema file that an "+
			"earlier version of Ptah wrote leaves it out too, so inspect the database again if the change is not meant\n",
			word, change.FunctionName, strings.Join(losses, ", "))
	}
}

// droppedBy is what change takes from the signature the database holds.
func droppedBy(change difftypes.FunctionDiff) []tsqlsignature.Dropped {
	var dropped []tsqlsignature.Dropped
	if _, changed := change.Changes["parameters"]; changed && change.CurrentSignature != nil {
		dropped = tsqlsignature.DroppedParameters(change.Desired.Parameters, *change.CurrentSignature)
	}
	if held, _, changed := strings.Cut(change.Changes["returns"], " -> "); changed {
		dropped = append(dropped, tsqlsignature.DroppedResult(change.Desired.Returns, held)...)
	}
	return dropped
}
