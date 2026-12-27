// Package routineloss names what a plan takes from a SQL Server or an Oracle
// routine because the declaration leaves it out.
package routineloss

import (
	"fmt"
	"io"
	"strings"

	"ptah.run/core/difftypes"
	"ptah.run/core/platform/descriptor"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/descriptortable"
	"ptah.run/internal/oracleroutine"
	"ptah.run/internal/tsqlsignature"
)

// losses names, by the way a dialect compares a routine's signature, what a
// change takes from it. A dialect that is compared otherwise has none.
var losses = descriptortable.New(func(described descriptor.Dialect) func(difftypes.FunctionDiff) []string {
	switch {
	case described.Comparison.RoutineTypeAliases == "tsqlsignature":
		return transactSQLLosses
	case described.Comparison.ArgumentModeAfterName:
		return plsqlLosses
	}
	return nil
})

// Report writes one warning to w for each routine of diff that a plan replaces
// with fewer attributes than the database holds: a parameter without its
// OUTPUT, READONLY, default or size, or a function without its result table. Of an
// Oracle routine that is the default of a parameter.
// The file states the change, so the plan makes it. The warning is for a file
// that lacks the attribute only because an earlier version of Ptah, which did
// not read it, wrote the file. w may be nil, and nothing is written then.
func Report(w io.Writer, diff *difftypes.SchemaDiff, dialect string) {
	lossesOf := losses.Get(dialect)
	if w == nil || diff == nil || lossesOf == nil {
		return
	}
	for _, change := range diff.FunctionsModified {
		lost := lossesOf(change)
		if len(lost) == 0 {
			continue
		}
		word := "function"
		if change.Desired.Kind == schemamodel.FunctionKindProcedure {
			word = "procedure"
		}
		_, _ = fmt.Fprintf(w, "warning: the plan replaces %s %s, and %s, because the schema file leaves it out; a schema file that an "+
			"earlier version of Ptah wrote leaves it out too, so inspect the database again if the change is not meant\n",
			word, change.FunctionName, strings.Join(lost, ", "))
	}
}

// transactSQLLosses is what change takes from the signature the database holds.
func transactSQLLosses(change difftypes.FunctionDiff) []string {
	var dropped []tsqlsignature.Dropped
	if held, changed := heldParameters(change); changed {
		dropped = tsqlsignature.DroppedParameters(change.Desired.Parameters, held)
	}
	if held, _, changed := strings.Cut(change.Changes["returns"], " -> "); changed {
		dropped = append(dropped, tsqlsignature.DroppedResult(change.Desired.Returns, held)...)
	}
	lost := make([]string, 0, len(dropped))
	for _, one := range dropped {
		if one.Parameter == "" {
			lost = append(lost, "it loses "+one.Attribute)
			continue
		}
		lost = append(lost, parameterLoses(one.Parameter, one.Attribute))
	}
	return lost
}

// plsqlLosses is what change takes from the parameters the database holds.
func plsqlLosses(change difftypes.FunctionDiff) []string {
	held, changed := heldParameters(change)
	if !changed {
		return nil
	}
	var lost []string
	for _, one := range oracleroutine.LostDefaults(change.Desired.Parameters, held) {
		lost = append(lost, parameterLoses(one.Parameter, "the default "+one.Value))
	}
	return lost
}

// heldParameters is the parameter list the database holds, where change is one
// of it.
func heldParameters(change difftypes.FunctionDiff) (string, bool) {
	if _, changed := change.Changes["parameters"]; !changed || change.CurrentSignature == nil {
		return "", false
	}
	return *change.CurrentSignature, true
}

func parameterLoses(parameter, attribute string) string {
	return "parameter " + parameter + " loses " + attribute
}
