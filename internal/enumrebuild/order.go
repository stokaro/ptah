package enumrebuild

import (
	"fmt"
	"io"
	"slices"

	"ptah.run/config"
	"ptah.run/core/difftypes"
	"ptah.run/internal/envbool"
)

// ReorderEnvVar asks a command to plan the change of an enum whose values stand
// in another order.
//
// PostgreSQL moves no value of a type, so that change creates the type again and
// writes every table with a column of it. An order may differ with no edit of
// the schema: a tool that appends each new value leaves one. So a plan leaves
// the type as it is and says so, and only this request changes it.
//
// Gated: the pinned community binary has no such request.
const ReorderEnvVar = "PTAH_POSTGRES_ENUM_REORDER"

var reorder = envbool.New(ReorderEnvVar, false, envbool.Gated)

// RequestReorder reads [ReorderEnvVar] into opts, which decide what a plan made
// from the comparison does with an enum in another order.
func RequestReorder(opts *config.CompareOptions) error {
	requested, err := reorder.Resolve()
	opts.RebuildReorderedEnums = requested
	return err
}

// OrderKept says that a plan leaves enum in the order the database has, and how
// to ask for the other one.
func OrderKept(enum difftypes.EnumDiff) string {
	return fmt.Sprintf("enum %s has its values in the order (%s), and the schema declares (%s). "+
		"PostgreSQL moves no value of a type, so the change creates the type again, writes every table with a column of it again and locks those tables. "+
		"Set %s=1 to plan it", enum.EnumName, quotedValues(enum.HeldValues), quotedValues(enum.DeclaredValues), ReorderEnvVar)
}

// KeepOrder is diff without the changes of order nobody asked for, and what
// [OrderKept] says of each. A value such an enum also gains stays in the diff.
func KeepOrder(diff *difftypes.SchemaDiff) (*difftypes.SchemaDiff, []string) {
	var kept []string
	result := *diff
	result.EnumsModified = slices.Clone(diff.EnumsModified)
	for i, enum := range diff.EnumsModified {
		if enum.KeepsOrder() {
			kept = append(kept, OrderKept(enum))
			result.EnumsModified[i].Reordered = false
		}
	}
	if len(kept) == 0 {
		return diff, nil
	}
	result.EnumsModified = slices.DeleteFunc(result.EnumsModified, func(enum difftypes.EnumDiff) bool {
		return !enum.Rebuilds() && len(enum.ValuesAdded) == 0
	})
	return &result, kept
}

// ReportKept writes a warning for each of kept, which [KeepOrder] returned.
func ReportKept(diagnostics io.Writer, kept []string) {
	if diagnostics == nil {
		return
	}
	for _, reason := range kept {
		fmt.Fprintf(diagnostics, "warning: Not planned: %s.\n", reason)
	}
}
