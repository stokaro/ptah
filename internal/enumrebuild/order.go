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
// from the comparison does with an enum in another order, and whether a gate
// counts it.
func RequestReorder(opts *config.CompareOptions) error {
	requested, err := reorder.Resolve()
	opts.RebuildReorderedEnums, opts.ReorderRequest = requested, ReorderEnvVar+"=1"
	return err
}

// CheckRequest refuses a malformed [ReorderEnvVar], for a command that owns the
// variable and compares only in some of its runs.
func CheckRequest() error {
	_, err := reorder.Resolve()
	return err
}

// OrderKept says that enum stays in the order the database has, and how to ask
// for the other one where the caller has a way.
func OrderKept(enum difftypes.EnumDiff) string {
	note := fmt.Sprintf("enum %s has its values in the order (%s), and the schema declares (%s). "+
		"PostgreSQL moves no value of a type, so the change creates the type again, writes every table with a column of it again and locks those tables",
		enum.EnumName, quotedValues(enum.HeldValues), quotedValues(enum.DeclaredValues))
	if enum.ReorderRequest == "" {
		return note
	}
	return note + ". Set " + enum.ReorderRequest + " to plan it"
}

// KeptOrders is what [OrderKept] says of each enum diff leaves in its order. A
// command that finds no change names them, since the schemas are not equal.
func KeptOrders(diff *difftypes.SchemaDiff) []string {
	if diff == nil {
		return nil
	}
	var kept []string
	for _, enum := range diff.EnumsKeepingOrder() {
		kept = append(kept, OrderKept(enum))
	}
	return kept
}

// Plans reports whether a plan of diff has something to say: a change, or the
// note about an order it leaves as it is.
func Plans(diff *difftypes.SchemaDiff) bool {
	return diff.HasChanges() || len(diff.EnumsKeepingOrder()) > 0
}

// KeepOrder is diff without the changes of order nobody asked for, and what
// [OrderKept] says of each. A value such an enum also gains stays in the diff.
func KeepOrder(diff *difftypes.SchemaDiff) (*difftypes.SchemaDiff, []string) {
	kept := KeptOrders(diff)
	if len(kept) == 0 {
		return diff, nil
	}
	result := *diff
	result.EnumsModified = slices.DeleteFunc(slices.Clone(diff.EnumsModified), difftypes.EnumDiff.OrderAlone)
	for i := range result.EnumsModified {
		if result.EnumsModified[i].KeepsOrder() {
			result.EnumsModified[i].Reordered = false
		}
	}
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
