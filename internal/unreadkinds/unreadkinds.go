// Package unreadkinds holds the not-described records a snapshot read keeps
// and its writer reports: the kinds the target's engine can hold and the
// provider cannot read at all, such as every Spanner change stream.
//
// A checkpoint writes a snapshot read out as the schema its replay built
// ([ptah.run/internal/readscope.Snapshot]). The provider host refuses every
// not-described record of such a read except two: one outside the selection,
// which the selection the read was given decides, and one this package keeps
// ([Kept]). Refusing a kept record would refuse every snapshot of the engine,
// since the provider records the kind whatever the database holds. Keeping it
// leaves out of the file every object of the kind the history creates, so the
// checkpoint says so twice: a note on its diagnostics stream ([Report]) and a
// not-described header in its SQL ([Header]), which a later reader of the file
// reads back rather than taking the absence for a removal. Both answers read
// the one predicate, so the host cannot keep a record the checkpoint does not
// report.
package unreadkinds

import (
	"fmt"
	"io"
	"strings"

	"ptah.run/core/coverage"
	"ptah.run/internal/readscope"
)

// Kept reports whether a snapshot keeps record: the provider cannot read the
// kind (reason unsupported), and the limit follows from the kind of engine the
// target is (provenance derived-from-target), not from what this database
// holds. Any other record a snapshot meets, observed in this database, not
// inspected or unresolved, says the provider did not look at a kind this
// engine can hold, and the host refuses it.
func Kept(record coverage.Object) bool {
	return record.Reason == coverage.Unsupported && record.Provenance == coverage.DerivedFromTarget
}

// Of returns the records of set that [Kept] keeps, normalized, and an empty
// set when there are none.
func Of(set coverage.Set) coverage.Set {
	var kept coverage.Set
	for _, record := range set.Objects {
		if Kept(record) {
			kept = kept.With(record)
		}
	}
	return kept.Normalize()
}

// Report writes the note a checkpoint prints for kept: the kinds it does not
// describe, sorted, and that an object of those kinds the history creates is
// not in the file. It writes nothing where kept holds no record. w may be nil,
// which spells no diagnostics stream; a write error is dropped, since a note
// that fails to print must not fail a checkpoint that succeeded.
func Report(w io.Writer, kept coverage.Set) {
	if w == nil {
		return
	}
	kinds := kindNames(kept)
	if len(kinds) == 0 {
		return
	}
	_, _ = fmt.Fprintf(w, "note: the checkpoint does not describe %s objects, which the provider cannot read on this engine: "+
		"an object of those kinds the history creates is not in the file\n", readscope.JoinNames(kinds))
}

// ReportWithheldAccess names the inaccessible access catalog sections that a
// checkpoint records as not described after replay confined to its database.
func ReportWithheldAccess(w io.Writer, kept coverage.Set) {
	if w == nil || len(kept.Objects) == 0 {
		return
	}
	_, _ = fmt.Fprintf(w, "warning: the checkpoint does not describe %s objects because the shadow account could not read the access catalog\n",
		readscope.JoinNames(kindNames(kept)))
}

// Header returns the not-described header for kept, one `-- ` directive line
// per record and a blank line after them, which goes first in a checkpoint's
// SQL, and "" where kept holds no record. It is the line a document made from
// the read writes ([coverage.Object.Directive]).
func Header(kept coverage.Set) string {
	directives := kept.Directives()
	if len(directives) == 0 {
		return ""
	}
	var out strings.Builder
	for _, directive := range directives {
		out.WriteString("-- " + directive + "\n")
	}
	out.WriteString("\n")
	return out.String()
}

// kindNames returns each kind kept records once, in the set's order, which
// [coverage.Set.Normalize] sorts.
func kindNames(kept coverage.Set) []string {
	var kinds []string
	for _, record := range kept.Normalize().Objects {
		if len(kinds) == 0 || kinds[len(kinds)-1] != string(record.Kind) {
			kinds = append(kinds, string(record.Kind))
		}
	}
	return kinds
}
