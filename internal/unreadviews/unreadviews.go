// Package unreadviews decides what happens to the views a read found and
// holds no definition of, such as a SQL Server view created WITH ENCRYPTION.
// The read keeps them in [ptah.run/catalog.Database.UnreadViews], and nothing
// made from the read can describe them, so the default is to refuse:
// [Refusal] is what every consumer returns while the list is not empty, and
// the conversion of a read into a desired schema, the comparison's current
// side and every command built on either call it. A consumer that only reads
// and reports, and writes nothing derived from the database, opts out with
// [Reported] or [ReportedWith], which print a note in place of the refusal.
package unreadviews

import (
	"fmt"
	"io"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/ptaherr"
)

// Refusal answers the error that refuses a read still holding a view it has
// no definition of, naming every such view with the reader's reason, and nil
// for a read that holds none or a nil read. dialect names the engine in the
// [ptaherr.CapabilityError] it answers, whose Err is
// [ptaherr.ErrUnsupportedFeature].
//
// A comparison cannot tell whether such a view matches a declaration, and a
// schema made from the read would leave it out: a plan would drop it or
// create it again, and a checkpoint or generated model would lose it. So the
// refusal stands until the run's selection leaves the view out, or the
// connection can read it.
func Refusal(schema *catalog.Database, dialect string) error {
	if schema == nil || len(schema.UnreadViews) == 0 {
		return nil
	}
	first := schema.UnreadViews[0]
	subject := "view " + first.QualifiedName()
	held := subject + ": " + first.Reason
	views, them := "the view matches", "it"
	if len(schema.UnreadViews) > 1 {
		subject = fmt.Sprintf("%d views", len(schema.UnreadViews))
		held = subject + ": " + entries(schema.UnreadViews, "; ")
		views, them = "these views match", "them"
	}
	return &ptaherr.CapabilityError{
		Dialect: dialect, Feature: subject, Err: ptaherr.ErrUnsupportedFeature,
		Message: fmt.Sprintf("the read holds no definition of %s. A comparison cannot tell whether %s "+
			"the desired schema, and a schema, checkpoint or model made from the read would leave %s out, so the command "+
			"refuses the read; exclude %s from the run where the command takes a selection",
			held, views, them, them),
	}
}

// Reported writes one note naming each view the read holds no definition of,
// with the reader's reason, and answers the read without them, for a consumer
// that only reads and reports a schema document: the note says no statement
// below creates the view. It is [ReportedWith] with that clause.
func Reported(w io.Writer, schema *catalog.Database) *catalog.Database {
	return ReportedWith(w, schema, "which no statement below creates")
}

// ReportedWith writes one note naming each view the read holds no definition
// of, with the reader's reason, and answers the read without them, for a
// consumer that only reads and reports. lacks completes "1 view this read
// holds no definition of," and says what the report leaves out for each
// view: "whose body and grants this report does not analyze". It answers
// schema itself when the read holds none, and a shallow copy otherwise;
// schema is not modified. One view fits on the note's line; several follow
// it, one per line.
//
// w may be nil, which is how the read surfaces spell "no diagnostics stream".
// Write errors are dropped: a diagnostic that fails to print must not fail a
// read that succeeded.
func ReportedWith(w io.Writer, schema *catalog.Database, lacks string) *catalog.Database {
	if schema == nil || len(schema.UnreadViews) == 0 {
		return schema
	}
	if w != nil {
		if len(schema.UnreadViews) == 1 {
			_, _ = fmt.Fprintf(w, "note: 1 view this read holds no definition of, %s: %s\n",
				lacks, entries(schema.UnreadViews, ""))
		} else {
			_, _ = fmt.Fprintf(w, "note: %d views this read holds no definition of, %s:\n  %s\n",
				len(schema.UnreadViews), lacks, entries(schema.UnreadViews, "\n  "))
		}
	}
	reported := *schema
	reported.UnreadViews = nil
	return &reported
}

// entries joins "schema.view: reason" for each view with separator.
func entries(views []catalog.UnreadView, separator string) string {
	parts := make([]string, 0, len(views))
	for _, view := range views {
		parts = append(parts, view.QualifiedName()+": "+view.Reason)
	}
	return strings.Join(parts, separator)
}
