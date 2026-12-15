package unreadkinds_test

import (
	"bytes"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/coverage"
	"ptah.run/internal/unreadkinds"
)

// A snapshot keeps only a kind the provider cannot read, derived from the
// target. Every other pairing of reason and provenance says the provider did
// not look, or that the database may hold such an object.
func TestKept(t *testing.T) {
	tests := []struct {
		name   string
		record coverage.Object
		want   bool
	}{
		{name: "unsupported, derived from the target",
			record: coverage.Object{Kind: "change_stream", Reason: coverage.Unsupported, Provenance: coverage.DerivedFromTarget}, want: true},
		{name: "not inspected, derived from the target",
			record: coverage.Object{Kind: "change_stream", Reason: coverage.NotInspected, Provenance: coverage.DerivedFromTarget}},
		{name: "unresolved, derived from the target",
			record: coverage.Object{Kind: "view", Reason: coverage.Unresolved, Provenance: coverage.DerivedFromTarget}},
		{name: "unsupported, observed",
			record: coverage.Object{Kind: "change_stream", Reason: coverage.Unsupported, Provenance: coverage.Observed}},
		{name: "unsupported, unavailable",
			record: coverage.Object{Kind: "change_stream", Reason: coverage.Unsupported, Provenance: coverage.Unavailable}},
		{name: "outside the selection, derived from the target",
			record: coverage.Object{Kind: "schema", Reason: coverage.OutsideScope, Provenance: coverage.DerivedFromTarget}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := unreadkinds.Kept(test.record)

			c.Assert(got, qt.Equals, test.want)
		})
	}
}

// Of keeps the kept records of a read, sorted, and drops the rest, such as
// the record the host makes for an access kind the provider sent no row for.
func TestOf(t *testing.T) {
	c := qt.New(t)
	read := coverage.Set{}.With(
		coverage.Object{Kind: "fixture_stream", Reason: coverage.Unsupported, Provenance: coverage.DerivedFromTarget},
		coverage.Refused(coverage.ObjectOwner),
		coverage.Object{Kind: "change_stream", Reason: coverage.Unsupported, Provenance: coverage.DerivedFromTarget},
		coverage.Object{Kind: "schema", Name: "extra", Reason: coverage.OutsideScope, Provenance: coverage.Configured},
	)

	got := unreadkinds.Of(read)

	c.Assert(got.Objects, qt.DeepEquals, []coverage.Object{
		{Kind: "change_stream", Reason: coverage.Unsupported, Provenance: coverage.DerivedFromTarget},
		{Kind: "fixture_stream", Reason: coverage.Unsupported, Provenance: coverage.DerivedFromTarget},
	})
}

// The note names each kind once, and the header writes one directive per
// record, in the spelling a document made from the read carries, followed by
// a blank line.
func TestReportAndHeader_HappyPath(t *testing.T) {
	c := qt.New(t)
	kept := unreadkinds.Of(coverage.Set{}.With(
		coverage.Object{Kind: "fixture_stream", Reason: coverage.Unsupported, Provenance: coverage.DerivedFromTarget},
		coverage.Object{Kind: "change_stream", Name: "orders", Reason: coverage.Unsupported, Provenance: coverage.DerivedFromTarget},
		coverage.Object{Kind: "change_stream", Reason: coverage.Unsupported, Provenance: coverage.DerivedFromTarget},
	))
	var note bytes.Buffer

	unreadkinds.Report(&note, kept)
	header := unreadkinds.Header(kept)

	c.Assert(note.String(), qt.Equals, "note: the checkpoint does not describe change_stream and fixture_stream objects, "+
		"which the provider cannot read on this engine: an object of those kinds the history creates is not in the file\n")
	c.Assert(header, qt.Equals, "-- ptah:not-described change_stream reason=unsupported provenance=derived-from-target\n"+
		"-- ptah:not-described change_stream reason=unsupported provenance=derived-from-target \"orders\"\n"+
		"-- ptah:not-described fixture_stream reason=unsupported provenance=derived-from-target\n\n")
}

// A read with nothing kept prints no note and writes no header, so a
// checkpoint of an ordinary engine keeps its bytes.
func TestReportAndHeader_NothingKept(t *testing.T) {
	c := qt.New(t)
	kept := unreadkinds.Of(coverage.Set{}.With(coverage.Refused(coverage.RoleMembership)))
	var note bytes.Buffer

	unreadkinds.Report(&note, kept)
	header := unreadkinds.Header(kept)

	c.Assert(note.String(), qt.Equals, "")
	c.Assert(header, qt.Equals, "")
}

// A nil diagnostics stream is no stream, and the report writes nothing.
func TestReport_NilWriter(t *testing.T) {
	c := qt.New(t)
	kept := unreadkinds.Of(coverage.Set{}.With(
		coverage.Object{Kind: "change_stream", Reason: coverage.Unsupported, Provenance: coverage.DerivedFromTarget}))

	c.Assert(func() { unreadkinds.Report(nil, kept) }, qt.Not(qt.PanicMatches), ".*")
}
