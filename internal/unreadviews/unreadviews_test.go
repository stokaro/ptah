package unreadviews_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/ptaherr"
	"ptah.run/internal/unreadviews"
)

// TestReported_HappyPath writes nothing for a read with no unread view, one
// line for one, and one line per view for several, and answers the read
// without them.
func TestReported_HappyPath(t *testing.T) {
	tests := []struct {
		name  string
		views []catalog.UnreadView
		want  string
	}{
		{"no unread view", nil, ""},
		{"one view", []catalog.UnreadView{{Schema: "dbo", Name: "ve", Reason: "it is created WITH ENCRYPTION"}},
			"note: 1 view this read holds no definition of, which no statement below creates: dbo.ve: it is created WITH ENCRYPTION\n"},
		{"two views", []catalog.UnreadView{{Schema: "dbo", Name: "a", Reason: "first"}, {Name: "b", Reason: "second"}},
			"note: 2 views this read holds no definition of, which no statement below creates:\n  dbo.a: first\n  b: second\n"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			var out strings.Builder
			read := &catalog.Database{UnreadViews: test.views, Views: []catalog.View{{Name: "kept"}}}

			reported := unreadviews.Reported(&out, read)

			c.Assert(out.String(), qt.Equals, test.want)
			c.Assert(reported.UnreadViews, qt.HasLen, 0)
			c.Assert(reported.Views, qt.DeepEquals, []catalog.View{{Name: "kept"}})
			c.Assert(read.UnreadViews, qt.DeepEquals, test.views)
		})
	}
}

// TestReportedWith_SaysWhatTheReportLacks holds the note of a report that is
// not a schema document to the clause its caller gives, which says what the
// report leaves out for each view, and answers the read without the views.
func TestReportedWith_SaysWhatTheReportLacks(t *testing.T) {
	c := qt.New(t)
	var out strings.Builder
	read := &catalog.Database{UnreadViews: []catalog.UnreadView{{Schema: "dbo", Name: "ve", Reason: "it is created WITH ENCRYPTION"}}}

	reported := unreadviews.ReportedWith(&out, read, "whose body and grants this report does not analyze")

	c.Assert(out.String(), qt.Equals, "note: 1 view this read holds no definition of, whose body and grants this report "+
		"does not analyze: dbo.ve: it is created WITH ENCRYPTION\n")
	c.Assert(reported.UnreadViews, qt.HasLen, 0)
	c.Assert(read.UnreadViews, qt.HasLen, 1)
}

// TestReported_NilInputs writes nothing for a nil stream or read, answers the
// read without its views for a nil stream, and does not panic.
func TestReported_NilInputs(t *testing.T) {
	c := qt.New(t)
	var out strings.Builder

	silent := unreadviews.Reported(nil, &catalog.Database{UnreadViews: []catalog.UnreadView{{Name: "v", Reason: "reason"}}})
	none := unreadviews.Reported(&out, nil)

	c.Assert(silent.UnreadViews, qt.HasLen, 0)
	c.Assert(none, qt.IsNil)
	c.Assert(out.String(), qt.Equals, "")
}

// TestRefusal_HappyPath answers nil for a read that holds no unread view.
func TestRefusal_HappyPath(t *testing.T) {
	c := qt.New(t)

	c.Assert(unreadviews.Refusal(&catalog.Database{Views: []catalog.View{{Name: "v"}}}, "sqlserver"), qt.IsNil)
	c.Assert(unreadviews.Refusal(nil, "sqlserver"), qt.IsNil)
}

// TestRefusal_FailurePath names the one view, or every view, with its reason.
func TestRefusal_FailurePath(t *testing.T) {
	tests := []struct {
		name  string
		views []catalog.UnreadView
		want  string
	}{
		{"one view", []catalog.UnreadView{{Schema: "dbo", Name: "ve", Reason: "it is encrypted"}},
			`(?s).*the read holds no definition of view dbo\.ve: it is encrypted\. A comparison cannot tell whether the view ` +
				`matches the desired schema, and a schema, checkpoint or model made from the read would leave it out, so the command ` +
				`refuses the read; exclude it from the run where the command takes a selection`},
		{"two views", []catalog.UnreadView{{Schema: "dbo", Name: "ve", Reason: "it is encrypted"}, {Schema: "rpt", Name: "vh", Reason: "it is hidden"}},
			`(?s).*the read holds no definition of 2 views: dbo\.ve: it is encrypted; rpt\.vh: it is hidden\. A comparison cannot tell ` +
				`whether these views match the desired schema, and a schema, checkpoint or model made from the read would leave them out, ` +
				`so the command refuses the read; exclude them from the run where the command takes a selection`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := unreadviews.Refusal(&catalog.Database{UnreadViews: test.views}, "sqlserver")

			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, test.want)
		})
	}
}
