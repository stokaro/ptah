package unreadviews_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/internal/unreadviews"
)

// TestReport_HappyPath writes nothing for a read with no unread view, one
// line for one, and one line per view for several.
func TestReport_HappyPath(t *testing.T) {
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

			unreadviews.Report(&out, &catalog.Database{UnreadViews: test.views})

			c.Assert(out.String(), qt.Equals, test.want)
		})
	}
}

// TestReport_NilInputs writes nothing for a nil stream or read and does not
// panic.
func TestReport_NilInputs(t *testing.T) {
	c := qt.New(t)
	unreadviews.Report(nil, &catalog.Database{UnreadViews: []catalog.UnreadView{{Name: "v", Reason: "reason"}}})
	var out strings.Builder

	unreadviews.Report(&out, nil)

	c.Assert(out.String(), qt.Equals, "")
}
