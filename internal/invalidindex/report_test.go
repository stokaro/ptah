package invalidindex_test

import (
	"bytes"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/internal/invalidindex"
)

func TestReportDescribed(t *testing.T) {
	t.Run("one line for each invalid index", func(t *testing.T) {
		c := qt.New(t)
		var out bytes.Buffer

		invalidindex.ReportDescribed(&out, &catalog.Database{Indexes: []catalog.Index{
			{Name: "ub", TableName: "t", Schema: "app", Invalid: true},
			{Name: "ok", TableName: "t"},
			{Name: "ua", TableName: "t", Invalid: true},
		}})

		c.Assert(out.String(), qt.Equals, "warning: index app.t.ub is invalid, so the server does not use it: "+
			"a concurrent build of it failed, or is still running in another session\n"+
			"warning: index t.ua is invalid, so the server does not use it: "+
			"a concurrent build of it failed, or is still running in another session\n")
	})
	t.Run("nothing to write to, and nothing to say", func(t *testing.T) {
		c := qt.New(t)
		var out bytes.Buffer

		invalidindex.ReportDescribed(nil, &catalog.Database{Indexes: []catalog.Index{{Name: "ua", Invalid: true}}})
		invalidindex.ReportDescribed(&out, nil)
		invalidindex.ReportDescribed(&out, &catalog.Database{Indexes: []catalog.Index{{Name: "ok", TableName: "t"}}})

		c.Assert(out.String(), qt.Equals, "")
	})
}

func TestReportReplaced(t *testing.T) {
	c := qt.New(t)
	var out bytes.Buffer

	invalidindex.ReportReplaced(&out, []difftypes.IndexRef{{Name: "ua", TableName: "public.t"}})
	invalidindex.ReportReplaced(nil, []difftypes.IndexRef{{Name: "ua", TableName: "public.t"}})

	c.Assert(out.String(), qt.Equals, "warning: index public.t.ua is invalid, so it does not satisfy its declaration and is "+
		"dropped and built again: a concurrent build of it failed, or is still running in another session; "+
		"let a running build finish before you apply\n")
}
