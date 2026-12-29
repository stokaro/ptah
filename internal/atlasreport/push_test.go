package atlasreport_test

import (
	"bytes"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlasreport"
)

func TestPushTemplateUsesReportFunctions(t *testing.T) {
	c := qt.New(t)
	report, err := atlasreport.PushTemplate(`{{ json . }} {{ upper .Slug }}`)
	c.Assert(err, qt.IsNil)
	var out bytes.Buffer
	c.Assert(report.Execute(&out, struct{ Slug string }{"app"}), qt.IsNil)
	c.Assert(out.String(), qt.Equals, `{"Slug":"app"} APP`)
	_, err = atlasreport.PushTemplate(`{{ missing . }}`)
	c.Assert(err, qt.ErrorMatches, `.*function "missing" not defined.*`)
}
