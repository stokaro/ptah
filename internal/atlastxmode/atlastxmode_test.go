package atlastxmode_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlastxmode"
)

func TestCutNone_HappyPath(t *testing.T) {
	c := qt.New(t)
	const sql = "CREATE INDEX CONCURRENTLY i ON t (a);\n"

	written := string(atlastxmode.WithNone([]byte(sql)))
	c.Assert(written, qt.Equals, "-- atlas:txmode none\n\n"+sql)

	got, ok := atlastxmode.CutNone(written)
	c.Assert(ok, qt.IsTrue)
	c.Assert(got, qt.Equals, sql)
}

func TestCutNone_LeavesOtherText(t *testing.T) {
	tests := []struct {
		name string
		sql  string
	}{
		{name: "no header", sql: "SELECT 1;\n"},
		{name: "another mode", sql: "-- atlas:txmode file\n\nSELECT 1;\n"},
		{name: "a directive a statement follows directly", sql: "-- atlas:txmode none\nSELECT 1;\n"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got, ok := atlastxmode.CutNone(test.sql)
			c.Assert(ok, qt.IsFalse)
			c.Assert(got, qt.Equals, test.sql)
		})
	}
}
