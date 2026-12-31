package chschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dialect/clickhouse/chschema"
)

// ClickHouse reads a backslash inside a backquoted name as an escape, so a name
// that holds one is written with two. A single one before the letter t names a
// tab, and one at the end leaves the quote open.
func TestViewTarget_Clause(t *testing.T) {
	tests := []struct {
		name   string
		target chschema.ViewTarget
		want   string
	}{
		{"a table", chschema.ViewTarget{Table: "dst"}, "TO `dst`"},
		{"a table of a database", chschema.ViewTarget{Schema: "archive", Table: "my dst"}, "TO `archive`.`my dst`"},
		{"a backtick", chschema.ViewTarget{Schema: "a`b", Table: "c`d"}, "TO `a``b`.`c``d`"},
		{"a backslash in the table", chschema.ViewTarget{Table: `a\tb`}, "TO `a\\\\tb`"},
		{"a backslash in the database", chschema.ViewTarget{Schema: `a\tb`, Table: "dst"}, "TO `a\\\\tb`.`dst`"},
		{"a backslash at the end", chschema.ViewTarget{Schema: `a\`, Table: `b\`}, "TO `a\\\\`.`b\\\\`"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(test.target.Clause(), qt.Equals, test.want)
		})
	}
}
