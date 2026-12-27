package enumrebuild_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/enumrebuild"
)

// TestReadsColumn pins which names of an expression are the column status: a
// refusal that takes another one for it stops a plan the server would run.
func TestReadsColumn(t *testing.T) {
	tests := []struct {
		name, expression string
		want             bool
	}{
		{name: "the column", expression: "(status = 'a'::status)", want: true},
		{name: "a qualified column", expression: "new.status IS NOT NULL", want: true},
		{name: "a quoted column", expression: `(orders."status" = 'a')`, want: true},
		{name: "another letter case", expression: "STATUS = 'a'", want: true},
		{name: "an argument of a function of its name", expression: "status(status)", want: true},
		{name: "the last name", expression: "a < status", want: true},
		{name: "no expression", expression: ""},
		{name: "a function", expression: "status(id)"},
		{name: "a function of a schema", expression: "app.status(id)"},
		{name: "a type", expression: "'a'::status IS NOT NULL"},
		{name: "a type of a schema", expression: "id::app.status IS NOT NULL"},
		{name: "a type of CockroachDB's cast", expression: "'a':::public.status = 'b'"},
		{name: "a type in a cast in words", expression: "CAST(id AS status) IS NOT NULL"},
		{name: "a collation", expression: `name COLLATE "status" > 'a'`},
		{name: "a named argument", expression: "f(status => 1)"},
		{name: "an attribute of a composite value", expression: "(place).status = 'a'"},
		{name: "a table", expression: "status.id = 1"},
		{name: "a string", expression: "name = 'status'"},
		{name: "a quoted name in another letter case", expression: `"Status" = 'a'`},
		{name: "a column of another table in a subquery", expression: "EXISTS (SELECT 1 FROM members m WHERE m.status = 'active')"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(enumrebuild.ReadsColumn(test.expression, []string{"status"}), qt.Equals, test.want)
		})
	}
}
