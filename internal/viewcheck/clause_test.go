package viewcheck_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/viewcheck"
)

func TestSplit(t *testing.T) {
	tests := []struct {
		name  string
		body  string
		query string
		check bool
		local bool
	}{
		{name: "no clause", body: "SELECT id FROM t", query: "SELECT id FROM t"},
		{name: "the clause", body: "SELECT id FROM t\nwith  check /* c */ option", query: "SELECT id FROM t", check: true},
		{name: "the cascaded level", body: "SELECT id FROM t WITH CASCADED CHECK OPTION", query: "SELECT id FROM t", check: true},
		{name: "the local level", body: "SELECT id FROM t WITH LOCAL CHECK OPTION", query: "SELECT id FROM t", check: true, local: true},
		{name: "another clause", body: "SELECT id FROM t WITH READ ONLY", query: "SELECT id FROM t WITH READ ONLY"},
		{name: "the words in a string", body: "SELECT 'WITH CHECK OPTION' FROM t", query: "SELECT 'WITH CHECK OPTION' FROM t"},
		{name: "the clause of a subquery", body: "SELECT id FROM (SELECT id FROM t WITH CHECK OPTION)", query: "SELECT id FROM (SELECT id FROM t WITH CHECK OPTION)"},
		{name: "a column named option", body: `SELECT "WITH", check, option`, query: `SELECT "WITH", check, option`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			query, check, local := viewcheck.Split(test.body, "oracle")
			c.Assert(query, qt.Equals, test.query)
			c.Assert(check, qt.Equals, test.check)
			c.Assert(local, qt.Equals, test.local)
		})
	}
}
