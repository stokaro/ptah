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
		{name: "a semicolon behind it", body: "SELECT id FROM t WITH CHECK OPTION ; -- rows\n", query: "SELECT id FROM t", check: true},
		{name: "a semicolon and no clause", body: "SELECT id FROM t;", query: "SELECT id FROM t;"},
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

func TestWithoutName(t *testing.T) {
	tests := []struct {
		name, body, want string
		named            bool
	}{
		{name: "a name", body: "SELECT id FROM t WITH CHECK OPTION CONSTRAINT v_ck", want: "SELECT id FROM t WITH CHECK OPTION", named: true},
		{name: "a quoted name and a comment", body: "SELECT id FROM t WITH CHECK OPTION CONSTRAINT \"vCk\" -- rows", want: "SELECT id FROM t WITH CHECK OPTION", named: true},
		{name: "a name and a semicolon", body: "SELECT id FROM t WITH CHECK OPTION CONSTRAINT v_ck;", want: "SELECT id FROM t WITH CHECK OPTION", named: true},
		{name: "no name", body: "SELECT id FROM t WITH CHECK OPTION", want: "SELECT id FROM t WITH CHECK OPTION"},
		{name: "READ ONLY with a name", body: "SELECT id FROM t WITH READ ONLY CONSTRAINT v_ro", want: "SELECT id FROM t WITH READ ONLY CONSTRAINT v_ro"},
		{name: "an alias", body: "SELECT id constraint x FROM t", want: "SELECT id constraint x FROM t"},
		{name: "nothing", body: "", want: ""},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got, named := viewcheck.WithoutName(test.body, "oracle")
			c.Assert(got, qt.Equals, test.want)
			c.Assert(named, qt.Equals, test.named)
		})
	}
}
