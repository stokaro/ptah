package chkey_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform/capability"
	"ptah.run/core/ptaherr"
	"ptah.run/internal/chkey"
)

// A quoted not is the name, alone or nested, in any case and either quote, in
// an expression, a view body, the arguments of an engine and a row policy
// filter; measured on ClickHouse 24.10 and 26.10, each of these breaks SHOW
// CREATE once stored, reads back as another expression, or fails the
// statement.
func TestQuotedNot_HappyPath(t *testing.T) {
	for _, test := range []struct{ name, expression, want string }{
		{name: "the column alone", expression: "`not`", want: "`not`"},
		{name: "in a tuple", expression: "(id, `not`)", want: "`not`"},
		{name: "in upper case", expression: "tuple(`NOT`)", want: "`NOT`"},
		{name: "a call argument", expression: "intHash32(`Not`)", want: "`Not`"},
		{name: "double quotes", expression: `(id, "not")`, want: `"not"`},
		{name: "beside an operator", expression: "`not` + 1", want: "`not`"},
		{name: "a view body", expression: "SELECT id FROM t WHERE `not` > 0", want: "`not`"},
		{name: "an alias in a view body", expression: "SELECT id AS `not`, `not` + 1 AS y FROM t", want: "`not`"},
		{name: "a table alias in a view body", expression: "SELECT x.id FROM t AS \"NOT\"", want: `"NOT"`},
		{name: "engine arguments", expression: "SummingMergeTree((`not`))", want: "`not`"},
		{name: "a double-quoted engine argument", expression: `ReplacingMergeTree("not")`, want: `"not"`},
		{name: "a row policy filter", expression: "`not` > 0", want: "`not`"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got, found := chkey.QuotedNot(test.expression)
			c.Assert(found, qt.IsTrue)
			c.Assert(got, qt.Equals, test.want)
		})
	}
}

// The operator, the function, a string and a longer name are not the column.
func TestQuotedNot_FailurePath(t *testing.T) {
	for _, test := range []struct{ name, expression string }{
		{name: "the operator", expression: "not x"},
		{name: "the function", expression: "`not`(x)"},
		{name: "a string", expression: "concat(s, 'not')"},
		{name: "a longer name", expression: "(`not_x`, `nott`)"},
		{name: "a view body that names other columns", expression: "SELECT id, 'not' AS s FROM t WHERE NOT (id > 0)"},
		{name: "no name", expression: ""},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got, found := chkey.QuotedNot(test.expression)
			c.Assert(found, qt.IsFalse)
			c.Assert(got, qt.Equals, "")
		})
	}
}

// A target below 26.11 lacks capability.StoredQuotedNot, so a quoted not in a
// stored expression is refused, with what to do on either side of the step.
func TestRefuseQuotedNot_FailurePath(t *testing.T) {
	c := qt.New(t)
	err := chkey.RefuseQuotedNot(capability.ClickHouse2510(), `the ORDER BY of table "t"`, "(id, `NOT`)")
	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	c.Assert(err, qt.ErrorMatches, "unsupported feature: ClickHouse: the ORDER BY of table \"t\" names `NOT`; "+
		"releases before 26.11 store that name as the bare word not, the NOT operator, so the statement or every later "+
		"read of the schema fails, or the definition means another expression. This run plans for a release before "+
		"26.11: for a server on 26.11 or newer, name its version with --server-version or plan against the server "+
		"itself; on an older server, rename it")
}

// An expression that names no quoted not passes on every line, and a target
// that keeps the name quoted, as 26.11 does, takes one that does.
func TestRefuseQuotedNot_HappyPath(t *testing.T) {
	c := qt.New(t)
	c.Assert(chkey.RefuseQuotedNot(capability.ClickHouse24(), `the ORDER BY of table "t"`, "(id, `and`)"), qt.IsNil)
	c.Assert(chkey.RefuseQuotedNot(capability.ClickHouse2611(), `the ORDER BY of table "t"`, "(id, `NOT`)"), qt.IsNil)
}
