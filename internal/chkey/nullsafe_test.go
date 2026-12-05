package chkey_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform/capability"
	"ptah.run/core/ptaherr"
	"ptah.run/internal/chkey"
)

func TestNullSafeComparison_HappyPath(t *testing.T) {
	tests := []struct {
		name, expression, want string
	}{
		{name: "the operator", expression: "n <=> 0", want: "<=>"},
		{name: "the operator without spaces", expression: "(id, n<=>0)", want: "<=>"},
		{name: "the operator before a sign", expression: "n <=>-1", want: "<=>"},
		{name: "the words", expression: "n IS NOT DISTINCT FROM 0", want: "IS NOT DISTINCT FROM"},
		{name: "the words in lower case", expression: "if(n is not distinct from 0, 1, 2)", want: "is not distinct from"},
		{name: "the words across lines", expression: "n IS NOT\n  DISTINCT FROM 0", want: "IS NOT\n  DISTINCT FROM"},
		{name: "the function", expression: "isNotDistinctFrom(n, 0)", want: "isNotDistinctFrom"},
		{name: "the function in backticks", expression: "`isNotDistinctFrom`(n, 0)", want: "`isNotDistinctFrom`"},
		{name: "after a string that holds it", expression: "concat('<=>', toString(n <=> 0))", want: "<=>"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got, found := chkey.NullSafeComparison(test.expression)
			c.Assert(found, qt.IsTrue)
			c.Assert(got, qt.Equals, test.want)
		})
	}
}

func TestNullSafeComparison_FailurePath(t *testing.T) {
	tests := []struct {
		name, expression string
	}{
		{name: "no expression", expression: ""},
		{name: "an ordinary comparison", expression: "n <= 0 OR n >= 1"},
		{name: "the characters apart", expression: "n < = > 0"},
		{name: "a string literal", expression: "'a <=> b IS NOT DISTINCT FROM c'"},
		{name: "a comment", expression: "n -- <=> 0\n + 1"},
		{name: "IS DISTINCT FROM", expression: "n IS DISTINCT FROM 0"},
		{name: "isDistinctFrom", expression: "isDistinctFrom(n, 0)"},
		{name: "a column named like the function", expression: "isNotDistinctFrom + 1"},
		{name: "the function name in another case", expression: "ISNOTDISTINCTFROM(n, 0)"},
		{name: "IS NOT NULL", expression: "n IS NOT NULL"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got, found := chkey.NullSafeComparison(test.expression)
			c.Assert(found, qt.IsFalse)
			c.Assert(got, qt.Equals, "")
		})
	}
}

func TestRefuseNullSafeComparison_HappyPath(t *testing.T) {
	tests := []struct {
		name       string
		caps       capability.Capabilities
		expression string
	}{
		{name: "25.10 and newer", caps: capability.ClickHouse2510(), expression: "n <=> 0"},
		{name: "no comparison below 25.10", caps: capability.ClickHouse24(), expression: "ifNull(n, 0)"},
		{name: "no comparison on the zero set", caps: capability.Capabilities{}, expression: "isNull(n)"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(chkey.RefuseNullSafeComparison(test.caps, `the ORDER BY of table "t"`, test.expression), qt.IsNil)
		})
	}
}

func TestRefuseNullSafeComparison_FailurePath(t *testing.T) {
	const want = "unsupported feature: ClickHouse: the ORDER BY of table \"t\" holds the null-safe comparison <=>, " +
		"which ClickHouse 25.10 and newer evaluate outside JOIN ON; an older server accepts the statement and then refuses " +
		"every row with `Function isNotDistinctFrom can be used only in the JOIN ON section`. This run plans for a " +
		"release before 25.10: for a server on 25.10 or newer, name its version with --server-version or plan " +
		"against the server itself; on an older server, write the comparison with ifNull or isNull"
	tests := []struct {
		name string
		caps capability.Capabilities
	}{
		{name: "24.10", caps: capability.ClickHouse24()},
		{name: "24.11 through 25.9", caps: capability.ClickHouse2411()},
		{name: "a set without the key", caps: capability.ClickHouse2510().With(capability.StoredNullSafeComparison, false)},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			err := chkey.RefuseNullSafeComparison(test.caps, `the ORDER BY of table "t"`, "(id, n <=> 0)")
			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err.Error(), qt.Equals, want)
		})
	}
}
