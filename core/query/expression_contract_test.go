package query_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/query"
)

func TestOverRequiresFunction(t *testing.T) {
	c := qt.New(t)
	expr := query.Over(query.Add(query.Sum("a"), query.Sum("b")), query.Partition("k"))
	sql, _, err := query.RenderSelect(query.Select().From("t").Exprs(expr).Build(), "postgres")
	c.Assert(err, qt.ErrorMatches, ".*function call.*")
	c.Assert(sql, qt.Equals, "")
}

func TestPredicatesKeepTheirOperands(t *testing.T) {
	for _, tc := range []struct {
		name string
		expr query.Expression
		want string
	}{
		{"comparison", query.Add(query.Eq("a", 1), query.Value(1)), `(("a" = ?) + ?)`},
		{"in", query.Mul(query.ColExpr("b"), query.In("a", []int{1})), `("b" * ("a" IN (?)))`},
		{"null", query.Add(query.Value(2), query.IsNull("a")), `(? + ("a" IS NULL))`},
		{"not", query.Add(query.Not(query.Eq("a", 2)), query.Value(2)), `((NOT ("a" = ?)) + ?)`},
		{"nested", &query.Comparison{Left: query.ColExpr("b"), Operator: query.OpEqual, Right: query.Eq("a", 1)}, `"b" = ("a" = ?)`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			sql, _, err := query.RenderSelect(query.Select().From("t").Exprs(tc.expr).Where(query.Eq("active", true)).Build(), "sqlite")
			c.Assert(err, qt.IsNil)
			c.Assert(sql, qt.Equals, "SELECT "+tc.want+` FROM "t" WHERE "active" = ?`)
		})
	}
}
