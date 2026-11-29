package chsource_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ptaherr"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/parser"
)

// A projection in a ClickHouse table's column list is refused by name, as
// SHOW CREATE TABLE prints one. Ptah models no declared projection, and read
// as a table element no owner claims, it was a column named PROJECTION.
func TestSQLProjection_FailurePath(t *testing.T) {
	for _, test := range []struct{ name, element string }{
		{name: "a projection with ORDER BY", element: "PROJECTION p (SELECT v ORDER BY v)"},
		{name: "a projection with GROUP BY", element: "PROJECTION totals (SELECT id, sum(v) GROUP BY id)"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			sql := "CREATE TABLE t (id Int32, v Int32, " + test.element + ") ENGINE = MergeTree ORDER BY id;"

			statements, err := parser.NewParser(sql, parser.WithDialect("clickhouse"), parser.WithSQL(builtintest.Runtime().SQL())).Parse()

			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, `(?s).*table t declares PROJECTION \w+; Ptah models no declared ClickHouse projection.*`)
			c.Assert(statements, qt.IsNil)
		})
	}
}
