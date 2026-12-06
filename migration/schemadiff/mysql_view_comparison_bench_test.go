package schemadiff_test

import (
	"fmt"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/migration/schemadiff"
)

// BenchmarkMySQLViewComparison measures the comparison of one large view
// against the body the server stores for it, in the shapes whose spelling
// the expression and call folds rewrite once for each place they occur: a
// reporting view of 400 conditional sums, about 21 KB, 2000 subtractions,
// 1000 SUBSTRING calls and 1000 select items in parentheses. The folds read
// a body in passes, each one reading of the body, and a body takes as many
// passes as its rewrites nest deep, so the cost grows with the size of the
// body rather than with its square. A view of 1000 differences ordered by
// the name of each, held as MariaDB 12.3 stores it with each difference in
// the ORDER BY, measures the reading of an ORDER BY item as the name the
// select list gives its expression, which spells each expression once.
//
// Each held body is the spelling MySQL 26.10 or MariaDB 12.3 stores for one
// item of the shape, repeated. modified is the number of views the comparison
// plans: MySQL writes each operand of the reporting view's CASE in
// parentheses, which no fold reads, so that view is replaced.
func BenchmarkMySQLViewComparison(b *testing.B) {
	for _, shape := range []struct {
		name, dialect, declared, held string
		declaredOrder, heldOrder      string
		count, modified               int
	}{
		{
			name: "reporting view", dialect: "mysql", count: 400, modified: 1,
			declared: "SUM(CASE WHEN a > %[1]d THEN b - x ELSE 0 END) AS s%[1]d",
			held:     "sum((case when (`t`.`a` > %[1]d) then (`t`.`b` - `t`.`x`) else 0 end)) AS `s%[1]d`",
		},
		{
			name: "subtractions", dialect: "mariadb", count: 2000,
			declared: "a - b AS c%[1]d",
			held:     "`t`.`a` - `t`.`b` AS `c%[1]d`",
		},
		{
			name: "SUBSTRING calls", dialect: "mysql", count: 1000,
			declared: "SUBSTRING(s FROM 2) AS c%[1]d",
			held:     "substr(`t`.`s`,2) AS `c%[1]d`",
		},
		{
			name: "select items in parentheses", dialect: "mysql", count: 1000,
			declared: "(a) AS c%[1]d",
			held:     "`t`.`a` AS `c%[1]d`",
		},
		{
			name: "ordered by given names", dialect: "mariadb", count: 1000,
			declared:      "a - %[1]d AS c%[1]d",
			held:          "`t`.`a` - %[1]d AS `c%[1]d`",
			declaredOrder: " ORDER BY " + repeatedItems("c%[1]d", 1000, ", "),
			heldOrder:     " order by " + repeatedItems("`t`.`a` - %[1]d", 1000, ","),
		},
	} {
		b.Run(shape.name, func(b *testing.B) {
			c := qt.New(b)
			desired, held := mysqlBenchmarkViewBodies(
				"SELECT "+repeatedItems(shape.declared, shape.count, ", ")+" FROM t"+shape.declaredOrder,
				"select "+repeatedItems(shape.held, shape.count, ",")+" from `t`"+shape.heldOrder,
			)
			options := mysqlLocalOptions(shape.dialect)
			engine := must.Must(builtin.New())
			diff, err := schemadiff.CompareWithOptions(b.Context(), desired, held, options, engine)
			c.Assert(err, qt.IsNil)
			c.Assert(diff.ViewsModified, qt.HasLen, shape.modified)

			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				_, _ = schemadiff.CompareWithOptions(b.Context(), desired, held, options, engine)
			}
		})
	}
}

// mysqlBenchmarkViewBodies is [mysqlLocalViewBodies] with the table the
// bodies read declared: t (id, a, b, x, s).
func mysqlBenchmarkViewBodies(declared, held string) (*schemamodel.Database, *catalog.Database) {
	desired, current := mysqlLocalViewBodies(declared, held)
	desired.Tables = []schemamodel.Table{{StructName: "T", Name: "t"}}
	desired.Fields = []schemamodel.Field{
		{StructName: "T", Name: "id", Type: "INT", Primary: true},
		{StructName: "T", Name: "a", Type: "INT", Nullable: true},
		{StructName: "T", Name: "b", Type: "INT", Nullable: true},
		{StructName: "T", Name: "x", Type: "INT", Nullable: true},
		{StructName: "T", Name: "s", Type: "VARCHAR(20)", Nullable: true},
	}
	return desired, current
}

// repeatedItems is item, a format whose one argument is the item's number,
// written for each number from 1 to count and joined by separator.
func repeatedItems(item string, count int, separator string) string {
	items := make([]string, count)
	for i := range items {
		items[i] = fmt.Sprintf(item, i+1)
	}
	return strings.Join(items, separator)
}
