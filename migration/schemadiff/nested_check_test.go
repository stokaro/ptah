package schemadiff_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/migration/schemadiff"
)

// nestedCheck writes 40 levels of IN over a list of one around innermost.
func nestedCheck(innermost string) string {
	return strings.Repeat("b IN (", 40) + innermost + strings.Repeat(")", 40)
}

// nestedCheckPlan compares q with the CHECK ck over declared with q holding ck
// over held, on dialect, and returns how many constraints the plan changes.
func nestedCheckPlan(c *qt.C, dialect, declared, held string) int {
	desired := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "q", Name: "q"}},
		Fields: []schemamodel.Field{
			{StructName: "q", Name: "n", Type: "int", Nullable: true}, {StructName: "q", Name: "b", Type: "int", Nullable: true},
		},
		Constraints: []schemamodel.Constraint{{StructName: "q", Name: "ck", Type: "CHECK", Table: "q", CheckExpression: declared}},
	}
	current := &catalog.Database{
		Tables: []catalog.Table{{Name: "q", Type: "TABLE", Columns: []catalog.Column{
			{Name: "n", DataType: "int", ColumnType: "int", UDTName: "int4", IsNullable: "YES"},
			{Name: "b", DataType: "int", ColumnType: "int", UDTName: "int4", IsNullable: "YES"},
		}}},
		Constraints: []catalog.Constraint{{Name: "ck", TableName: "q", Type: "CHECK", CheckClause: new(held)}},
	}
	diff, err := schemadiff.CompareWithDatabaseInfo(c.Context(), desired, current, serverOf(dialect), nil, must.Must(builtin.New()))
	c.Assert(err, qt.IsNil)
	return len(diff.ConstraintsAdded) + len(diff.ConstraintsRemoved)
}

// TestCompareWithDatabaseInfo_ADeeplyNestedCheck compares conditions with 40
// nested IN lists of one element. A reader that reads each operand twice does
// not finish: the work doubles with every level.
func TestCompareWithDatabaseInfo_ADeeplyNestedCheck(t *testing.T) {
	for _, dialect := range []string{"mysql", "mariadb", "postgres", "clickhouse"} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)

			same := nestedCheckPlan(c, dialect, nestedCheck("n = 1"), nestedCheck("(n = 1)"))
			changed := nestedCheckPlan(c, dialect, nestedCheck("n = 1"), nestedCheck("n = 2"))

			c.Assert(same, qt.Equals, 0)
			c.Assert(changed, qt.Equals, 2)
		})
	}
}
