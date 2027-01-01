package generator_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/internal/builtintest"
	"ptah.run/migration/generator"
	"ptah.run/migration/schemadiff"
)

// oracleKeyRemovalPlan plans taking the primary key Oracle named from T.ID,
// declaring the column nullable, and the rollback of that change. ownNotNull
// states whether the column holds a NOT NULL of its own beside the key, as
// Oracle's reader tells the two apart. It answers the rollback's statements.
func oracleKeyRemovalPlan(c *qt.C, ownNotNull bool) string {
	c.Helper()
	runtime := builtintest.Runtime()
	current := &catalog.Database{
		StoredNames: true,
		Tables: []catalog.Table{{Name: "T", Columns: []catalog.Column{
			{Name: "ID", DataType: "NUMBER(10)", IsNullable: "NO", IsPrimaryKey: true, NotNullFromKey: !ownNotNull},
		}}},
	}
	desired := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "T", Name: "t"}},
		Fields: []schemamodel.Field{{StructName: "T", Name: "id", Type: "NUMBER(10)", Nullable: true}},
	}
	caps := capability.Oracle23()
	diff := must.Must(schemadiff.CompareWithDatabaseInfo(c.Context(), desired, current,
		catalog.ServerInfo{Dialect: platform.Oracle, Capabilities: caps}, nil, runtime))
	plan, err := generator.PlanBidirectionalSchemaDiff(c.Context(), generator.BidirectionalSchemaPlanOptions{
		Runtime: runtime, Diff: diff, DesiredSchema: desired, CurrentSchema: current, Dialect: platform.Oracle, Capabilities: caps,
	})
	c.Assert(err, qt.IsNil)
	reverse, err := builtin.RenderSQL(platform.Oracle, plan.Reverse.Nodes...)
	c.Assert(err, qt.IsNil)
	return reverse
}

// The rollback of a change that takes away the key a column was NOT NULL
// through, and nothing else, adds the key back and leaves the NOT NULL to it.
// A MODIFY (ID NOT NULL) ahead of the key gives the column a NOT NULL
// constraint of its own, which the table did not hold before the change
// (stokaro/ptah#6920).
func TestPlanBidirectionalSchemaDiff_OracleRollbackLeavesNotNullToTheKey(t *testing.T) {
	c := qt.New(t)

	reverse := oracleKeyRemovalPlan(c, false)

	c.Assert(reverse, qt.Contains, "PRIMARY KEY (ID)")
	c.Assert(reverse, qt.Not(qt.Contains), "NOT NULL")
	c.Assert(reverse, qt.Not(qt.Contains), "MODIFY")
}

// The control: a column that held a NOT NULL of its own beside the key gets it
// back from the rollback, since adding the key back does not restore it.
func TestPlanBidirectionalSchemaDiff_OracleRollbackRestoresAColumnsOwnNotNull(t *testing.T) {
	c := qt.New(t)

	reverse := oracleKeyRemovalPlan(c, true)

	c.Assert(reverse, qt.Contains, "PRIMARY KEY (ID)")
	c.Assert(reverse, qt.Contains, "MODIFY (ID NUMBER(10) NOT NULL)")
}
