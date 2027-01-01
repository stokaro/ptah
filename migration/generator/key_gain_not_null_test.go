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

// keyGainPlan plans making the nullable column t.id the table's key on dialect,
// and the rollback of that change. stored is how the database reports the
// table's and the column's names, and typ the column's type. It answers the
// forward and the rollback statements.
func keyGainPlan(c *qt.C, dialect string, caps capability.Capabilities, stored [2]string, typ string) (forward, reverse string) {
	c.Helper()
	runtime := builtintest.Runtime()
	current := &catalog.Database{
		StoredNames: true,
		Tables: []catalog.Table{{Name: stored[0], Columns: []catalog.Column{
			{Name: stored[1], DataType: typ, IsNullable: "YES"},
		}}},
	}
	desired := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "T", Name: "t"}},
		Fields: []schemamodel.Field{{StructName: "T", Name: "id", Type: typ, Primary: true}},
	}
	diff := must.Must(schemadiff.CompareWithDatabaseInfo(c.Context(), desired, current,
		catalog.ServerInfo{Dialect: dialect, Capabilities: caps}, nil, runtime))
	plan, err := generator.PlanBidirectionalSchemaDiff(c.Context(), generator.BidirectionalSchemaPlanOptions{
		Runtime: runtime, Diff: diff, DesiredSchema: desired, CurrentSchema: current, Dialect: dialect, Capabilities: caps,
	})
	c.Assert(err, qt.IsNil)
	forward, err = builtin.RenderSQL(dialect, plan.Forward.Nodes...)
	c.Assert(err, qt.IsNil)
	reverse, err = builtin.RenderSQL(dialect, plan.Reverse.Nodes...)
	c.Assert(err, qt.IsNil)
	return forward, reverse
}

// On Oracle the key a plan adds makes the column NOT NULL by itself, so the
// plan states no NOT NULL of its own: a MODIFY (id NOT NULL) ahead of the key
// leaves a server-named check beside it (stokaro/ptah#7053). The rollback drops
// the key, which makes the column nullable again, and a MODIFY (id NULL) after
// that answers ORA-01451.
func TestPlanBidirectionalSchemaDiff_OracleLeavesAnAddedKeysNotNullToTheKey(t *testing.T) {
	c := qt.New(t)

	forward, reverse := keyGainPlan(c, platform.Oracle, capability.Oracle23(), [2]string{"T", "ID"}, "NUMBER(10)")

	c.Assert(forward, qt.Contains, "ALTER TABLE t ADD CONSTRAINT t_pkey PRIMARY KEY (id);")
	c.Assert(forward, qt.Not(qt.Contains), "NOT NULL")
	c.Assert(forward, qt.Not(qt.Contains), "MODIFY")
	c.Assert(reverse, qt.Contains, "ALTER TABLE t DROP CONSTRAINT t_pkey;")
	c.Assert(reverse, qt.Not(qt.Contains), "MODIFY")
}

// The control: where the key keeps no NOT NULL apart from the column's, the
// plan still states the NOT NULL ahead of the key, as SQL Server requires
// (Msg 8111), and the rollback makes the column nullable with a statement of
// its own, since dropping the key leaves the column NOT NULL there.
func TestPlanBidirectionalSchemaDiff_KeyGainStatesNotNullWhereTheKeyDoesNotOwnIt(t *testing.T) {
	tests := []struct {
		name        string
		dialect     string
		caps        capability.Capabilities
		wantForward string
		wantReverse string
	}{
		{
			name:        "mysql",
			dialect:     platform.MySQL,
			caps:        capability.MySQL84(),
			wantForward: "ALTER TABLE `t` MODIFY COLUMN `id` int NOT NULL;",
			wantReverse: "ALTER TABLE `t` MODIFY COLUMN `id` int;",
		},
		{
			name:        "sqlserver",
			dialect:     platform.SQLServer,
			caps:        capability.SQLServer2022(),
			wantForward: "ALTER TABLE [t] ALTER COLUMN [id] int NOT NULL;",
			wantReverse: "ALTER TABLE [t] ALTER COLUMN [id] int NULL;",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			forward, reverse := keyGainPlan(c, test.dialect, test.caps, [2]string{"t", "id"}, "int")

			c.Assert(forward, qt.Contains, test.wantForward)
			c.Assert(reverse, qt.Contains, test.wantReverse)
		})
	}
}

// On SQL Server a plan that drops the primary key of t and lets its column id
// take NULL drops the key first, so the key stands in the way of nothing: the
// refusal of a column change under a key leaves out a key the plan drops ahead
// of the column changes. Refused, the change could only be made in two
// migrations, and the rollback of a key gain, which has the same shape, could
// not be planned at all.
func TestPlanBidirectionalSchemaDiff_SQLServerKeyLossLetsTheColumnTakeNull(t *testing.T) {
	c := qt.New(t)
	current := &catalog.Database{
		Tables: []catalog.Table{{Name: "t", Columns: []catalog.Column{
			{Name: "id", DataType: "int", IsNullable: "NO", IsPrimaryKey: true},
			{Name: "n", DataType: "int", IsNullable: "YES"},
		}}},
		Constraints: []catalog.Constraint{{Name: "t_pk", TableName: "t", Type: "PRIMARY KEY", ColumnName: "id", ColumnNames: []string{"id"}}},
	}
	desired := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "T", Name: "t"}},
		Fields: []schemamodel.Field{
			{StructName: "T", Name: "id", Type: "int", Nullable: true},
			{StructName: "T", Name: "n", Type: "int", Nullable: true},
		},
	}

	plan := planBothWays(c, platform.SQLServer, desired, current)

	c.Assert(columnChangeStatements(plan.Forward.Nodes), qt.DeepEquals, []string{"drop t_pk", "alter id"})
	c.Assert(columnChangeStatements(plan.Reverse.Nodes), qt.DeepEquals, []string{"alter id", "add t_pk"})
}
