package generator_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/migration/generator"
	"ptah.run/migration/schemadiff"
)

// serverNamedCheckBeside is [serverNamedCheck] beside the views, tables,
// functions, sequences and triggers of extra, which the declaration of
// [widenedTable] leaves out, so the plan drops them.
func serverNamedCheckBeside(extra catalog.Database) *catalog.Database {
	current := serverNamedCheck("n > 0", false)
	current.Views, current.Functions, current.Sequences, current.Triggers = extra.Views, extra.Functions, extra.Sequences, extra.Triggers
	current.Tables = append(current.Tables, extra.Tables...)
	return current
}

// TestSQLServerCheckTakingTheNameOfAViewThePlanDrops_HappyPath changes the
// type of n under a CHECK the server named, which comes back as t_n_check,
// while the plan drops the view t_n_check. The view goes ahead of the column
// changes, with the views a new table takes the name of, so the CHECK takes
// the plain name. Dropped with the other views, after the column changes, it
// still holds the name, and measured on SQL Server 2025 the ADD fails with
// error 2714 (stokaro/ptah#7415). The rollback drops the CHECK with the column
// changes, ahead of the view it creates.
func TestSQLServerCheckTakingTheNameOfAViewThePlanDrops_HappyPath(t *testing.T) {
	c := qt.New(t)
	current := serverNamedCheckBeside(catalog.Database{Views: []catalog.View{{Schema: "dbo", Name: "T_N_CHECK", Body: "SELECT id FROM dbo.t"}}})
	desired := widenedTable()
	desired.Fields[1].Check = "n > 0"

	plan := planBothWays(c, platform.SQLServer, desired, current)

	c.Assert(objectStatements(plan.Forward.Nodes), qt.DeepEquals,
		[]string{"drop view dbo.T_N_CHECK", "drop CK__t__n__4AB81AF0", "alter n", "add t_n_check"})
	c.Assert(objectStatements(plan.Reverse.Nodes), qt.DeepEquals,
		[]string{"drop t_n_check", "alter n", "add (unnamed)", "create view dbo.T_N_CHECK"})
}

// TestSQLServerCheckTakingTheNameOfAnObjectThePlanDrops_FailurePath changes
// the type of n under a CHECK the server named, which comes back as the name
// Ptah derives, t_n_check, while the plan drops a table, a function, a
// procedure, a sequence or a DML trigger of that name. The plan drops those
// after the column changes and is not reordered to drop first, so it is
// refused before anything runs, naming the CHECK, the name and the holder.
// Planned, the ADD fails with error 2714 on SQL Server 2025, and the rollback
// creates the table before it drops the CHECK (stokaro/ptah#7415).
func TestSQLServerCheckTakingTheNameOfAnObjectThePlanDrops_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		extra   catalog.Database
		wantErr string
	}{
		{
			name: "a table",
			extra: catalog.Database{Tables: []catalog.Table{{Name: "t_n_check", Columns: []catalog.Column{
				{Name: "id", DataType: "int", IsNullable: "NO", IsPrimaryKey: true},
			}}}},
			wantErr: `table "t_n_check" holds that name`,
		},
		{
			name:    "a function",
			extra:   catalog.Database{Functions: []catalog.Function{{Schema: "dbo", Name: "t_n_check", Returns: "int", Language: "sql", Body: "BEGIN RETURN 1 END"}}},
			wantErr: `function "dbo.t_n_check" holds that name`,
		},
		{
			name:    "a sequence",
			extra:   catalog.Database{Sequences: []catalog.Sequence{{Schema: "dbo", Name: "T_N_Check", DataType: "bigint", Start: new(int64(1))}}},
			wantErr: `sequence "dbo.T_N_Check" holds that name`,
		},
		{
			name:    "a trigger",
			extra:   catalog.Database{Triggers: []catalog.Trigger{{Schema: "dbo", Table: "t", Name: "t_n_check", Timing: "AFTER", Event: "INSERT", Body: "BEGIN SET NOCOUNT ON; END"}}},
			wantErr: `trigger "t_n_check" holds that name`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			current := serverNamedCheckBeside(test.extra)
			desired := widenedTable()
			desired.Fields[1].Check = "n > 0"

			plan, err := planSQLServer(c, desired, current)

			c.Assert(err, qt.ErrorIs, ptaherr.ErrInvalidSchemaDiff)
			c.Assert(err, qt.ErrorMatches, `(?s).*the CHECK on table "t" comes back after the change of its column under "t_n_check", `+
				`the name Ptah derives for it, because the declaration names none, and `+test.wantErr+
				`.*declare a name for the CHECK, or make the change in two migrations.*`)
			c.Assert(plan, qt.IsNil)
		})
	}
}

// TestSQLServerNamedCheckBesideAnObjectThePlanDrops_HappyPath is the control
// of [TestSQLServerCheckTakingTheNameOfAnObjectThePlanDrops_FailurePath]: the
// declaration names the CHECK t_n_positive, which no object holds, so it
// comes back under that name and the plan drops the table t_n_check after the
// column changes.
func TestSQLServerNamedCheckBesideAnObjectThePlanDrops_HappyPath(t *testing.T) {
	c := qt.New(t)
	current := serverNamedCheckBeside(catalog.Database{Tables: []catalog.Table{{Name: "t_n_check", Columns: []catalog.Column{
		{Name: "id", DataType: "int", IsNullable: "NO", IsPrimaryKey: true},
	}}}})
	desired := widenedTable()
	desired.Fields[1].Check, desired.Fields[1].CheckName = "n > 0", "t_n_positive"

	plan := planBothWays(c, platform.SQLServer, desired, current)

	c.Assert(objectStatements(plan.Forward.Nodes), qt.DeepEquals, []string{"drop CK__t__n__4AB81AF0", "alter n", "add t_n_positive", "drop table t_n_check"})
}

// planSQLServer compares desired with current on SQL Server and plans the
// change and its rollback, answering the planner's refusal.
func planSQLServer(c *qt.C, desired *schemamodel.Database, current *catalog.Database) (*generator.BidirectionalSchemaPlan, error) {
	c.Helper()
	runtime := must.Must(builtin.New())
	caps := capability.ForDialect(platform.SQLServer)
	diff, err := schemadiff.CompareWithDatabaseInfo(c.Context(), desired, current,
		catalog.ServerInfo{Dialect: platform.SQLServer, Capabilities: caps}, nil, runtime)
	c.Assert(err, qt.IsNil)
	return generator.PlanBidirectionalSchemaDiff(c.Context(), generator.BidirectionalSchemaPlanOptions{
		Runtime: runtime, Diff: diff, DesiredSchema: desired, CurrentSchema: current, Dialect: platform.SQLServer, Capabilities: caps,
	})
}
