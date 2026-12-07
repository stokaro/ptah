package mssql_test

import (
	"context"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/difftypes"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/internal/planner/dialects/mssql"
)

// changedIndexedView is the diff of a view whose query changes, with its
// clustered index recorded as a removal and an addition, as the comparison
// records an index the change drops, and a nonclustered index the
// declaration no longer has.
func changedIndexedView() *difftypes.SchemaDiff {
	clustered := schemamodel.Index{Name: "v_a", TableName: "dbo.v", Fields: []string{"a"}, Unique: true, Type: "CLUSTERED"}
	return &difftypes.SchemaDiff{
		ViewsModified: []difftypes.ViewDiff{{
			ViewName: "dbo.v",
			Changes:  map[string]string{"body": "changed"},
			Desired:  schemamodel.View{Name: "dbo.v", Body: "SELECT a, b, a + b AS c FROM dbo.t", Attributes: []string{"SCHEMABINDING"}},
		}},
		IndexesAdded:   difftypes.IndexChanges{{Index: clustered, TableName: "dbo.v"}},
		IndexesRemoved: []difftypes.IndexRef{{Name: "v_a", TableName: "dbo.v"}, {Name: "v_b", TableName: "dbo.v"}},
	}
}

// TestChangingAnIndexedViewDropsNoIndex writes no DROP INDEX for an index of a
// view whose query the plan changes, and creates the clustered index after the
// change. Measured on SQL Server 2025 (17.0.5065.9): CREATE OR ALTER VIEW
// leaves the view with no index, and a DROP INDEX after it answers Msg 3701.
func TestChangingAnIndexedViewDropsNoIndex(t *testing.T) {
	c := qt.New(t)
	engine := must.Must(builtin.New())

	nodes, err := mssql.New().GenerateMigrationAST(context.Background(), engine, changedIndexedView())

	c.Assert(err, qt.IsNil)
	sql, err := builtin.RenderSQL("sqlserver", nodes...)
	c.Assert(err, qt.IsNil)
	c.Assert(sql, qt.Not(qt.Contains), "DROP INDEX")
	c.Assert(sql, qt.Matches, `(?s)CREATE OR ALTER VIEW \[dbo\]\.\[v\] WITH SCHEMABINDING AS.*CREATE UNIQUE CLUSTERED INDEX \[v_a\] ON \[dbo\]\.\[v\] \(\[a\]\);\n`)
}

// TestRemovingAnIndexOfAnUnchangedViewDropsIt is the control: a view whose
// query stays keeps its indexes, so an index the declaration no longer has is
// dropped.
func TestRemovingAnIndexOfAnUnchangedViewDropsIt(t *testing.T) {
	c := qt.New(t)
	engine := must.Must(builtin.New())
	diff := &difftypes.SchemaDiff{IndexesRemoved: []difftypes.IndexRef{{Name: "v_b", TableName: "dbo.v"}}}

	nodes, err := mssql.New().GenerateMigrationAST(context.Background(), engine, diff)

	c.Assert(err, qt.IsNil)
	sql, err := builtin.RenderSQL("sqlserver", nodes...)
	c.Assert(err, qt.IsNil)
	c.Assert(sql, qt.Contains, "DROP INDEX IF EXISTS [v_b] ON [dbo].[v];")
}
