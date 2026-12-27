package mssql_test

import (
	"context"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemacapture"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/internal/planner/dialects/mssql"
)

func TestNewWithCapabilitiesUsesSQLServerDialect(t *testing.T) {
	c := qt.New(t)

	plan := mssql.New()
	diff := &difftypes.SchemaDiff{
		TablesModified: []difftypes.TableDiff{{
			TableName: "users",
			ColumnsModified: []difftypes.ColumnDiff{{
				ColumnName: "status",
				Changes: map[string]string{
					"unique": "false -> true",
				},
			}},
		}},
	}

	_, err := plan.GenerateMigrationAST(
		context.Background(), must.Must(builtin.New()),
		diff,
	)

	c.Assert(err, qt.ErrorMatches, `.*SQL Server planner only supports type, nullability, collation and default changes on users\.status; unsupported changes: unique.*`)
}

func TestNewWithCapabilitiesRejectsSQLServerColumnRemoval(t *testing.T) {
	c := qt.New(t)

	plan := mssql.New()
	diff := &difftypes.SchemaDiff{
		TablesModified: []difftypes.TableDiff{{
			TableName:      "users",
			ColumnsRemoved: difftypes.ColumnChanges{{Name: "legacy_id"}},
		}},
	}

	_, err := plan.GenerateMigrationAST(
		context.Background(), must.Must(builtin.New()),
		diff,
	)

	c.Assert(err, qt.ErrorMatches, `.*SQL Server planner does not support automatic DROP COLUMN for users; write an explicit migration that drops dependent constraints and indexes first.*`)
}

// ALTER SEQUENCE takes no AS clause, so a sequence that changes its type is
// refused with the reason. A plan that answered with a comment would apply
// without an error and leave the sequence at its old limit.
func TestPlanner_RefusesASequenceTypeChange_FailurePath(t *testing.T) {
	c := qt.New(t)
	diff := &difftypes.SchemaDiff{SequencesModified: []difftypes.SequenceDiff{
		{SequenceName: "app.a", Changes: map[string]string{"increment": "1 -> 2"}, Desired: schemamodel.Sequence{Schema: "app", Name: "a", Increment: new(int64(2))}},
		{SequenceName: "app.s", Changes: map[string]string{"as": "int -> bigint"}, Desired: schemamodel.Sequence{Schema: "app", Name: "s", AsType: "bigint"}},
	}}

	nodes, err := mssql.New().GenerateMigrationAST(t.Context(), must.Must(builtin.New()), diff)

	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	c.Assert(err, qt.ErrorMatches, `sequence app\.s cannot change its type \(int -> bigint\): ALTER SEQUENCE takes no AS clause; .*`)
	c.Assert(nodes, qt.HasLen, 0)
}

// TestAUniqueOverOneColumnIsAConstraintChange is a column that reads as losing or gaining
// its uniqueness because a UNIQUE over it alone goes or comes. The constraint statement
// makes the change, so the plan holds that and no column change. A key over another
// column leaves the change to the column, which this planner refuses.
func TestAUniqueOverOneColumnIsAConstraintChange(t *testing.T) {
	current := schemacapture.TableObservation{
		Table: catalog.Table{Name: "t"},
		Constraints: []catalog.Constraint{
			{Name: "x", TableName: "t", Type: "UNIQUE", ColumnNames: []string{"v"}},
			{Name: "y", TableName: "t", Type: "UNIQUE", ColumnNames: []string{"w"}},
		},
	}
	column := difftypes.ColumnDiff{ColumnName: "v", Changes: map[string]string{"unique": "true -> false"}}
	tests := []struct {
		name string
		diff *difftypes.SchemaDiff
		want string
	}{
		{
			name: "dropped",
			diff: &difftypes.SchemaDiff{
				TablesModified:     []difftypes.TableDiff{{TableName: "t", Current: current, ColumnsModified: []difftypes.ColumnDiff{column}}},
				ConstraintsRemoved: difftypes.ConstraintRemovals{{Name: "x", TableName: "t", Type: "UNIQUE"}},
			},
			want: "DROP CONSTRAINT IF EXISTS [x]",
		},
		{
			name: "added",
			diff: &difftypes.SchemaDiff{
				TablesModified:   []difftypes.TableDiff{{TableName: "t", Current: current, ColumnsModified: []difftypes.ColumnDiff{column}}},
				ConstraintsAdded: difftypes.ConstraintAdditions{{Name: "z", TableName: "t", Type: "UNIQUE", Columns: []string{"v"}}},
			},
			want: "ADD CONSTRAINT [z] UNIQUE ([v])",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			nodes, err := mssql.New().GenerateMigrationAST(context.Background(), must.Must(builtin.New()), test.diff)

			c.Assert(err, qt.IsNil)
			sql, err := builtin.RenderSQL("sqlserver", nodes...)
			c.Assert(err, qt.IsNil)
			c.Assert(sql, qt.Contains, test.want)
			c.Assert(sql, qt.Not(qt.Contains), "ALTER COLUMN")
		})
	}
}

// TestAUniqueOverAnotherColumnLeavesTheChange_FailurePath is a dropped UNIQUE that does
// not cover the column that reads as changed, and one over several columns. The column's
// change is its own, and this planner refuses it.
func TestAUniqueOverAnotherColumnLeavesTheChange_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		columns []string
	}{
		{name: "over another column", columns: []string{"w"}},
		{name: "over several columns", columns: []string{"v", "w"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			diff := &difftypes.SchemaDiff{
				TablesModified: []difftypes.TableDiff{{
					TableName: "t",
					Current: schemacapture.TableObservation{
						Table:       catalog.Table{Name: "t"},
						Constraints: []catalog.Constraint{{Name: "x", TableName: "t", Type: "UNIQUE", ColumnNames: test.columns}},
					},
					ColumnsModified: []difftypes.ColumnDiff{{ColumnName: "v", Changes: map[string]string{"unique": "true -> false"}}},
				}},
				ConstraintsRemoved: difftypes.ConstraintRemovals{{Name: "x", TableName: "t", Type: "UNIQUE"}},
			}

			_, err := mssql.New().GenerateMigrationAST(context.Background(), must.Must(builtin.New()), diff)

			c.Assert(err, qt.ErrorMatches, `.*unsupported changes: unique.*`)
		})
	}
}

// TestAddingAPrimaryKeyKeepsItsName is a key the diff names. SQL Server keeps the name,
// and a later file and the rollback have to write it.
func TestAddingAPrimaryKeyKeepsItsName(t *testing.T) {
	c := qt.New(t)
	engine := must.Must(builtin.New())
	diff := &difftypes.SchemaDiff{ConstraintsAdded: difftypes.ConstraintAdditions{{
		Name: "t_pk", TableName: "t", Type: "PRIMARY KEY", Columns: []string{"id", "k"},
	}}}

	nodes, err := mssql.New().GenerateMigrationAST(context.Background(), engine, diff)

	c.Assert(err, qt.IsNil)
	sql, err := builtin.RenderSQL("sqlserver", nodes...)
	c.Assert(err, qt.IsNil)
	c.Assert(sql, qt.Contains, "ALTER TABLE [t] ADD CONSTRAINT [t_pk] PRIMARY KEY ([id], [k]);")
}

// A reversal without a new starting point can issue the same values again.
func TestPlanner_RefusesSequenceReversalWithoutANewStart(t *testing.T) {
	for _, test := range []struct {
		name, increment string
		start           *int64
	}{
		{name: "unchanged start", increment: "1 -> -1", start: new(int64(100))},
		{name: "unspecified start", increment: "-1 -> 1"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			diff := &difftypes.SchemaDiff{SequencesModified: []difftypes.SequenceDiff{{
				SequenceName: "app.s", Changes: map[string]string{"increment": test.increment},
				Desired: schemamodel.Sequence{Schema: "app", Name: "s", Start: test.start},
			}}}

			nodes, err := mssql.New().GenerateMigrationAST(t.Context(), must.Must(builtin.New()), diff)

			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, `.*sequence app\.s cannot reverse direction without a new START WITH.*`)
			c.Assert(nodes, qt.HasLen, 0)
		})
	}
}

// TestPlanner_KeepsAReachedStart plans a changed start of a sequence. The plan
// runs on databases whose counters differ, so the statement leaves a counter
// that has reached the start where it is. A sequence that turns around starts
// anew wherever its counter is.
func TestPlanner_KeepsAReachedStart(t *testing.T) {
	tests := []struct {
		name, increment string
		want            bool
	}{
		{name: "the start alone", want: true},
		{name: "a wider step", increment: "1 -> 5", want: true},
		{name: "the other direction", increment: "1 -> -1"},
		{name: "back to counting up", increment: "-1 -> 1"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			diff := &difftypes.SchemaDiff{SequencesModified: []difftypes.SequenceDiff{{
				SequenceName: "app.s", Changes: map[string]string{"start": "1 -> 5000", "increment": test.increment},
				Desired: schemamodel.Sequence{Schema: "app", Name: "s", Start: new(int64(5000))},
			}}}

			nodes, err := mssql.New().GenerateMigrationAST(t.Context(), must.Must(builtin.New()), diff)

			c.Assert(err, qt.IsNil)
			c.Assert(nodes, qt.HasLen, 1)
			altered, ok := nodes[0].(*ast.AlterSequenceNode)
			c.Assert(ok, qt.IsTrue)
			c.Assert(*altered.Start, qt.Equals, int64(5000))
			c.Assert(altered.KeepReachedStart, qt.Equals, test.want)
		})
	}
}

// TestPlanner_RefusesAChangeUnderAnIndexItOnlyNames changes a column that a
// columnstore index reads. The table's description has no such index, and the
// read says which columns one covers. A longer nvarchar is no such change.
func TestPlanner_RefusesAChangeUnderAnIndexItOnlyNames(t *testing.T) {
	plan := func(c *qt.C, change string) error {
		_, err := mssql.New().GenerateMigrationAST(c.Context(), must.Must(builtin.New()), &difftypes.SchemaDiff{TablesModified: []difftypes.TableDiff{{
			TableName: "dbo.t",
			Current: schemacapture.TableObservation{
				Table:            catalog.Table{Name: "t", Schema: "dbo"},
				ColumnDependents: []catalog.ColumnDependent{{Schema: "dbo", Table: "t", Kind: catalog.ColumnDependentIndex, Name: "ix_cs", Columns: []string{"id", "v"}}},
			},
			ColumnsModified: []difftypes.ColumnDiff{{ColumnName: "v", Changes: map[string]string{"type": change}, Desired: schemamodel.Field{Name: "v", Type: "nvarchar(20)", Nullable: true}}},
		}}})
		return err
	}
	c := qt.New(t)

	c.Assert(plan(c, "int -> nvarchar(20)"), qt.ErrorMatches, `.*column "v" of table "dbo\.t" cannot change while index "ix_cs" depends on it: .*`)
	c.Assert(plan(c, "nvarchar(10) -> nvarchar(20)"), qt.IsNil)
}
