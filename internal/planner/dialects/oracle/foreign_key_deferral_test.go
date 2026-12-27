package oracle_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/difftypes"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	oracleplanner "ptah.run/internal/planner/dialects/oracle"
)

// planOracle renders the plan of diff.
func planOracle(c *qt.C, diff *difftypes.SchemaDiff) string {
	c.Helper()
	nodes, err := oracleplanner.New().GenerateMigrationAST(c.Context(), must.Must(builtin.New()), diff)
	c.Assert(err, qt.IsNil)
	sql, err := builtin.RenderSQL("oracle", nodes...)
	c.Assert(err, qt.IsNil)
	return sql
}

// TestPlanner_ForeignKeyKeepsItsDeferral puts back a foreign key around a
// change of its column, and creates a key a table has on itself, with the
// deferral the declaration states. Without it a transaction that inserts a
// child before its parent fails.
func TestPlanner_ForeignKeyKeepsItsDeferral(t *testing.T) {
	desired := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "Node", Name: "nodes", PrimaryKey: []string{"id"}}},
		Fields: []schemamodel.Field{
			{StructName: "Node", Name: "id", Type: "NUMBER(10)", Primary: true},
			{StructName: "Node", Name: "parent_id", Type: "NUMBER(10)", Nullable: true, Foreign: "nodes(id)", ForeignKeyName: "nodes_parent",
				Deferrable: true, Initially: "deferred"},
		},
	}
	tests := []struct {
		name string
		diff *difftypes.SchemaDiff
		want string
	}{
		{
			name: "a column type change",
			diff: &difftypes.SchemaDiff{
				TablesModified: []difftypes.TableDiff{{TableName: "c", ColumnsModified: []difftypes.ColumnDiff{{
					ColumnName: "p_id", Changes: map[string]string{"type": "NUMBER(10) -> NUMBER(12)"},
					Desired: schemamodel.Field{StructName: "C", Name: "p_id", Type: "NUMBER(12)", Nullable: true},
				}}}},
				DeclaredForeignKeys: []difftypes.ForeignKeyDeclaration{{TableName: "c", Name: "c_fk", Columns: []string{"p_id"},
					ForeignTable: "p", ForeignColumn: "id", OnDelete: "CASCADE", Deferrable: true, Initially: "deferred"}},
			},
			want: "ALTER TABLE c ADD CONSTRAINT c_fk FOREIGN KEY (p_id) REFERENCES p (id) ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED;",
		},
		{
			name: "a key of a new table on itself",
			diff: &difftypes.SchemaDiff{TablesAdded: difftypes.TableCreationsFor(desired, identifier.ForDialect("oracle"), "nodes")},
			want: "ALTER TABLE nodes ADD CONSTRAINT nodes_parent FOREIGN KEY (parent_id) REFERENCES nodes (id) DEFERRABLE INITIALLY DEFERRED;",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(planOracle(c, test.diff), qt.Contains, test.want)
		})
	}
}
