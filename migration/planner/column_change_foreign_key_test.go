package planner_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/schemacapture"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/migration/planner"
)

// foreignKeyColumnChange changes the type of t.p_id, which the foreign key
// fk_p over it references p.id with, and the database holds fk_p disabled
// where heldDisabled is set.
func foreignKeyColumnChange(heldDisabled bool) *difftypes.SchemaDiff {
	return &difftypes.SchemaDiff{
		TablesModified: []difftypes.TableDiff{{
			TableName: "t",
			ColumnsModified: []difftypes.ColumnDiff{{
				ColumnName: "p_id",
				Changes:    map[string]string{"type": "int -> bigint"},
				Desired:    schemamodel.Field{StructName: "T", Name: "p_id", Type: "bigint", Nullable: true},
			}},
			Current: schemacapture.TableObservation{Constraints: []catalog.Constraint{{
				Name: "fk_p", TableName: "t", Type: "FOREIGN KEY", ColumnNames: []string{"p_id"},
				ForeignTable: new("p"), ForeignColumns: []string{"id"}, Disabled: heldDisabled, NotValid: heldDisabled,
			}}},
		}},
		DeclaredForeignKeys: []difftypes.ForeignKeyDeclaration{{
			TableName: "t", Name: "fk_p", Columns: []string{"p_id"}, ForeignTable: "p", ForeignColumns: []string{"id"},
		}},
	}
}

// TestColumnChangeUnderADisabledForeignKey_HappyPath adds a foreign key the
// plan drops around a change of its column back in the state the database
// holds it in. Held disabled, it comes back without checking the rows and is
// disabled again: checked, the ADD fails with error 547 on a row the key
// refuses, and without one the key comes back enabled. Held enabled, it comes
// back checked. Either way it references [dbo].[p], the table the held key
// references, which the read and the declaration name without dbo.
func TestColumnChangeUnderADisabledForeignKey_HappyPath(t *testing.T) {
	tests := []struct {
		name         string
		heldDisabled bool
		want         []string
	}{
		{
			name: "held disabled", heldDisabled: true,
			want: []string{
				"ALTER TABLE [t] DROP CONSTRAINT IF EXISTS [fk_p]",
				"-- Modify table: t\n-- Modify column t.p_id: type: int -> bigint\nALTER TABLE [t] ALTER COLUMN [p_id] bigint NULL",
				"ALTER TABLE [t] WITH NOCHECK ADD CONSTRAINT [fk_p] FOREIGN KEY ([p_id]) REFERENCES [dbo].[p] ([id])",
				"ALTER TABLE [t] NOCHECK CONSTRAINT [fk_p]",
			},
		},
		{
			name: "held enabled",
			want: []string{
				"ALTER TABLE [t] DROP CONSTRAINT IF EXISTS [fk_p]",
				"-- Modify table: t\n-- Modify column t.p_id: type: int -> bigint\nALTER TABLE [t] ALTER COLUMN [p_id] bigint NULL",
				"ALTER TABLE [t] ADD CONSTRAINT [fk_p] FOREIGN KEY ([p_id]) REFERENCES [dbo].[p] ([id])",
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			statements, err := planner.GenerateSchemaDiffSQLStatements(c.Context(), must.Must(builtin.New()),
				foreignKeyColumnChange(test.heldDisabled), platform.SQLServer)

			c.Assert(err, qt.IsNil)
			c.Assert(statements, qt.DeepEquals, test.want)
		})
	}
}
