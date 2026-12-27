package postgres_test

import (
	"context"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/difftypes"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/internal/planner/dialects/postgres"
)

// TestPlanner_AddedColumnForeignKeyWaitsForReferencedKey covers
// stokaro/ptah#8464: on PostgreSQL the foreign key of a column added to an
// existing table must come after every primary key, unique constraint and
// unique index of the referenced table that the same change adds.
func TestPlanner_AddedColumnForeignKeyWaitsForReferencedKey(t *testing.T) {
	const (
		addColumn = `ALTER TABLE child ADD COLUMN pc TEXT`
		addFK     = `ALTER TABLE child ADD CONSTRAINT child_pc_fkey FOREIGN KEY (pc) REFERENCES parent(code)`
	)

	childColumnAdded := difftypes.TableDiff{
		TableName: "child",
		ColumnsAdded: difftypes.ColumnChanges{{
			Name:           "pc",
			Type:           "TEXT",
			StructName:     "Child",
			Nullable:       true,
			Foreign:        "parent(code)",
			ForeignKeyName: "child_pc_fkey",
		}},
	}
	baseDesired := func() *schemamodel.Database {
		return &schemamodel.Database{
			Tables: []schemamodel.Table{
				{Name: "parent", StructName: "Parent"},
				{Name: "child", StructName: "Child"},
			},
			Fields: []schemamodel.Field{
				{Name: "id", Type: "INT", StructName: "Parent", Primary: true},
				{Name: "code", Type: "TEXT", StructName: "Parent", Nullable: true},
				{Name: "cid", Type: "INT", StructName: "Child", Primary: true},
				{Name: "pc", Type: "TEXT", StructName: "Child", Nullable: true, Foreign: "parent(code)"},
			},
		}
	}

	tests := []struct {
		name    string
		diff    *difftypes.SchemaDiff
		desired *schemamodel.Database
		key     string
	}{
		{
			name: "named unique constraint",
			diff: &difftypes.SchemaDiff{
				TablesModified:   []difftypes.TableDiff{childColumnAdded},
				ConstraintsAdded: difftypes.ConstraintAdditions{{Name: "parent_code_uq", TableName: "parent", Type: "UNIQUE", Columns: []string{"code"}}},
			},
			desired: func() *schemamodel.Database {
				d := baseDesired()
				d.Constraints = []schemamodel.Constraint{{Name: "parent_code_uq", StructName: "Parent", Type: "UNIQUE", Columns: []string{"code"}}}
				return d
			}(),
			key: `ALTER TABLE parent ADD CONSTRAINT parent_code_uq UNIQUE (code)`,
		},
		{
			name: "unique index",
			diff: &difftypes.SchemaDiff{
				TablesModified: []difftypes.TableDiff{childColumnAdded},
				IndexesAdded: difftypes.IndexChanges{{
					Index:     schemamodel.Index{Name: "parent_code_ux", StructName: "Parent", Fields: []string{"code"}, Unique: true},
					TableName: "parent",
				}},
			},
			desired: func() *schemamodel.Database {
				d := baseDesired()
				d.Indexes = []schemamodel.Index{{Name: "parent_code_ux", StructName: "Parent", Fields: []string{"code"}, Unique: true}}
				return d
			}(),
			key: `parent_code_ux ON parent (code)`,
		},
		{
			name: "moved primary key keeps old column",
			diff: &difftypes.SchemaDiff{
				TablesModified: []difftypes.TableDiff{childColumnAdded},
				ConstraintsRemoved: difftypes.ConstraintRemovals{
					{Name: "parent_pkey", TableName: "parent", Type: "PRIMARY KEY"},
				},
				ConstraintsAdded: difftypes.ConstraintAdditions{
					{Name: "parent_code_pkey", TableName: "parent", Type: "PRIMARY KEY", Columns: []string{"code"}},
				},
			},
			desired: func() *schemamodel.Database {
				d := baseDesired()
				d.Constraints = []schemamodel.Constraint{{Name: "parent_code_pkey", StructName: "Parent", Type: "PRIMARY KEY", Columns: []string{"code"}}}
				return d
			}(),
			key: `ALTER TABLE parent ADD CONSTRAINT parent_code_pkey PRIMARY KEY (code)`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			nodes, err := postgres.New().GenerateMigrationAST(
				context.Background(), must.Must(builtin.New()),
				withDeclaredObjects(tt.diff, tt.desired),
			)
			c.Assert(err, qt.IsNil)
			sql, err := builtin.RenderSQL("postgres", nodes...)
			c.Assert(err, qt.IsNil)
			sql = legacyRenderedSQL(sql)

			columnAt := strings.Index(sql, addColumn)
			keyAt := strings.Index(sql, tt.key)
			fkAt := strings.Index(sql, addFK)
			c.Assert(columnAt, qt.Not(qt.Equals), -1, qt.Commentf("%s", sql))
			c.Assert(keyAt, qt.Not(qt.Equals), -1, qt.Commentf("%s", sql))
			c.Assert(fkAt, qt.Not(qt.Equals), -1, qt.Commentf("%s", sql))
			c.Assert(columnAt < keyAt, qt.IsTrue, qt.Commentf("column must come first:\n%s", sql))
			c.Assert(keyAt < fkAt, qt.IsTrue, qt.Commentf("referenced key must come before the foreign key:\n%s", sql))
		})
	}
}
