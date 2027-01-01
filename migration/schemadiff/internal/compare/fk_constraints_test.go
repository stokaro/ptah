package compare_test

import (
	"context"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/builtintest"
	"ptah.run/migration/planner"
)

// TestConstraints_FieldLevelForeignKey covers issue #189 — on_delete /
// on_update drift on a field-level `foreign=` annotation against an
// already-applied schema must surface as a migration. The compare layer
// synthesizes a schemamodel.Constraint of type FOREIGN KEY from the field (for
// columns that already exist in the introspected database) and lets the
// matching DB-side FK through, so an action change runs through the standard
// ConstraintsWithRules → foreignKeyConstraintChanged path as a drop+add. An unchanged
// FK — including the "" == NO ACTION default — stays a no-op.
//
// This is the diff/drift counterpart to the CREATE/ALTER-time emission fixed by
// #117 / PR #122; see TestConstraints_FieldLevelCheck for the analogous CHECK
// coverage that this mirrors.
func TestConstraints_FieldLevelForeignKey(t *testing.T) {
	// Shared setup: an "exports" table whose "file_id" column already exists in
	// the database, so the field-level FK gets synthesized.
	exportsTable := catalog.Table{
		Name:    "exports",
		Columns: []catalog.Column{{Name: "id"}, {Name: "file_id"}},
	}

	// dbFK builds the introspected FK row for exports.file_id -> files.id with
	// the given delete/update rules (nil pointer == rule absent).
	dbFK := func(deleteRule, updateRule *string) catalog.Constraint {
		return catalog.Constraint{
			Name:          "fk_export_file",
			TableName:     "exports",
			Type:          "FOREIGN KEY",
			ColumnName:    "file_id",
			ForeignTable:  new("files"),
			ForeignColumn: new("id"),
			DeleteRule:    deleteRule,
			UpdateRule:    updateRule,
		}
	}

	tests := []struct {
		name     string
		desired  *schemamodel.Database
		database *catalog.Database
		expected *difftypes.SchemaDiff
		wantSQL  []string
	}{
		{
			// A column can already exist before the Go annotation gains
			// foreign=. This must synthesize a table-qualified ADD CONSTRAINT
			// entry and the planner must render that entry, otherwise #136
			// regresses silently.
			name: "field-level FK added to existing column reaches planner output",
			desired: &schemamodel.Database{
				Tables: []schemamodel.Table{
					{StructName: "File", Name: "files"},
					{StructName: "Export", Name: "exports"},
				},
				Fields: []schemamodel.Field{
					{StructName: "File", Name: "id", Type: "TEXT", Primary: true},
					{StructName: "Export", Name: "id", Type: "TEXT", Primary: true},
					{
						StructName:     "Export",
						Name:           "file_id",
						Type:           "TEXT",
						Foreign:        "files(id)",
						ForeignKeyName: "fk_export_file",
					},
				},
			},
			database: &catalog.Database{
				Tables: []catalog.Table{
					{Name: "files", Columns: []catalog.Column{{Name: "id"}}},
					exportsTable,
				},
			},
			expected: &difftypes.SchemaDiff{
				ConstraintsAdded: difftypes.ConstraintAdditions{{Name: "fk_export_file"}},
			},
			wantSQL: []string{
				`ALTER TABLE "exports"`,
				`ADD CONSTRAINT "fk_export_file"`,
				`FOREIGN KEY ("file_id")`,
				`REFERENCES "files"("id")`,
			},
		},
		{
			// The headline bug: model says SET NULL, the live FK is NO ACTION.
			// Expect a drop + add so a non-empty up/down migration is produced.
			name: "on_delete NO ACTION -> SET NULL surfaces as drop + add",
			desired: &schemamodel.Database{
				Tables: []schemamodel.Table{{StructName: "Export", Name: "exports"}},
				Fields: []schemamodel.Field{
					{StructName: "Export", Name: "id", Type: "TEXT", Primary: true},
					{
						StructName:     "Export",
						Name:           "file_id",
						Type:           "TEXT",
						Foreign:        "files(id)",
						ForeignKeyName: "fk_export_file",
						OnDelete:       "SET NULL",
					},
				},
			},
			database: &catalog.Database{
				Tables:      []catalog.Table{exportsTable},
				Constraints: []catalog.Constraint{dbFK(new("NO ACTION"), new("NO ACTION"))},
			},
			expected: &difftypes.SchemaDiff{
				ConstraintsAdded:   difftypes.ConstraintAdditions{{Name: "fk_export_file"}},
				ConstraintsRemoved: difftypes.ConstraintRemovals{{Name: "fk_export_file"}},
			},
		},
		{
			// Idempotency #1: SET NULL == SET NULL is a no-op.
			name: "on_delete SET NULL matches existing — no diff (idempotent)",
			desired: &schemamodel.Database{
				Tables: []schemamodel.Table{{StructName: "Export", Name: "exports"}},
				Fields: []schemamodel.Field{
					{StructName: "Export", Name: "id", Type: "TEXT", Primary: true},
					{
						StructName:     "Export",
						Name:           "file_id",
						Type:           "TEXT",
						Foreign:        "files(id)",
						ForeignKeyName: "fk_export_file",
						OnDelete:       "SET NULL",
					},
				},
			},
			database: &catalog.Database{
				Tables:      []catalog.Table{exportsTable},
				Constraints: []catalog.Constraint{dbFK(new("SET NULL"), new("NO ACTION"))},
			},
			expected: &difftypes.SchemaDiff{},
		},
		{
			// Atlas-style underscore action spelling is equivalent to the
			// spaced SQL spelling reported by information_schema.
			name: "on_delete SET_NULL matches existing SET NULL — no diff (idempotent)",
			desired: &schemamodel.Database{
				Tables: []schemamodel.Table{{StructName: "Export", Name: "exports"}},
				Fields: []schemamodel.Field{
					{StructName: "Export", Name: "id", Type: "TEXT", Primary: true},
					{
						StructName:     "Export",
						Name:           "file_id",
						Type:           "TEXT",
						Foreign:        "files(id)",
						ForeignKeyName: "fk_export_file",
						OnDelete:       "SET_NULL",
					},
				},
			},
			database: &catalog.Database{
				Tables:      []catalog.Table{exportsTable},
				Constraints: []catalog.Constraint{dbFK(new("SET NULL"), new("NO ACTION"))},
			},
			expected: &difftypes.SchemaDiff{},
		},
		{
			// Idempotency #2: the model leaves the action empty while Postgres
			// reports the default as NO ACTION. The normalization ("" == NO
			// ACTION, trim + upper-case) must make this a no-op, otherwise every
			// `generate` would churn the same FK forever.
			name: "empty action == NO ACTION — no diff (idempotent)",
			desired: &schemamodel.Database{
				Tables: []schemamodel.Table{{StructName: "Export", Name: "exports"}},
				Fields: []schemamodel.Field{
					{StructName: "Export", Name: "id", Type: "TEXT", Primary: true},
					{
						StructName:     "Export",
						Name:           "file_id",
						Type:           "TEXT",
						Foreign:        "files(id)",
						ForeignKeyName: "fk_export_file",
						// OnDelete / OnUpdate intentionally empty.
					},
				},
			},
			database: &catalog.Database{
				Tables:      []catalog.Table{exportsTable},
				Constraints: []catalog.Constraint{dbFK(new("NO ACTION"), new("NO ACTION"))},
			},
			expected: &difftypes.SchemaDiff{},
		},
		{
			// Atlas-style underscore action spelling is equivalent to the
			// spaced SQL spelling reported by information_schema.
			name: "on_update NO_ACTION matches existing NO ACTION — no diff (idempotent)",
			desired: &schemamodel.Database{
				Tables: []schemamodel.Table{{StructName: "Export", Name: "exports"}},
				Fields: []schemamodel.Field{
					{StructName: "Export", Name: "id", Type: "TEXT", Primary: true},
					{
						StructName:     "Export",
						Name:           "file_id",
						Type:           "TEXT",
						Foreign:        "files(id)",
						ForeignKeyName: "fk_export_file",
						OnUpdate:       "NO_ACTION",
					},
				},
			},
			database: &catalog.Database{
				Tables:      []catalog.Table{exportsTable},
				Constraints: []catalog.Constraint{dbFK(new("NO ACTION"), new("NO ACTION"))},
			},
			expected: &difftypes.SchemaDiff{},
		},
		{
			// Casing / whitespace differences between the model and the
			// introspected rule must not register as drift.
			name: "case-insensitive action match — no diff (idempotent)",
			desired: &schemamodel.Database{
				Tables: []schemamodel.Table{{StructName: "Export", Name: "exports"}},
				Fields: []schemamodel.Field{
					{StructName: "Export", Name: "id", Type: "TEXT", Primary: true},
					{
						StructName:     "Export",
						Name:           "file_id",
						Type:           "TEXT",
						Foreign:        "files(id)",
						ForeignKeyName: "fk_export_file",
						OnDelete:       "cascade",
					},
				},
			},
			database: &catalog.Database{
				Tables:      []catalog.Table{exportsTable},
				Constraints: []catalog.Constraint{dbFK(new("CASCADE"), new("NO ACTION"))},
			},
			expected: &difftypes.SchemaDiff{},
		},
		{
			// on_update drift is detected independently of on_delete.
			name: "on_update CASCADE drift surfaces as drop + add",
			desired: &schemamodel.Database{
				Tables: []schemamodel.Table{{StructName: "Export", Name: "exports"}},
				Fields: []schemamodel.Field{
					{StructName: "Export", Name: "id", Type: "TEXT", Primary: true},
					{
						StructName:     "Export",
						Name:           "file_id",
						Type:           "TEXT",
						Foreign:        "files(id)",
						ForeignKeyName: "fk_export_file",
						OnUpdate:       "CASCADE",
					},
				},
			},
			database: &catalog.Database{
				Tables:      []catalog.Table{exportsTable},
				Constraints: []catalog.Constraint{dbFK(new("NO ACTION"), new("NO ACTION"))},
			},
			expected: &difftypes.SchemaDiff{
				ConstraintsAdded:   difftypes.ConstraintAdditions{{Name: "fk_export_file"}},
				ConstraintsRemoved: difftypes.ConstraintRemovals{{Name: "fk_export_file"}},
			},
		},
		{
			// Fallback name: no foreign_key_name= on the annotation, so the
			// synthesized constraint uses the conventional fk_<table>_<column>
			// name. The DB FK is introspected under that same generated name, so
			// the action change still matches and surfaces.
			name: "fallback fk_<table>_<column> name still matches and detects drift",
			desired: &schemamodel.Database{
				Tables: []schemamodel.Table{{StructName: "Export", Name: "exports"}},
				Fields: []schemamodel.Field{
					{StructName: "Export", Name: "id", Type: "TEXT", Primary: true},
					{
						StructName: "Export",
						Name:       "file_id",
						Type:       "TEXT",
						Foreign:    "files(id)",
						OnDelete:   "SET NULL",
					},
				},
			},
			database: &catalog.Database{
				Tables: []catalog.Table{exportsTable},
				Constraints: []catalog.Constraint{
					{
						Name:          "fk_exports_file_id",
						TableName:     "exports",
						Type:          "FOREIGN KEY",
						ColumnName:    "file_id",
						ForeignTable:  new("files"),
						ForeignColumn: new("id"),
						DeleteRule:    new("NO ACTION"),
						UpdateRule:    new("NO ACTION"),
					},
				},
			},
			expected: &difftypes.SchemaDiff{
				ConstraintsAdded:   difftypes.ConstraintAdditions{{Name: "fk_exports_file_id"}},
				ConstraintsRemoved: difftypes.ConstraintRemovals{{Name: "fk_exports_file_id"}},
			},
		},
		{
			// Self-referencing FK declared at the field level: parent_id -> the
			// same table. Changing on_delete must surface just like any other
			// field-level FK.
			name: "self-referencing field-level FK action drift surfaces",
			desired: &schemamodel.Database{
				Tables: []schemamodel.Table{{StructName: "Category", Name: "categories"}},
				Fields: []schemamodel.Field{
					{StructName: "Category", Name: "id", Type: "TEXT", Primary: true},
					{
						StructName:     "Category",
						Name:           "parent_id",
						Type:           "TEXT",
						Nullable:       true,
						Foreign:        "categories(id)",
						ForeignKeyName: "fk_categories_parent",
						OnDelete:       "SET NULL",
					},
				},
			},
			database: &catalog.Database{
				Tables: []catalog.Table{
					{
						Name:    "categories",
						Columns: []catalog.Column{{Name: "id"}, {Name: "parent_id"}},
					},
				},
				Constraints: []catalog.Constraint{
					{
						Name:          "fk_categories_parent",
						TableName:     "categories",
						Type:          "FOREIGN KEY",
						ColumnName:    "parent_id",
						ForeignTable:  new("categories"),
						ForeignColumn: new("id"),
						DeleteRule:    new("NO ACTION"),
						UpdateRule:    new("NO ACTION"),
					},
				},
			},
			expected: &difftypes.SchemaDiff{
				ConstraintsAdded:   difftypes.ConstraintAdditions{{Name: "fk_categories_parent"}},
				ConstraintsRemoved: difftypes.ConstraintRemovals{{Name: "fk_categories_parent"}},
			},
		},
		{
			// Non-regression: a field-level FK on a column that does NOT yet
			// exist in the database must not be synthesized — the FK ships
			// inline with the CREATE TABLE / ADD COLUMN, so emitting an ADD
			// CONSTRAINT here would double-create it. No diff expected.
			name: "field-level FK on column not yet in DB → no synthesized constraint",
			desired: &schemamodel.Database{
				Tables: []schemamodel.Table{{StructName: "Export", Name: "exports"}},
				Fields: []schemamodel.Field{
					{StructName: "Export", Name: "id", Type: "TEXT", Primary: true},
					{
						StructName:     "Export",
						Name:           "new_file_id",
						Type:           "TEXT",
						Foreign:        "files(id)",
						ForeignKeyName: "fk_export_new_file",
						OnDelete:       "SET NULL",
					},
				},
			},
			database: &catalog.Database{
				// exports exists but new_file_id column does not yet.
				Tables: []catalog.Table{{Name: "exports", Columns: []catalog.Column{{Name: "id"}}}},
			},
			expected: &difftypes.SchemaDiff{},
		},
		{
			// Changing the referenced column (files(id) -> files(uuid)) is a
			// definitional change and must also surface as drop + add.
			name: "referenced column change surfaces as drop + add",
			desired: &schemamodel.Database{
				Tables: []schemamodel.Table{{StructName: "Export", Name: "exports"}},
				Fields: []schemamodel.Field{
					{StructName: "Export", Name: "id", Type: "TEXT", Primary: true},
					{
						StructName:     "Export",
						Name:           "file_id",
						Type:           "TEXT",
						Foreign:        "files(uuid)",
						ForeignKeyName: "fk_export_file",
					},
				},
			},
			database: &catalog.Database{
				Tables:      []catalog.Table{exportsTable},
				Constraints: []catalog.Constraint{dbFK(new("NO ACTION"), new("NO ACTION"))},
			},
			expected: &difftypes.SchemaDiff{
				ConstraintsAdded:   difftypes.ConstraintAdditions{{Name: "fk_export_file"}},
				ConstraintsRemoved: difftypes.ConstraintRemovals{{Name: "fk_export_file"}},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			diff := &difftypes.SchemaDiff{}
			on(c, platform.Postgres).constraints(tt.desired, withPrimaryKeys(tt.database), diff)

			c.Assert(diff.ConstraintsAdded, qt.HasLen, len(tt.expected.ConstraintsAdded),
				qt.Commentf("ConstraintsAdded=%v", diff.ConstraintsAdded))
			for _, expected := range tt.expected.ConstraintsAdded {
				c.Assert(diff.ConstraintsAdded.Names(), qt.Contains, expected.Name)
			}

			c.Assert(diff.ConstraintsRemoved, qt.HasLen, len(tt.expected.ConstraintsRemoved),
				qt.Commentf("ConstraintsRemoved=%v", diff.ConstraintsRemoved))
			for _, expected := range tt.expected.ConstraintsRemoved {
				c.Assert(diff.ConstraintsRemoved.Names(), qt.Contains, expected.Name)
			}

			if len(tt.wantSQL) > 0 {
				statements, err := planner.GenerateSchemaDiffSQLStatements(
					context.Background(), builtintest.Runtime(),
					diff, "postgres",
				)
				c.Assert(err, qt.IsNil)
				sql := strings.Join(statements, "\n")
				for _, expected := range tt.wantSQL {
					c.Assert(sql, qt.Contains, expected)
				}
			}
		})
	}
}

func TestConstraints_FieldLevelForeignKeyDeduplicatesRepeatedIntrospectionColumns(t *testing.T) {
	c := qt.New(t)
	desired := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "Area", Name: "ptah_area"}, {StructName: "Tenant", Name: "ptah_tenants"}},
		Fields: []schemamodel.Field{
			{StructName: "Tenant", Name: "id", Type: "TEXT", Primary: true},
			{StructName: "Area", Name: "id", Type: "TEXT", Primary: true},
			{
				StructName:     "Area",
				Name:           "tenant_id",
				Type:           "TEXT",
				Foreign:        "ptah_tenants(id)",
				ForeignKeyName: "fk_entity_tenant",
			},
		},
	}
	foreignTable := "ptah_tenants"
	database := &catalog.Database{
		Tables: []catalog.Table{
			{Name: "ptah_area", Columns: []catalog.Column{{Name: "id"}, {Name: "tenant_id"}}},
			{Name: "ptah_tenants", Columns: []catalog.Column{{Name: "id"}}},
		},
		Constraints: []catalog.Constraint{
			{
				Name:           "fk_entity_tenant",
				TableName:      "ptah_area",
				Type:           "FOREIGN KEY",
				ColumnNames:    []string{"tenant_id", "tenant_id", "tenant_id"},
				ForeignTable:   &foreignTable,
				ForeignColumns: []string{"id", "id", "id"},
				DeleteRule:     new("NO ACTION"),
				UpdateRule:     new("NO ACTION"),
			},
		},
	}
	diff := &difftypes.SchemaDiff{}

	on(c, platform.Postgres).constraints(desired, withPrimaryKeys(database), diff)

	c.Assert(diff.HasChanges(), qt.IsFalse, qt.Commentf("added=%v removed=%v", diff.ConstraintsAdded, diff.ConstraintsRemoved))
}
