package planner_test

import (
	"context"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemacapture"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/migration/planner"
)

func TestGenerateSchemaDiffSQL_TableModificationUsesStructuralIdentity(t *testing.T) {
	c := qt.New(t)
	diff := &difftypes.SchemaDiff{
		TablesModified: []difftypes.TableDiff{{
			TableName: "tenant.data",
			ColumnsModified: []difftypes.ColumnDiff{{
				ColumnName: "payload",
				// The operand is the QUALIFIED table's column, which is the one a
				// comparison of this declaration produces: `tenant.data` names the
				// table in schema `tenant`, not the table literally called
				// `tenant.data`. That resolution is asserted against the comparison
				// in TestCompare_ACollidingTableNameCarriesTheStructurallyIdentifiedColumn;
				// what this test holds is that the plan spells the TABLE the same way.
				Desired: schemamodel.Field{StructName: "Qualified", Name: "payload", Type: "BIGINT"},
				Changes: map[string]string{"type": "TEXT -> BIGINT"},
			}},
		}},
	}

	postgresSQL, err := planner.GenerateSchemaDiffSQL(
		context.Background(), must.Must(builtin.New()),
		diff, platform.Postgres,
	)
	c.Assert(err, qt.IsNil)
	c.Assert(postgresSQL, qt.Contains, `ALTER TABLE "tenant"."data" ALTER COLUMN "payload" TYPE BIGINT`)
	c.Assert(postgresSQL, qt.Not(qt.Contains), `ALTER TABLE "tenant.data"`)

	mysqlSQL, err := planner.GenerateSchemaDiffSQL(
		context.Background(), must.Must(builtin.New()),
		diff, platform.MySQL,
	)
	c.Assert(err, qt.IsNil)
	c.Assert(mysqlSQL, qt.Contains, "ALTER TABLE `tenant`.`data` MODIFY COLUMN `payload` BIGINT")
	c.Assert(mysqlSQL, qt.Not(qt.Contains), "ALTER TABLE `tenant.data`")
}

func TestGenerateSchemaDiffSQL_SQLiteRebuildUsesStructuralIdentity(t *testing.T) {
	c := qt.New(t)
	// Two declared tables answer to `tenant.data`. The modification carries the
	// declaration of the one a comparison would have matched -- `data` in
	// schema `tenant` -- which is what this test is about: the rebuild copies
	// FROM that table and not from the one literally named `tenant.data`.
	declared := referenceCollisionSchema()
	diff := &difftypes.SchemaDiff{
		TablesModified: []difftypes.TableDiff{{
			TableName:      "tenant.data",
			ColumnsRemoved: difftypes.ColumnChanges{{Name: "obsolete"}},
			Desired:        schemacapture.DeclareTable(declared, declared.Tables[1], identifier.ForDialect("sqlite")),
		}},
	}

	sql, err := planner.GenerateSchemaDiffSQL(
		context.Background(), must.Must(builtin.New()),
		diff, platform.SQLite,
	)

	c.Assert(err, qt.IsNil)
	c.Assert(sql, qt.Contains, `FROM "tenant"."data"`)
	c.Assert(sql, qt.Not(qt.Contains), `FROM "tenant.data"`)
}

func TestGenerateSchemaDiffSQL_SQLiteTableCreationUsesStructuralIdentity(t *testing.T) {
	c := qt.New(t)
	desired := referenceCollisionSchema()
	desired.Constraints = []schemamodel.Constraint{
		{
			StructName:      "Literal",
			Name:            "literal_check",
			Type:            "CHECK",
			Table:           `"tenant.data"`,
			CheckExpression: "payload <> ''",
		},
		{
			StructName:      "Qualified",
			Name:            "qualified_check",
			Type:            "CHECK",
			Table:           "tenant.data",
			CheckExpression: "payload > 0",
		},
	}
	// By table rather than by name: `tenant.data` is the literal name of one of
	// these tables and the qualified name of the other, so a creation asked for
	// by that string is the ambiguity this test keeps apart.
	diff := &difftypes.SchemaDiff{
		TablesAdded: difftypes.TableChanges{
			difftypes.TableCreationFor(desired, desired.Tables[0], `"tenant.data"`, identifier.ForDialect("sqlite")),
			difftypes.TableCreationFor(desired, desired.Tables[1], "tenant.data", identifier.ForDialect("sqlite")),
		},
		DeclaredTables:    desired.Tables,
		DeclaredUserTypes: difftypes.UserTypeVocabularyOf(desired),
	}

	sql, err := planner.GenerateSchemaDiffSQL(
		context.Background(), must.Must(builtin.New()),
		diff, platform.SQLite,
	)

	c.Assert(err, qt.IsNil)
	c.Assert(strings.Count(sql, "CREATE TABLE"), qt.Equals, 2)
	c.Assert(strings.Count(sql, `"literal_check"`), qt.Equals, 1)
	c.Assert(strings.Count(sql, `"qualified_check"`), qt.Equals, 1)
}

func TestGenerateSchemaDiffSQL_ForeignKeyPreservesStructuralIdentity(t *testing.T) {
	tests := []struct {
		name          string
		dialect       string
		wantAlter     string
		wantReference string
	}{
		{
			name:          "postgres",
			dialect:       platform.Postgres,
			wantAlter:     `ALTER TABLE "tenant.data"`,
			wantReference: `REFERENCES "tenant"."data"`,
		},
		{
			name:          "mysql",
			dialect:       platform.MySQL,
			wantAlter:     "ALTER TABLE `tenant.data`",
			wantReference: "REFERENCES `tenant`.`data`",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			desired := referenceCollisionForeignKeySchema()
			sql, err := planner.GenerateSchemaDiffSQL(
				context.Background(), must.Must(builtin.New()),
				&difftypes.SchemaDiff{
					TablesAdded: difftypes.TableChanges{
						difftypes.TableCreationFor(desired, desired.Tables[0], `"tenant.data"`, identifier.ForDialect(tt.dialect)),
						difftypes.TableCreationFor(desired, desired.Tables[1], "tenant.data", identifier.ForDialect(tt.dialect)),
					},
					DeclaredTables:    desired.Tables,
					DeclaredUserTypes: difftypes.UserTypeVocabularyOf(desired),
				},

				tt.dialect,
			)

			c.Assert(err, qt.IsNil)
			c.Assert(sql, qt.Contains, tt.wantAlter)
			c.Assert(sql, qt.Contains, tt.wantReference)
		})
	}
}

func TestGenerateSchemaDiffSQL_MySQLSelfForeignKeyTypeChangePreservesStructuralIdentity(t *testing.T) {
	c := qt.New(t)
	desired := referenceCollisionSchema()
	desired.Fields = append(desired.Fields,
		schemamodel.Field{StructName: "Qualified", Name: "id", Type: "BIGINT", Primary: true},
		schemamodel.Field{StructName: "Qualified", Name: "parent_id", Type: "BIGINT", Nullable: true},
	)
	desired.SelfReferencingForeignKeys = map[string][]schemamodel.SelfReferencingFK{
		"tenant.data": {{
			FieldName:      "parent_id",
			Foreign:        "tenant.data(id)",
			ForeignKeyName: "fk_qualified_parent",
		}},
	}
	diff := &difftypes.SchemaDiff{
		TablesModified: []difftypes.TableDiff{{
			TableName: "tenant.data",
			ColumnsModified: []difftypes.ColumnDiff{{
				ColumnName: "parent_id",
				Changes:    map[string]string{"type": "INTEGER -> BIGINT"},
			}},
		}},
		// The self-reference the MODIFY has to step around, as the comparison
		// carries it. The enumeration answers from the schema above, so the
		// qualified-versus-bare spelling this test is about is the one the
		// pipeline derives rather than one restated here.
		DeclaredForeignKeys: difftypes.ForeignKeyDeclarationsOf(desired),
	}

	sql, err := planner.GenerateSchemaDiffSQL(
		context.Background(), must.Must(builtin.New()),
		diff, platform.MySQL,
	)

	c.Assert(err, qt.IsNil)
	c.Assert(sql, qt.Contains, "ALTER TABLE `tenant`.`data` DROP FOREIGN KEY `fk_qualified_parent`")
	c.Assert(sql, qt.Contains, "ALTER TABLE `tenant`.`data` ADD CONSTRAINT `fk_qualified_parent`")
	c.Assert(sql, qt.Not(qt.Contains), "ALTER TABLE `tenant.data` DROP FOREIGN KEY")
}

func TestGenerateSchemaDiffSQL_PostgresEnumRemovalPreservesLiteralDotIdentity(t *testing.T) {
	c := qt.New(t)
	desired := &schemamodel.Database{
		Enums: []schemamodel.Enum{{Name: `"tenant.data"`, Values: []string{"active"}}},
		Tables: []schemamodel.Table{{
			StructName: "Literal",
			Name:       "tenant.data",
		}},
		Fields: []schemamodel.Field{{
			StructName: "Literal",
			Name:       "status",
			Type:       `"tenant.data"`,
		}},
	}
	diff := &difftypes.SchemaDiff{
		EnumsModified: []difftypes.EnumDiff{{
			EnumName:      `"tenant.data"`,
			ValuesRemoved: []string{"retired"},
			// The column a comparison carries for the removal. Its table is the
			// one literally named `tenant.data`, which is the identity this test
			// is about.
			// The table QUOTED, which is what Table.QualifiedName answers for a
			// table whose name holds a literal dot -- and the identity this test
			// is about: unquoted it would name schema `tenant`, table `data`.
			Conversions: []difftypes.TableDiff{{TableName: `"tenant.data"`, ColumnsModified: []difftypes.ColumnDiff{{
				ColumnName: "status", Desired: schemamodel.Field{Name: "status", Type: `"tenant.data"`, Nullable: true},
				PreviousType: `"tenant.data"`, Changes: map[string]string{"type": `"tenant.data" -> "tenant.data"`},
			}}}},
		}},
		// Filled the way a comparison fills it, from the declaration this plan
		// is applied against.
		DeclaredUserTypes: difftypes.UserTypeVocabularyOf(desired),
	}

	sql, err := planner.GenerateSchemaDiffSQL(
		context.Background(), must.Must(builtin.New()),
		diff, platform.Postgres,
	)

	c.Assert(err, qt.IsNil)
	c.Assert(sql, qt.Contains, `ALTER TYPE "tenant.data" RENAME TO "tenant.data__ptah_old"`)
	c.Assert(sql, qt.Contains, `ALTER TABLE "tenant.data" ALTER COLUMN "status" TYPE "tenant.data"`)
	c.Assert(sql, qt.Contains, `DROP TYPE "tenant.data__ptah_old"`)
	c.Assert(sql, qt.Not(qt.Contains), `"""tenant"`)
}

func TestGenerateSchemaDiffSQL_PostgresSequenceRemovalPreservesLiteralDotIdentity(t *testing.T) {
	c := qt.New(t)
	diff := &difftypes.SchemaDiff{
		SequencesRemoved: difftypes.SequenceChanges{{Name: "tenant.data"}},
	}

	sql, err := planner.GenerateSchemaDiffSQL(
		context.Background(), must.Must(builtin.New()),
		diff, platform.Postgres,
	)

	c.Assert(err, qt.IsNil)
	c.Assert(sql, qt.Contains, `DROP SEQUENCE IF EXISTS "tenant.data"`)
	c.Assert(sql, qt.Not(qt.Contains), `"tenant"."data"`)
}

func referenceCollisionSchema() *schemamodel.Database {
	return &schemamodel.Database{
		Tables: []schemamodel.Table{
			{StructName: "Literal", Name: "tenant.data"},
			{StructName: "Qualified", Schema: "tenant", Name: "data"},
		},
		Fields: []schemamodel.Field{
			{StructName: "Literal", Name: "payload", Type: "TEXT"},
			{StructName: "Qualified", Name: "payload", Type: "BIGINT"},
		},
	}
}

func referenceCollisionForeignKeySchema() *schemamodel.Database {
	database := &schemamodel.Database{
		Tables: []schemamodel.Table{
			{StructName: "Literal", Name: "tenant.data"},
			{StructName: "Qualified", Schema: "tenant", Name: "data"},
		},
		Fields: []schemamodel.Field{
			{StructName: "Literal", Name: "id", Type: "INTEGER", Primary: true},
			{
				StructName: "Literal",
				Name:       "qualified_id",
				Type:       "INTEGER",
				Foreign:    "tenant.data(id)",
			},
			{StructName: "Qualified", Name: "id", Type: "INTEGER", Primary: true},
		},
	}
	schemamodel.Finalize(database)
	return database
}
