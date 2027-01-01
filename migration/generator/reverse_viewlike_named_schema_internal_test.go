package generator

// White-box testing required: the rollback under test is produced by the
// unexported downMigrationSQL from the unexported reverse plan builder,
// and the point of the test is what the down SQL says, which the exported
// GenerateMigration API only surfaces by writing files to disk.

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/migration/schemadiff"
)

// TestGenerateDownMigrationSQL_RestoresModifiedViewInANamedSchema pins the
// rollback of a modified view whose database side carries a schema name.
//
// Reaching the reverse diff is not the same as reaching the plan. The diff
// records a view by the name the Go schema spells, while the pre-change database
// schema the down direction plans against names it "<schema>.<view>"
// (catalog.View.QualifiedName, applied by internal/convert/dbschematogo).
// A planner that compared those two strings found nothing for a view read from
// any named schema, and the modified entry rendered nothing at all -- the whole
// category rolled back to "No rollback operations needed" while the reflection
// gate stayed green, because that gate asserts the field reaches the reversed
// SchemaDiff and stops there.
//
// This is not a PostgreSQL corner. MySQL and MariaDB report a schema for EVERY
// view -- information_schema.VIEWS.TABLE_SCHEMA is the database name -- so the
// lookup missed on all of them. Measured live on MySQL 9.7 and MariaDB 11.8,
// with the view created bare and read back qualified:
//
//	before  DOWN  -- No rollback operations needed                      rc=0
//	              information_schema.VIEWS still held the post-up body
//	after   DOWN  CREATE OR REPLACE VIEW `db`.`probe_my_v` AS select ... rc=0
//	              information_schema.VIEWS back to the pre-up body
func TestGenerateDownMigrationSQL_RestoresModifiedViewInANamedSchema(t *testing.T) {
	for _, test := range []struct {
		dialect string
		// account is the definer of the view and the account the read ran as,
		// which MySQL and MariaDB ask for before they replace a view.
		account string
		want    string
	}{
		{dialect: platform.Postgres, want: "VIEW reporting.rev_active_users AS\nSELECT id FROM rev_view_users;"},
		{dialect: platform.MySQL, account: "app@%", want: "VIEW reporting.rev_active_users AS\nSELECT id FROM reporting.rev_view_users;"},
		{dialect: platform.MariaDB, account: "app@%", want: "VIEW reporting.rev_active_users AS\nSELECT id FROM reporting.rev_view_users;"},
	} {
		t.Run(test.dialect, func(t *testing.T) {
			c := qt.New(t)

			const priorBody = "SELECT id FROM rev_view_users"
			const targetBody = "SELECT id, email FROM rev_view_users"

			schema := &schemamodel.Database{
				Tables: []schemamodel.Table{{StructName: "RevViewUser", Name: "rev_view_users"}},
				Fields: []schemamodel.Field{
					{StructName: "RevViewUser", Name: "id", Type: "BIGINT", Primary: true},
					{StructName: "RevViewUser", Name: "email", Type: "TEXT"},
				},
				Views: []schemamodel.View{
					{StructName: "RevActiveUsers", Name: "rev_active_users", Body: targetBody},
				},
			}
			schemamodel.Finalize(schema)

			db := &catalog.Database{
				CurrentAccount: test.account,
				Tables: []catalog.Table{{
					Name: "rev_view_users",
					Type: "TABLE",
					Columns: []catalog.Column{
						{Name: "id", DataType: "bigint", IsNullable: "NO", IsPrimaryKey: true, OrdinalPosition: 1},
						{Name: "email", DataType: "text", IsNullable: "NO", OrdinalPosition: 2},
					},
				}},
				Views: []catalog.View{
					{Name: "rev_active_users", Schema: "reporting", Body: priorBody, Definer: test.account},
				},
			}

			semantics := identifier.ForDialect(test.dialect)
			semantics.DefaultSchema = "reporting"
			upDiff, err := schemadiff.CompareWithDatabaseInfo(t.Context(),
				schema, db, catalog.ServerInfo{
					Dialect:             test.dialect,
					IdentifierSemantics: semantics,
				}, nil, must.Must(builtin.New()),
			)
			c.Assert(err, qt.IsNil)
			c.Assert(upDiff.ViewsModified, qt.HasLen, 1)

			downSQL, err := downMigrationSQL(t.Context(), must.Must(builtin.New()),
				upDiff, schema, db, test.dialect)
			c.Assert(err, qt.IsNil)

			c.Assert(legacyRenderedSQL(downSQL), qt.Contains, test.want,
				qt.Commentf("the rollback must restore the prior view body; down SQL:\n%s", downSQL))
		})
	}
}
