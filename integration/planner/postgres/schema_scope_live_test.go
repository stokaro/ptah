//go:build integration

package postgres_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/difftypes"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/internal/dbtarget"
	"ptah.run/migration/planner"
)

// TestPlannerAddsAColumnToATableDeclaredWithoutASchemaLive: the declaration
// states no schema, the database holds a `users` in two, and the diff names the
// one of `app`. The column has to land there, and only the catalog says which
// relation the statement reached.
//
// A diff that names `app.users` beside a declaration of `reporting.users` is
// refused before a statement exists, as the column would land on a relation
// nobody declared; TestPlannerWritesNoDDLForARelationTheSchemaDoesNotDeclare in
// internal/planner/dialects/postgres holds that.
func TestPlannerAddsAColumnToATableDeclaredWithoutASchemaLive(t *testing.T) {
	c := qt.New(t)
	dbURL := dbtarget.Scratch(c, dbtarget.PostgreSQL)
	executeSQL(c, dbURL, []string{
		`CREATE SCHEMA app`,
		`CREATE SCHEMA reporting`,
		`CREATE TABLE app.users (id integer PRIMARY KEY)`,
		`CREATE TABLE reporting.users (id integer PRIMARY KEY)`,
	})
	diff := &difftypes.SchemaDiff{
		TablesModified: []difftypes.TableDiff{{
			TableName:    "app.users",
			ColumnsAdded: difftypes.ColumnChanges{{StructName: "User", Name: "note", Type: "TEXT"}},
		}},
		DeclaredTables: []schemamodel.Table{{StructName: "User", Name: "users"}},
	}

	statements, err := planner.GenerateSchemaDiffSQLStatements(c.Context(), must.Must(builtin.New()), diff, "postgres")
	c.Assert(err, qt.IsNil)
	executeSQL(c, dbURL, statements)

	c.Assert(schemaTableColumns(c, dbURL, "app", "users"), qt.DeepEquals, []string{"id", "note"})
	c.Assert(schemaTableColumns(c, dbURL, "reporting", "users"), qt.DeepEquals, []string{"id"})
}

// schemaTableColumns reports the columns one relation holds, sorted by name.
func schemaTableColumns(c *qt.C, dbURL, schema, table string) []string {
	c.Helper()
	return queryStrings(c, dbURL,
		`SELECT column_name FROM information_schema.columns
		  WHERE table_schema = '`+schema+`' AND table_name = '`+table+`'
		  ORDER BY column_name`)
}
