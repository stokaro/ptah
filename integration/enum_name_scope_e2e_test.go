//go:build integration

package integration_test

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// namesakeEnums are two enums of one name, and a table with a column of each.
var namesakeEnums = []string{
	"CREATE SCHEMA app", "CREATE TYPE app.st AS ENUM ('y', 'x')", "CREATE TYPE st AS ENUM ('x', 'q')",
	"CREATE TABLE t (id INT8 PRIMARY KEY, own st, other app.st)",
}

// namesakeDatabase creates a database on engine and builds namesakeEnums in it.
func namesakeDatabase(c *qt.C, engine dbtarget.Engine) string {
	c.Helper()
	adminURL := dbtarget.URL(c, engine)
	admin, err := sql.Open("pgx", postgresFamilyDriverURL(c, adminURL))
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { c.Check(admin.Close(), qt.IsNil) })
	name := fmt.Sprintf("ptah_namesake_%d", time.Now().UnixNano())
	createE2EDatabase(c, c.Context(), admin, name)
	c.Cleanup(func() { dropE2EDatabase(c, context.Background(), admin, name) })
	database := replaceDatabaseName(c, adminURL, name)
	for _, statement := range namesakeEnums {
		execPostgresFamilySQL(c, c.Context(), database, statement)
	}
	return database
}

// TestSchemaInspectKeepsATypeOfASchemaLeftOutE2E writes one schema as HCL and
// applies the document to the database it describes. A column has a type of
// another schema, and the document holds an enum of that name: read as a
// reference to it, the type of the column changes.
func TestSchemaInspectKeepsATypeOfASchemaLeftOutE2E(t *testing.T) {
	tests := []struct {
		name   string
		engine dbtarget.Engine
	}{
		{name: "PostgreSQL", engine: dbtarget.PostgreSQL},
		{name: "CockroachDB", engine: dbtarget.CockroachDB},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			target := namesakeDatabase(c, test.engine)
			inspected, err := runPtahNativeStdout("schema", "inspect", "--db-url", target, "--schemas", "public", "--format", "hcl")
			c.Assert(err, qt.IsNil)
			document := filepath.Join(c.TempDir(), "schema.hcl")
			c.Assert(os.WriteFile(document, []byte(inspected), 0o600), qt.IsNil)

			applied := runPtahNative(c, "schema", "apply", "--db-url", target, "--schemas", "public", "--schema-file", document, "--auto-approve")

			c.Assert(inspected, qt.Contains, `type = sql("app.st")`)
			c.Assert(inspected, qt.Contains, "type = enum.st")
			c.Assert(applied, qt.Contains, "Schema is synced")
		})
	}
}

// TestSchemaApplyWritesAnEnumNamedAsABuiltInTypeOnSQLiteE2E builds a table
// whose column has an enum called interval, and compares it again. PostgreSQL
// has a type of that name and finds the enum by its schema alone. SQLite has no
// enum types: the values go into the column, and the reference in the document
// has to find them.
func TestSchemaApplyWritesAnEnumNamedAsABuiltInTypeOnSQLiteE2E(t *testing.T) {
	c := qt.New(t)
	target := "sqlite://" + filepath.ToSlash(filepath.Join(c.TempDir(), "plans.db"))
	document := filepath.Join(c.TempDir(), "schema.hcl")
	c.Assert(os.WriteFile(document, []byte(`
schema "main" {}
enum "interval" {
  schema = schema.main
  values = ["month", "year"]
}
table "plans" {
  schema = schema.main
  column "id" { type = int }
  column "billing" {
    type = enum.interval
    null = false
  }
  primary_key { columns = [column.id] }
}
`), 0o600), qt.IsNil)

	runPtahNative(c, "schema", "apply", "--db-url", target, "--schema-file", document, "--auto-approve")
	again := runPtahNative(c, "schema", "apply", "--db-url", target, "--schema-file", document, "--dry-run")

	c.Assert(readStrings(c, target, "SELECT sql LIKE '%''month''%' AND sql LIKE '%''year''%' FROM sqlite_master WHERE name = 'plans'"), qt.DeepEquals, []string{"1"})
	c.Assert(again, qt.Contains, "Schema is synced")
}
