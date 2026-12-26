//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
)

// TestSchemaApplyLeavesOutTheConnectedSchemaSQLServerE2E names dbo, the schema
// every SQL Server connection is bound to. Its owner has a record of that name,
// which is no object in it, so the selector means the schema: neither the
// undeclared table nor the declared column is planned.
func TestSchemaApplyLeavesOutTheConnectedSchemaSQLServerE2E(t *testing.T) {
	c := qt.New(t)
	dbURL, db := declaredSQLServerDatabase(c)
	declaredSQLServerExec(c, db, "CREATE TABLE a (id INT NOT NULL)", "CREATE TABLE b (id INT NOT NULL)")
	file := writeDeclaredSchemaFile(c, "schema.sql", "CREATE TABLE a (id INT NOT NULL, note INT NULL);\n")

	applied := runPtahIn(c, "schema", "apply", "--db-url", dbURL, "--schema-file", file, "--auto-approve", "--exclude", "dbo")

	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))

	var tables, columns int
	c.Assert(db.QueryRowContext(c.Context(), "SELECT count(*) FROM sys.tables WHERE name IN ('a', 'b')").Scan(&tables), qt.IsNil)
	c.Assert(db.QueryRowContext(c.Context(), "SELECT count(*) FROM sys.columns WHERE name = 'note'").Scan(&columns), qt.IsNil)
	c.Assert(tables, qt.Equals, 2)
	c.Assert(columns, qt.Equals, 0)
}
