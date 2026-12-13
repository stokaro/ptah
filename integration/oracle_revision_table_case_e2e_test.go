//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// TestOracleGenerateKeepsATableThatDiffersFromTheRevisionTableInCaseE2E plans,
// in an account that holds the user table SCHEMA_MIGRATIONS, which an unquoted
// schema_migrations creates, a schema that declares it and adds the table
// extra, and applies the plan. The migrator writes the revision table quoted,
// so Oracle stores it as schema_migrations, and SCHEMA_MIGRATIONS is a table
// of the user's: the plan creates extra alone, the apply succeeds, and the
// account holds all three tables. Read as the revision table,
// SCHEMA_MIGRATIONS is missing from the read, the plan creates it, and the
// apply fails because the name is in use.
func TestOracleGenerateKeepsATableThatDiffersFromTheRevisionTableInCaseE2E(t *testing.T) {
	c := qt.New(t)
	ctx := c.Context()
	_, dbURL, conn := oracleCaseSensitiveAccount(c, ctx)
	runAsAccount(c, ctx, conn, []string{"CREATE TABLE schema_migrations (id NUMBER(10) PRIMARY KEY)"})
	inspected := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "inspect", "--db-url", dbURL, "--format", "sql")
	c.Assert(inspected.ExitCode, qt.Equals, 0, historyComment(inspected))
	schema := writeDeclaredSchema(c, inspected.Stdout+"\nCREATE TABLE extra (id NUMBER(10) PRIMARY KEY);\n")
	migrations := filepath.Join(c.TempDir(), "migrations")
	c.Assert(os.MkdirAll(migrations, 0o750), qt.IsNil)

	generated := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "generate",
		"--db-url", dbURL, "--schema-file", schema, "--migrations-dir", migrations, "--name", "extra")
	ups, err := filepath.Glob(filepath.Join(migrations, "*.up.sql"))
	c.Assert(err, qt.IsNil)
	applied := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "up", "--db-url", dbURL, "--migrations-dir", migrations)

	c.Assert(generated.ExitCode, qt.Equals, 0, historyComment(generated))
	c.Assert(ups, qt.HasLen, 1)
	up, err := os.ReadFile(ups[0])
	c.Assert(err, qt.IsNil)
	c.Assert(string(up), qt.Contains, "CREATE TABLE")
	c.Assert(string(up), qt.Not(qt.Matches), `(?is).*schema_migrations.*`)
	c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
	c.Assert(accountNames(c, ctx, conn,
		"SELECT table_name FROM user_tables WHERE table_name IN ('EXTRA', 'SCHEMA_MIGRATIONS', 'schema_migrations') ORDER BY table_name"),
		qt.DeepEquals, []string{"EXTRA", "SCHEMA_MIGRATIONS", "schema_migrations"})
}
