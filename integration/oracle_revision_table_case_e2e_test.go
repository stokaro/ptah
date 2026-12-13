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
	held := "CREATE TABLE schema_migrations (id NUMBER(10) PRIMARY KEY)"
	runAsAccount(c, ctx, conn, []string{held})
	schema := writeDeclaredSchema(c, held+";\nCREATE TABLE extra (id NUMBER(10) PRIMARY KEY);\n")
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

// TestOracleGenerateLeavesTheSeedLedgerOutE2E seeds an account, plans its
// schema and seeds it again. The seeder writes its ledger quoted, as the
// migrator writes its tables, so Oracle stores it as schema_seeds and the
// reader leaves it out by that name: the plan is empty, and the second seed
// run finds the record and applies nothing. Written bare, the ledger is
// stored as SCHEMA_SEEDS, the reader describes it as the account's table, and
// the plan drops it.
func TestOracleGenerateLeavesTheSeedLedgerOutE2E(t *testing.T) {
	c := qt.New(t)
	ctx := c.Context()
	_, dbURL, conn := oracleCaseSensitiveAccount(c, ctx)
	held := "CREATE TABLE items (id NUMBER(10) PRIMARY KEY)"
	runAsAccount(c, ctx, conn, []string{held})
	dir := c.TempDir()
	c.Assert(os.Mkdir(filepath.Join(dir, "seeds"), 0o750), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "seeds", "001_items.dev.sql"), []byte("INSERT INTO items (id) VALUES (1);\n"), 0o600), qt.IsNil)
	schema := writeDeclaredSchema(c, held+";\n")
	migrations := filepath.Join(c.TempDir(), "migrations")
	c.Assert(os.MkdirAll(migrations, 0o750), qt.IsNil)

	seeded := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: dir}, "seed", "--db-url", dbURL, "--seeds-dir", "seeds", "--env", "dev")
	generated := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "generate",
		"--db-url", dbURL, "--schema-file", schema, "--migrations-dir", migrations, "--name", "seeded")
	ups, err := filepath.Glob(filepath.Join(migrations, "*.up.sql"))
	c.Assert(err, qt.IsNil)
	again := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: dir}, "seed", "--db-url", dbURL, "--seeds-dir", "seeds", "--env", "dev")

	c.Assert(seeded.ExitCode, qt.Equals, 0, historyComment(seeded))
	c.Assert(seeded.Stdout, qt.Contains, "Applied seeds: 1\n")
	c.Assert(generated.ExitCode, qt.Equals, 0, historyComment(generated))
	c.Assert(generated.Stdout, qt.Contains, "no migration files generated")
	c.Assert(ups, qt.HasLen, 0)
	c.Assert(again.ExitCode, qt.Equals, 0, historyComment(again))
	c.Assert(again.Stdout, qt.Contains, "Applied seeds: 0\n")
	c.Assert(again.Stdout, qt.Contains, "Skipped seeds: 1\n")
	c.Assert(accountNames(c, ctx, conn,
		"SELECT table_name FROM user_tables WHERE UPPER(table_name) = 'SCHEMA_SEEDS' ORDER BY table_name"),
		qt.DeepEquals, []string{"schema_seeds"})
	c.Assert(accountNames(c, ctx, conn, "SELECT TO_CHAR(COUNT(*)) FROM items"), qt.DeepEquals, []string{"1"})
}
