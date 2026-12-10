//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// unnamedConstraintsDocument declares a CHECK on a column and one on the
// table, a UNIQUE on a column and one over two, and a foreign key over one
// column and one over two, none of them named.
const unnamedConstraintsDocument = `CREATE TABLE parent (id int PRIMARY KEY, code int UNIQUE, a int, b int, UNIQUE (a, b));
CREATE TABLE child (id int PRIMARY KEY, pid int REFERENCES parent (id), a int, b int, n int CHECK (n > 0), CHECK (a < b),
  FOREIGN KEY (a, b) REFERENCES parent (a, b));
`

// TestSchemaApplyPairsTheConstraintsYugabyteDBNamedE2E applies a file of
// unnamed constraints to YugabyteDB with the shipped `ptah schema apply`, then
// plans it again and diffs the database to it. YugabyteDB names an unnamed
// constraint as PostgreSQL does, so the file's constraints take the names the
// server holds and pair with them: without that, the table CHECK and the
// two-column UNIQUE are dropped and added on every run (stokaro/ptah#7365).
func TestSchemaApplyPairsTheConstraintsYugabyteDBNamedE2E(t *testing.T) {
	c := qt.New(t)
	database := createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.YugabyteDB), "DROP DATABASE IF EXISTS %s WITH (FORCE)", renameInPath)
	path := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(path, []byte(unnamedConstraintsDocument), 0o600), qt.IsNil)
	applied := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "apply", "--db-url", database, "--schema-file", path, "--auto-approve")
	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))

	planned := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "apply", "--db-url", database, "--schema-file", path, "--dry-run")
	diffed := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "diff", "--from", database, "--to", path)

	var held string
	c.Assert(connectDevDialect(c, database).QueryRowContext(c.Context(),
		`SELECT string_agg(conname, ',' ORDER BY conname) FROM pg_constraint WHERE conrelid IN ('parent'::regclass, 'child'::regclass)`,
	).Scan(&held), qt.IsNil)
	c.Assert(held, qt.Equals, "child_a_b_fkey,child_check,child_n_check,child_pid_fkey,child_pkey,parent_a_b_key,parent_code_key,parent_pkey")
	c.Assert(planned.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", planned.Stdout, planned.Stderr))
	c.Assert(planned.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n")
	c.Assert(diffed.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", diffed.Stdout, diffed.Stderr))
	c.Assert(diffed.Stdout, qt.Equals, "Schemas are synced, no changes to be made.\n")
}
