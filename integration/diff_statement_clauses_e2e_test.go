//go:build integration

package integration_test

import (
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/migratesum"
	"ptah.run/migration/migrationfile"
)

const statementGuardsInitialSQL = "CREATE TABLE t(id integer PRIMARY KEY); CREATE TABLE old_t(id integer PRIMARY KEY);\n"

type statementGuardFixture struct {
	write              func(string, string)
	db                 *sql.DB
	target, migrations string
	options            clirun.Options
}

func newStatementGuardFixture(c *qt.C) statementGuardFixture {
	c.Helper()
	const desired = `CREATE TABLE t(id integer PRIMARY KEY, b integer);
CREATE TABLE u(id integer PRIMARY KEY);
CREATE INDEX i ON t(id);
CREATE MATERIALIZED VIEW mv1 AS SELECT id FROM t;
`
	dir := c.TempDir()
	migrations := filepath.Join(dir, "migrations")
	c.Assert(os.Mkdir(migrations, 0o700), qt.IsNil)
	write := func(path, text string) {
		c.Helper()
		c.Assert(os.WriteFile(filepath.Join(dir, path), []byte(text), 0o600), qt.IsNil)
	}
	write("schema.sql", desired)
	options := clirun.Options{Dir: dir, Env: environmentWithoutPtahVariables()}
	target := postgresScratchDevURL(c, "ptah_guard_target")
	db, err := sql.Open("pgx", target)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { c.Check(db.Close(), qt.IsNil) })
	_, err = db.ExecContext(c.Context(), statementGuardsInitialSQL)
	c.Assert(err, qt.IsNil)

	return statementGuardFixture{write: write, db: db, target: target, migrations: migrations, options: options}
}

func applyStatementGuardSQL(c *qt.C, db *sql.DB, up string) {
	c.Helper()
	for _, clause := range []string{"CREATE TABLE IF NOT EXISTS", "ADD COLUMN IF NOT EXISTS", "CREATE INDEX IF NOT EXISTS", "DROP TABLE IF EXISTS", " CASCADE;", "WITH NO DATA"} {
		c.Assert(up, qt.Contains, clause)
	}
	_, err := db.ExecContext(c.Context(), up)
	c.Assert(err, qt.IsNil)
	c.Assert(publicRelations(c, db), qt.DeepEquals, []string{"mv1", "t", "u"})
	var populated bool
	c.Assert(db.QueryRowContext(c.Context(), "SELECT ispopulated FROM pg_matviews WHERE schemaname='public' AND matviewname='mv1'").Scan(&populated), qt.IsNil)
	c.Assert(populated, qt.IsFalse)

}
func TestDiffStatementClausesE2E(t *testing.T) {
	t.Run("compat", func(t *testing.T) {
		c := qt.New(t)
		f := newStatementGuardFixture(c)
		f.write(filepath.Join("migrations", "20260101000000_init.sql"), statementGuardsInitialSQL)
		_, err := migratesum.WriteWithFormat(f.migrations, migrationfile.DirFormatAtlas)
		c.Assert(err, qt.IsNil)
		f.write("atlas.hcl", fmt.Sprintf(`env "local" {
  src = "file://schema.sql"
  dev = %q
  migration { dir = "file://migrations" }
  diff {
    add_table { if_not_exists = true }
    add_column { if_not_exists = true }
    add_index { if_not_exists = true }
    drop_table {
      if_exists = true
      cascade = true
    }
    materialized { with_no_data = true }
  }
}
`, postgresScratchDevURL(c, "ptah_guard_dev")))
		result := clirun.Run(c, clirun.Compat, f.options, "migrate", "diff", "--env", "local", "--dry-run", "second")
		c.Assert(result.ExitCode, qt.Equals, 0, qt.Commentf("%s", result.Stderr))
		c.Assert(result.Stderr, qt.Not(qt.Contains), "ignored")

		applyStatementGuardSQL(c, f.db, result.Stdout)
	})
	t.Run("native", func(t *testing.T) {
		c := qt.New(t)
		f := newStatementGuardFixture(c)
		f.write("ptah.yaml", `diff:
  add_table:
    if_not_exists: true
  add_column:
    if_not_exists: true
  add_index:
    if_not_exists: true
  drop_table:
    if_exists: true
    cascade: true
  materialized:
    with_no_data: true
`)
		result := clirun.Run(c, clirun.Ptah, f.options, "migrations", "generate", "--db-url", f.target, "--schema-file", "schema.sql", "--migrations-dir", f.migrations, "--name", "second")
		c.Assert(result.ExitCode, qt.Equals, 0, qt.Commentf("%s", result.Stderr))
		up, down := generatedMigration(c, f.migrations)
		c.Assert(down, qt.Contains, "DROP TABLE IF EXISTS")
		c.Assert(down, qt.Contains, "CREATE TABLE IF NOT EXISTS")
		applyStatementGuardSQL(c, f.db, up)
		_, err := f.db.ExecContext(c.Context(), down)
		c.Assert(err, qt.IsNil)
		c.Assert(publicRelations(c, f.db), qt.DeepEquals, []string{"old_t", "t"})
	})
}
