//go:build integration

// A labeled `diff "postgres"` block of atlas.hcl, driven through the native
// binary against a live PostgreSQL server (stokaro/ptah#7758).
//
// The database holds a table the desired schema leaves out, and the block skips
// the drop and asks for indexes to be built concurrently. A project without the
// block is the control: it plans the drop.
package integration_test

import (
	"database/sql"
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	_ "github.com/jackc/pgx/v5/stdlib" // registers the pgx driver for database/sql

	"ptah.run/internal/clirun"
)

const (
	dialectDiffSchema = "CREATE TABLE t (id integer PRIMARY KEY, name text);\nCREATE INDEX t_name ON t (name);\n"
	dialectDiffBlock  = "  diff \"postgres\" {\n    skip {\n      drop_table = true\n    }\n" +
		"    concurrent_index {\n      create = true\n    }\n  }\n"
	dialectDiffDrop = `DROP TABLE "public"."old"`
)

// dialectDiffFixture is a project directory holding an atlas.hcl env and a
// desired schema, and the database it points at.
type dialectDiffFixture struct {
	dir, target string
}

func newDialectDiffFixture(c *qt.C, envBody string) dialectDiffFixture {
	c.Helper()
	f := dialectDiffFixture{
		dir: c.TempDir(),
		target: ignoreExtensionsDatabase(c,
			"CREATE TABLE t (id integer PRIMARY KEY, name text)", "CREATE TABLE old (id integer)"),
	}
	project := "env \"e\" {\n  url = \"" + f.target + "\"\n" + envBody + "}\n"
	c.Assert(os.WriteFile(filepath.Join(f.dir, "atlas.hcl"), []byte(project), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(f.dir, "schema.sql"), []byte(dialectDiffSchema), 0o600), qt.IsNil)
	return f
}

// run runs the shipped ptah in the project directory with env "e" selected,
// with {db} in args replaced by the database's URL, and returns what it wrote
// to standard output and, for a generate, the migration files.
func (f dialectDiffFixture) run(c *qt.C, args ...string) (clirun.Result, string) {
	c.Helper()
	expanded := make([]string, 0, len(args)+2)
	for _, arg := range args {
		expanded = append(expanded, strings.ReplaceAll(arg, "{db}", f.target))
	}
	got := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: f.dir, Env: clirun.WithoutPtahVariables(os.Environ())},
		append(expanded, "--env", "e")...)
	written, err := filepath.Glob(filepath.Join(f.dir, "migrations", "*.up.sql"))
	c.Assert(err, qt.IsNil)
	var files strings.Builder
	for _, path := range written {
		content, readErr := os.ReadFile(path)
		c.Assert(readErr, qt.IsNil)
		files.Write(content)
	}
	// `plan` prints a JSON document, where the quotes of a name are escaped.
	return got, strings.ReplaceAll(got.Stdout+files.String(), `\"`, `"`)
}

func TestPtahDialectDiffBlock_HappyPathE2E(t *testing.T) {
	rows := []struct {
		name string
		args []string
	}{
		{name: "schema apply", args: []string{"schema", "apply", "--db-url", "{db}", "--schema-file", "schema.sql",
			"--tx-mode", "none", "--dry-run"}},
		{name: "schema plan", args: []string{"schema", "plan", "--db-url", "{db}", "--schema-file", "schema.sql", "--dry-run"}},
		{name: "schema diff", args: []string{"schema", "diff", "--from", "{db}", "--to", "file://schema.sql",
			"--schemas", "public"}},
		{name: "migrations generate", args: []string{"migrations", "generate", "--db-url", "{db}",
			"--schema-file", "schema.sql", "--migrations-dir", "migrations"}},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			without, controlSQL := newDialectDiffFixture(c, "").run(c, row.args...)
			c.Assert(without.ExitCode, qt.Equals, 0, qt.Commentf("stderr:\n%s", without.Stderr))
			c.Assert(controlSQL, qt.Contains, dialectDiffDrop)

			got, sqlText := newDialectDiffFixture(c, dialectDiffBlock).run(c, row.args...)
			c.Assert(got.ExitCode, qt.Equals, 0, qt.Commentf("stderr:\n%s", got.Stderr))
			c.Assert(sqlText, qt.Contains, "CREATE INDEX CONCURRENTLY")
			c.Assert(sqlText, qt.Contains, "SKIP: DROP TABLE of public.old")
			c.Assert(sqlText, qt.Not(qt.Contains), dialectDiffDrop)
		})
	}
}

// TestPtahDialectDiffBlockApply_HappyPathE2E applies the plan and reads the
// target back: the skipped table stays and the index is built.
func TestPtahDialectDiffBlockApply_HappyPathE2E(t *testing.T) {
	c := qt.New(t)
	fixture := newDialectDiffFixture(c, dialectDiffBlock)

	got, _ := fixture.run(c, "schema", "apply", "--db-url", "{db}", "--schema-file", "schema.sql",
		"--tx-mode", "none", "--auto-approve")

	c.Assert(got.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", got.Stdout, got.Stderr))
	db, err := sql.Open("pgx", fixture.target)
	c.Assert(err, qt.IsNil)
	defer db.Close()
	var tables, indexes int
	c.Assert(db.QueryRowContext(c.Context(),
		"SELECT count(*) FROM pg_tables WHERE schemaname = 'public' AND tablename = 'old'").Scan(&tables), qt.IsNil)
	c.Assert(db.QueryRowContext(c.Context(),
		"SELECT count(*) FROM pg_indexes WHERE schemaname = 'public' AND indexname = 't_name'").Scan(&indexes), qt.IsNil)
	c.Assert(tables, qt.Equals, 1)
	c.Assert(indexes, qt.Equals, 1)
}
