//go:build integration

// `ignore_extensions` in ptah.yaml, driven through the shipped binary against a
// live PostgreSQL server (stokaro/ptah#7757).
//
// Each target holds pg_trgm, which no desired schema and no migration declares,
// the way an extension a bootstrap step creates does. Every verb that compares
// that database reads the key, and the run without the key is the control: it
// plans the drop, so a verb that stopped seeing extensions would not pass.
package integration_test

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"
	_ "github.com/jackc/pgx/v5/stdlib" // registers the pgx driver for database/sql

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

const (
	ignoreExtensionsProject = "ignore_extensions: [pg_trgm]\n"
	// ignoreExtensionsDesired adds a column to what the migration creates, so a
	// verb that compares with it has a change to plan beside the drop.
	ignoreExtensionsDesired = "CREATE TABLE t (id integer PRIMARY KEY, note text);\n"
	ignoreExtensionsDrop    = "DROP EXTENSION"
)

// ignoreExtensionsFixture is a project directory, a target database that holds
// pg_trgm and one applied migration, and an empty shadow database.
type ignoreExtensionsFixture struct {
	dir, target, shadow string
}

// run runs the shipped ptah in the project directory, with {db} and {shadow}
// in args replaced by the fixture's URLs.
func (f ignoreExtensionsFixture) run(c *qt.C, args ...string) clirun.Result {
	c.Helper()
	urls := strings.NewReplacer("{db}", f.target, "{shadow}", f.shadow)
	expanded := make([]string, 0, len(args))
	for _, arg := range args {
		expanded = append(expanded, urls.Replace(arg))
	}
	return clirun.Run(c, clirun.Ptah, clirun.Options{Dir: f.dir, Env: clirun.WithoutPtahVariables(os.Environ())}, expanded...)
}

// newIgnoreExtensionsFixture writes a project file holding project and applies
// the migration to the target.
func newIgnoreExtensionsFixture(c *qt.C, project string) ignoreExtensionsFixture {
	c.Helper()
	f := ignoreExtensionsFixture{
		dir:    c.TempDir(),
		target: ignoreExtensionsDatabase(c, `CREATE EXTENSION pg_trgm`),
		shadow: ignoreExtensionsDatabase(c),
	}
	c.Assert(os.MkdirAll(filepath.Join(f.dir, "migrations"), 0o750), qt.IsNil)
	files := map[string]string{
		"ptah.yaml":  project,
		"schema.sql": ignoreExtensionsDesired,
		filepath.Join("migrations", "0000000001_init.up.sql"):   "CREATE TABLE t (id integer PRIMARY KEY);\n",
		filepath.Join("migrations", "0000000001_init.down.sql"): "DROP TABLE t;\n",
	}
	for name, content := range files {
		c.Assert(os.WriteFile(filepath.Join(f.dir, name), []byte(content), 0o600), qt.IsNil)
	}
	up := f.run(c, "migrations", "up", "--db-url", "{db}", "--migrations-dir", "migrations")
	c.Assert(up.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", up.Stdout, up.Stderr))
	return f
}

// ignoreExtensionsDatabase creates a database of its own on the PostgreSQL
// server, runs statements in it and returns its URL.
func ignoreExtensionsDatabase(c *qt.C, statements ...string) string {
	c.Helper()
	adminURL := dbtarget.URL(c, dbtarget.PostgreSQL)
	admin, err := sql.Open("pgx", adminURL)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { _ = admin.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	c.Cleanup(cancel)
	name := fmt.Sprintf("ptah_ignore_ext_yaml_%d", time.Now().UnixNano())
	createE2EDatabase(c, ctx, admin, name)
	c.Cleanup(func() { dropE2EDatabase(c, context.Background(), admin, name) })
	url := replaceDatabaseName(c, adminURL, name)

	db, err := sql.Open("pgx", url)
	c.Assert(err, qt.IsNil)
	defer db.Close()
	for _, statement := range statements {
		execExitCodeSQL(c, ctx, db, statement)
	}
	return url
}

func ignoreExtensionsInstalled(c *qt.C, dbURL string) []string {
	c.Helper()
	db, err := sql.Open("pgx", dbURL)
	c.Assert(err, qt.IsNil)
	defer db.Close()
	rows, err := db.QueryContext(c.Context(), "SELECT extname FROM pg_extension ORDER BY extname")
	c.Assert(err, qt.IsNil)
	defer rows.Close()
	var names []string
	for rows.Next() {
		var name string
		c.Assert(rows.Scan(&name), qt.IsNil)
		names = append(names, name)
	}
	c.Assert(rows.Err(), qt.IsNil)
	return names
}

// TestPtahYAMLIgnoreExtensions_HappyPathE2E runs each verb that compares the
// database and writes nothing to it, under a project file that names pg_trgm
// and under an empty one.
func TestPtahYAMLIgnoreExtensions_HappyPathE2E(t *testing.T) {
	rows := []struct {
		name string
		args []string
		// controlExit is the status of the run without the key: a drift is 1.
		controlExit int
		// keyed is what the run with the key still reports.
		keyed string
	}{
		{
			name:  "schema apply",
			args:  []string{"schema", "apply", "--db-url", "{db}", "--schema-file", "schema.sql", "--dry-run"},
			keyed: "ADD COLUMN",
		},
		{
			name:  "schema plan",
			args:  []string{"schema", "plan", "--db-url", "{db}", "--schema-file", "schema.sql", "--dry-run"},
			keyed: "ADD COLUMN",
		},
		{
			name:  "schema diff",
			args:  []string{"schema", "diff", "--from", "{db}", "--to", "file://schema.sql", "--schemas", "public"},
			keyed: "ADD COLUMN",
		},
		{
			name: "migrations drift",
			args: []string{"migrations", "drift", "--db-url", "{db}", "--migrations-dir", "migrations",
				"--shadow-db", "{shadow}"},
			controlExit: 1,
			keyed:       "No drift",
		},
		{
			name: "migrations up with a drift check",
			args: []string{"migrations", "up", "--db-url", "{db}", "--migrations-dir", "migrations",
				"--shadow-db", "{shadow}", "--check-drift"},
			controlExit: 1,
			keyed:       "Drift check: the database matches",
		},
		{
			name: "migrations down with a derived plan",
			args: []string{"migrations", "down", "--db-url", "{db}", "--migrations-dir", "migrations",
				"--shadow-db", "{shadow}", "--plan", "--target", "0", "--dry-run"},
			keyed: `DROP TABLE "public"."t"`,
		},
	}
	keyed := newIgnoreExtensionsFixture(qt.New(t), ignoreExtensionsProject)
	control := newIgnoreExtensionsFixture(qt.New(t), "")

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			without := control.run(c, row.args...)
			c.Assert(without.ExitCode, qt.Equals, row.controlExit,
				qt.Commentf("stdout:\n%s\nstderr:\n%s", without.Stdout, without.Stderr))
			c.Assert(without.Stdout+without.Stderr, qt.Contains, ignoreExtensionsDrop)

			with := keyed.run(c, row.args...)
			c.Assert(with.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", with.Stdout, with.Stderr))
			c.Assert(with.Stdout, qt.Contains, row.keyed)
			c.Assert(with.Stdout+with.Stderr, qt.Not(qt.Contains), ignoreExtensionsDrop)
		})
	}
}

// TestPtahYAMLIgnoreExtensionsFlag_HappyPathE2E gives the list on the command
// line to the three verbs that gained the flag, with no key in the project.
func TestPtahYAMLIgnoreExtensionsFlag_HappyPathE2E(t *testing.T) {
	rows := []struct {
		name string
		args []string
	}{
		{name: "schema apply", args: []string{"schema", "apply", "--db-url", "{db}", "--schema-file", "schema.sql", "--dry-run"}},
		{name: "schema plan", args: []string{"schema", "plan", "--db-url", "{db}", "--schema-file", "schema.sql", "--dry-run"}},
		{name: "schema diff", args: []string{"schema", "diff", "--from", "{db}", "--to", "file://schema.sql", "--schemas", "public"}},
	}
	fixture := newIgnoreExtensionsFixture(qt.New(t), "")

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			got := fixture.run(c, append(row.args, "--ignore-extension", "pg_trgm")...)

			c.Assert(got.ExitCode, qt.Equals, 0, qt.Commentf("stderr:\n%s", got.Stderr))
			c.Assert(got.Stdout, qt.Contains, "ADD COLUMN")
			c.Assert(got.Stdout, qt.Not(qt.Contains), ignoreExtensionsDrop)
		})
	}
}

// TestPtahYAMLIgnoreExtensionsApply_HappyPathE2E applies the plan and reads the
// installed extensions back.
func TestPtahYAMLIgnoreExtensionsApply_HappyPathE2E(t *testing.T) {
	rows := []struct {
		name    string
		project string
		want    []string
	}{
		{name: "without the key", want: []string{"plpgsql"}},
		{name: "with the key", project: ignoreExtensionsProject, want: []string{"pg_trgm", "plpgsql"}},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			fixture := newIgnoreExtensionsFixture(c, row.project)

			got := fixture.run(c, "schema", "apply", "--db-url", "{db}", "--schema-file", "schema.sql", "--auto-approve")

			c.Assert(got.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", got.Stdout, got.Stderr))
			c.Assert(ignoreExtensionsInstalled(c, fixture.target), qt.DeepEquals, row.want)
		})
	}
}

// TestPtahYAMLIgnoreExtensionsSchemaServe_HappyPathE2E reads the drift table of
// the page `schema serve` renders, which takes the top-level key of ./ptah.yaml.
func TestPtahYAMLIgnoreExtensionsSchemaServe_HappyPathE2E(t *testing.T) {
	const change = "pgextension/extension-change"
	rows := []struct {
		name    string
		project string
		has     []string
		lacks   []string
	}{
		{name: "without the key", has: []string{change}},
		{name: "with the key", project: ignoreExtensionsProject, has: []string{"columns_added"}, lacks: []string{change}},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			fixture := newIgnoreExtensionsFixture(c, row.project)

			page := servedPage(c, yamlExcludeFixture{dir: fixture.dir}, "schema", "serve", "--db-url", fixture.target,
				"--schema-file", "schema.sql", "--addr", "127.0.0.1:0", "--refresh", "0")

			for _, fragment := range row.has {
				c.Assert(page, qt.Contains, fragment)
			}
			for _, fragment := range row.lacks {
				c.Assert(page, qt.Not(qt.Contains), fragment)
			}
		})
	}
}
