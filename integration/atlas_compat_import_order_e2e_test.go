//go:build integration

package integration_test

import (
	"database/sql"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// TestForeignDirectoryRunsInTheOrderOfItsToolE2E applies directories whose file
// names do not sort in the order the source tool runs them. Every migration after
// the first alters the table the first one creates, so a wrong order fails on the
// server, and the ordinal positions of the columns are the order that ran.
func TestForeignDirectoryRunsInTheOrderOfItsToolE2E(t *testing.T) {
	const create, addA, addB = "CREATE TABLE ordered_t (id int);\n",
		"ALTER TABLE ordered_t ADD COLUMN a int;\n", "ALTER TABLE ordered_t ADD COLUMN b int;\n"
	flyway := map[string]string{
		"V1__old.sql": "SELECT 1;\n", "B1.5__init.sql": create, "V2__a.sql": addA, "V10__b.sql": addB,
	}
	golangMigrate := map[string]string{"1_init.up.sql": create, "2_a.up.sql": addA, "10_b.up.sql": addB}

	run := func(c *qt.C, args ...string) {
		out, err := runCompatVerb(args...)
		c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
	}
	source := func(c *qt.C, files map[string]string) string {
		dir := c.TempDir()
		for name, body := range files {
			c.Assert(os.WriteFile(filepath.Join(dir, name), []byte(body), 0o600), qt.IsNil)
		}
		return "file://" + filepath.ToSlash(dir)
	}
	columns := func(c *qt.C, target probeEscapeTarget) (names string) {
		db, err := sql.Open(target.driver, target.driverURL)
		c.Assert(err, qt.IsNil)
		defer func() { c.Check(db.Close(), qt.IsNil) }()
		c.Assert(db.QueryRowContext(c.Context(), `SELECT string_agg(column_name, ',' ORDER BY ordinal_position)
			FROM information_schema.columns WHERE table_name = 'ordered_t'`).Scan(&names), qt.IsNil)
		return names
	}

	t.Run("a Flyway directory applied in place", func(t *testing.T) {
		c := qt.New(t)
		dir := source(c, flyway) + "?format=flyway"
		target := probeEscapeTargets[dbtarget.PostgreSQL](c)
		run(c, "migrate", "hash", "--dir", dir)
		run(c, "migrate", "apply", "--dir", dir, "--url", target.url)
		c.Assert(columns(c, target), qt.Equals, "id,a,b")
	})

	imports := []struct {
		name  string
		query string
		files map[string]string
	}{
		{name: "an imported Flyway directory", query: "?format=flyway", files: flyway},
		{name: "an imported golang-migrate directory", query: "?format=golang-migrate", files: golangMigrate},
	}
	for _, tt := range imports {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			target := filepath.Join(c.TempDir(), "imported")
			dir := "file://" + filepath.ToSlash(target)
			existing, fresh := probeEscapeTargets[dbtarget.PostgreSQL](c), probeEscapeTargets[dbtarget.PostgreSQL](c)
			run(c, "migrate", "import", "--from", source(c, tt.files)+tt.query, "--to", dir)
			run(c, "migrate", "apply", "--dir", dir, "--url", existing.url)
			c.Assert(columns(c, existing), qt.Equals, "id,a,b")

			run(c, "migrate", "new", "later", "--dir", dir)
			later, err := filepath.Glob(filepath.Join(target, "*_later.sql"))
			c.Assert(err, qt.IsNil)
			c.Assert(later, qt.HasLen, 1)
			c.Assert(os.WriteFile(later[0], []byte("ALTER TABLE ordered_t ADD COLUMN later int;\n"), 0o600), qt.IsNil)
			run(c, "migrate", "hash", "--dir", dir)

			run(c, "migrate", "apply", "--dir", dir, "--url", existing.url)
			run(c, "migrate", "apply", "--dir", dir, "--url", fresh.url)
			c.Assert(columns(c, existing), qt.Equals, "id,a,b,later")
			c.Assert(columns(c, fresh), qt.Equals, "id,a,b,later")
		})
	}
}
