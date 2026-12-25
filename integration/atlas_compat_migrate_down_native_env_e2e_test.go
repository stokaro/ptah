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
	_ "github.com/jackc/pgx/v5/stdlib" // registers the pgx driver for database/sql

	"ptah.run/internal/dbtarget"
)

// runDownEnvStatement runs one statement over databaseURL.
func runDownEnvStatement(c *qt.C, databaseURL, statement string) {
	c.Helper()
	db, err := sql.Open("pgx", databaseURL)
	c.Assert(err, qt.IsNil)
	defer db.Close()
	_, err = db.ExecContext(c.Context(), statement)
	c.Assert(err, qt.IsNil)
}

// downEnvPublicTables lists the tables of public, read back from the catalog.
func downEnvPublicTables(c *qt.C, databaseURL string) string {
	c.Helper()
	db, err := sql.Open("pgx", databaseURL)
	c.Assert(err, qt.IsNil)
	defer db.Close()
	var tables string
	err = db.QueryRowContext(c.Context(), `
		SELECT COALESCE(string_agg(table_name, ',' ORDER BY table_name), '')
		FROM information_schema.tables WHERE table_schema = 'public'`).Scan(&tables)
	c.Assert(err, qt.IsNil)
	return tables
}

// TestCompatMigrateDownEnvIgnoresNativeDatabaseVariablesE2E rolls back the
// database the env names while PTAH_DB_URL names another one and
// PTAH_SHADOW_DB a database holding a table (stokaro/ptah#8412). A rollback
// that read the first would revert the other database, and one that read the
// second would refuse it as a dev database that is not empty.
func TestCompatMigrateDownEnvIgnoresNativeDatabaseVariablesE2E(t *testing.T) {
	adminURL := dbtarget.URL(t, dbtarget.PostgreSQL)

	tests := []struct {
		name string
		args []string
	}{
		{name: "forwarded", args: []string{"migrate", "down", "--env", "local"}},
		{name: "formatted", args: []string{"migrate", "down", "--env", "local", "--format", "{{ .Current }}"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir := c.TempDir()
			c.Chdir(dir)
			admin, err := sql.Open("pgx", adminURL)
			c.Assert(err, qt.IsNil)
			c.Cleanup(func() { c.Check(admin.Close(), qt.IsNil) })
			databases := make(map[string]string)
			for _, role := range []string{"target", "other", "dev", "native_shadow"} {
				name := fmt.Sprintf("ptah_down_env_%s_%d", role, time.Now().UnixNano())
				createE2EDatabase(c, c.Context(), admin, name)
				c.Cleanup(func() { dropE2EDatabase(c, context.Background(), admin, name) })
				databases[role] = replaceDatabaseName(c, adminURL, name)
			}
			c.Assert(os.MkdirAll("migrations", 0o755), qt.IsNil)
			c.Assert(os.WriteFile(filepath.Join("migrations", "20250101000001_a.sql"), []byte(
				"-- atlas:txtar\n\n-- migration.sql --\nCREATE TABLE a (id int);\n\n-- down.sql --\nDROP TABLE a;\n"), 0o600),
				qt.IsNil)
			out, err := runCompatVerb("migrate", "hash", "--dir", "file://migrations")
			c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
			c.Assert(os.WriteFile("atlas.hcl", fmt.Appendf(nil,
				"env \"local\" {\n  url = %q\n  dev = %q\n  migration {\n    dir = \"file://migrations\"\n  }\n}\n",
				databases["target"], databases["dev"]), 0o600), qt.IsNil)
			for _, url := range []string{databases["target"], databases["other"]} {
				out, err := runCompatVerb("migrate", "apply", "--url", url, "--dir", "file://migrations")
				c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
			}
			runDownEnvStatement(c, databases["native_shadow"], "CREATE TABLE keep_me (id int)")
			c.Setenv("PTAH_DB_URL", databases["other"])
			c.Setenv("PTAH_SHADOW_DB", databases["native_shadow"])

			out, err = runCompatVerb(test.args...)

			c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
			// Atlas keeps its revision table in a schema of its own, so public
			// holds the migration's table alone.
			c.Assert(downEnvPublicTables(c, databases["target"]), qt.Equals, "")
			c.Assert(downEnvPublicTables(c, databases["other"]), qt.Equals, "a")
			c.Assert(downEnvPublicTables(c, databases["native_shadow"]), qt.Equals, "keep_me")
		})
	}
}
