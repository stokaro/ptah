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

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// envIncludeDatabases creates a target database holding users and orders, and an
// empty dev database, on the PostgreSQL server, and returns their URLs.
func envIncludeDatabases(c *qt.C) (target, dev string, conn *sql.DB) {
	c.Helper()
	adminURL := dbtarget.URL(c, dbtarget.PostgreSQL)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	admin, err := sql.Open("pgx", adminURL)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { _ = admin.Close() })

	urls := make([]string, 0, 2)
	for _, role := range []string{"target", "dev"} {
		name := fmt.Sprintf("ptah_env_include_%s_%d", role, time.Now().UnixNano())
		createE2EDatabase(c, ctx, admin, name)
		c.Cleanup(func() { dropE2EDatabase(c, context.Background(), admin, name) })
		urls = append(urls, replaceDatabaseName(c, adminURL, name))
	}

	conn, err = sql.Open("pgx", urls[0])
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { _ = conn.Close() })
	_, err = conn.ExecContext(ctx, "CREATE TABLE users (id integer PRIMARY KEY)")
	c.Assert(err, qt.IsNil)
	_, err = conn.ExecContext(ctx, "CREATE TABLE orders (id integer PRIMARY KEY)")
	c.Assert(err, qt.IsNil)
	_, err = conn.ExecContext(ctx, "INSERT INTO orders VALUES (1)")
	c.Assert(err, qt.IsNil)
	return urls[0], urls[1], conn
}

// envIncludeProjectDir writes a project whose env manages users alone, and a
// desired schema that declares nothing else.
func envIncludeProjectDir(c *qt.C, target, dev string) string {
	c.Helper()
	dir := c.TempDir()
	c.Assert(os.WriteFile(filepath.Join(dir, "atlas.hcl"), fmt.Appendf(nil, `env "local" {
  url     = %q
  dev     = %q
  src     = "file://schema.sql"
  include = ["users"]
}
`, target, dev), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "schema.sql"),
		[]byte("CREATE TABLE users (id integer PRIMARY KEY, age integer);\n"), 0o600), qt.IsNil)
	return dir
}

// TestEnvIncludeApplyE2E applies a project whose env.include names one of the
// two tables of a PostgreSQL database, through both binaries, and reads the
// database back: the table outside the list keeps its row, and the one inside it
// gets its column.
func TestEnvIncludeApplyE2E(t *testing.T) {
	for _, test := range []struct {
		name   string
		binary clirun.Target
		args   []string
	}{
		{
			name:   "ptah-compat",
			binary: clirun.Compat,
			args:   []string{"schema", "apply", "--env", "local", "--auto-approve"},
		},
		{
			name:   "ptah",
			binary: clirun.Ptah,
			args: []string{
				"schema", "apply", "--config", "atlas.hcl", "--env", "local",
				"--schema-file", "schema.sql", "--auto-approve",
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			target, dev, conn := envIncludeDatabases(c)
			dir := envIncludeProjectDir(c, target, dev)

			apply := clirun.Run(c, test.binary, clirun.Options{Dir: dir}, test.args...)

			c.Assert(apply.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", apply.Stdout, apply.Stderr))
			var orderRows, ageColumns int
			c.Assert(conn.QueryRowContext(t.Context(), "SELECT count(*) FROM orders").Scan(&orderRows), qt.IsNil)
			c.Assert(conn.QueryRowContext(t.Context(),
				"SELECT count(*) FROM information_schema.columns WHERE table_name = 'users' AND column_name = 'age'").
				Scan(&ageColumns), qt.IsNil)
			c.Assert(orderRows, qt.Equals, 1)
			c.Assert(ageColumns, qt.Equals, 1)
		})
	}
}
