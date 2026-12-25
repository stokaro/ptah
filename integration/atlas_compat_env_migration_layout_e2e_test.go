//go:build integration

package integration_test

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"
	_ "github.com/jackc/pgx/v5/stdlib" // registers the pgx driver for database/sql
)

// TestAtlasCompatEnvMigrationDirLayoutKeepsTheTablesE2E applies
// env://migration.dir of a foreign layout to a database that already holds what
// the directory builds: the directory read as an Atlas one ran its down
// sections and planned DROP TABLE (stokaro/ptah#8909). Each directory builds an
// index CONCURRENTLY, which PostgreSQL refuses inside a transaction, so the
// replay has to run the files the way their layout says.
func TestAtlasCompatEnvMigrationDirLayoutKeepsTheTablesE2E(t *testing.T) {
	tests := []struct {
		format string
		files  map[string]string
	}{
		{format: "goose", files: map[string]string{
			"1_init.sql": "-- +goose Up\nCREATE TABLE users (id integer);\n-- +goose Down\nDROP TABLE users;\n",
			"2_idx.sql": "-- +goose NO TRANSACTION\n-- +goose Up\nCREATE INDEX CONCURRENTLY users_id ON users (id);\n" +
				"-- +goose Down\nDROP INDEX users_id;\n",
		}},
		{format: "golang-migrate", files: map[string]string{
			"1_init.up.sql":   "CREATE TABLE users (id integer);\n",
			"1_init.down.sql": "DROP TABLE users;\n",
			"2_idx.up.sql":    "CREATE INDEX CONCURRENTLY users_id ON users (id);\n",
			"2_idx.down.sql":  "DROP INDEX users_id;\n",
		}},
	}

	for _, test := range tests {
		t.Run(test.format, func(t *testing.T) {
			c := qt.New(t)
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
			defer cancel()
			targetURL := postgresScratchDevURL(c, "ptah_env_layout_target")
			devURL := postgresScratchDevURL(c, "ptah_env_layout_dev")
			target, err := sql.Open("pgx", targetURL)
			c.Assert(err, qt.IsNil)
			defer target.Close()
			for _, statement := range []string{
				"CREATE TABLE users (id integer)",
				"CREATE INDEX users_id ON users (id)",
				"INSERT INTO users VALUES (1)",
			} {
				_, err := target.ExecContext(ctx, statement)
				c.Assert(err, qt.IsNil)
			}
			work := c.TempDir()
			c.Assert(os.MkdirAll(filepath.Join(work, "migrations"), 0o755), qt.IsNil)
			for name, contents := range test.files {
				c.Assert(os.WriteFile(filepath.Join(work, "migrations", name), []byte(contents), 0o600), qt.IsNil)
			}
			config := filepath.Join(work, "atlas.hcl")
			c.Assert(os.WriteFile(config, []byte(`env "l" {
  url = "`+targetURL+`"
  dev = "`+devURL+`"
  migration {
    dir    = "file://migrations"
    format = "`+test.format+`"
  }
}
`), 0o600), qt.IsNil)
			flags := []string{"--config", "file://" + filepath.ToSlash(config), "--env", "l"}
			output, err := runCompatVerb(append([]string{"migrate", "hash"}, flags...)...)
			c.Assert(err, qt.IsNil, qt.Commentf("%s", output))

			output, err = runCompatVerb(append([]string{"schema", "apply",
				"--to", "env://migration.dir", "--auto-approve"}, flags...)...)

			c.Assert(err, qt.IsNil, qt.Commentf("%s", output))
			c.Assert(output, qt.Contains, "Schema is synced, no changes to be made")
			var rows int
			c.Assert(target.QueryRowContext(ctx, "SELECT count(*) FROM users").Scan(&rows), qt.IsNil)
			c.Assert(rows, qt.Equals, 1)
		})
	}
}
