//go:build integration

package integration_test

import (
	"context"
	"database/sql"
	"fmt"
	"net/url"
	"path"
	"path/filepath"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/dbtarget"
)

// An atlas.hcl migration block implies the Atlas revision table, and ptah.yaml
// is the only place a project can name the native one. The implied format
// replaced the written one, so `migrations up` found no history and applied
// every migration again (stokaro/ptah#8413).

// revisionHistoryCases are the ptah.yaml settings that name the history of the
// first, ptah.yaml-only run.
var revisionHistoryCases = []struct {
	name    string
	history string
}{
	{name: "revision format", history: "  revision_format: ptah\n"},
	{name: "revision format and table", history: "  revision_format: ptah\n  revisions_table: ptah_history\n"},
}

func TestNativeRevisionFormatBesideAtlasHCL_SQLiteE2E(t *testing.T) {
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	t.Cleanup(cancel)
	binary := filepath.Join(t.TempDir(), "ptah")
	buildPtah(c, ctx, e2eRepoRoot(t), binary)

	for _, test := range revisionHistoryCases {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			databaseURL := "sqlite://" + filepath.ToSlash(filepath.Join(c.TempDir(), "r.db"))

			assertAtlasHCLKeepsTheWrittenHistory(c, ctx, binary, databaseURL, test.history)
		})
	}
}

func TestNativeRevisionFormatBesideAtlasHCL_PostgreSQLE2E(t *testing.T) {
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	t.Cleanup(cancel)
	adminURL := dbtarget.URL(t, dbtarget.PostgreSQL)
	binary := filepath.Join(t.TempDir(), "ptah")
	buildPtah(c, ctx, e2eRepoRoot(t), binary)

	for _, test := range revisionHistoryCases {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			databaseURL := newRevisionFormatDatabase(c, ctx, adminURL)

			assertAtlasHCLKeepsTheWrittenHistory(c, ctx, binary, databaseURL, test.history)
		})
	}
}

// assertAtlasHCLKeepsTheWrittenHistory applies one migration under ptah.yaml,
// adds an atlas.hcl whose migration block names no format, and applies again
// under its env. The history ptah.yaml names must still be the one read, so
// nothing runs twice.
func assertAtlasHCLKeepsTheWrittenHistory(c *qt.C, ctx context.Context, binary, databaseURL, history string) {
	c.Helper()
	root := c.TempDir()
	writeProjectFile(c, root, "ptah.yaml",
		fmt.Sprintf("url: %q\nmigration:\n  dir: migrations\n%s", databaseURL, history))
	writeProjectFile(c, root, "migrations/0000000001_a.up.sql",
		"create table if not exists a (v text);\ninsert into a (v) values ('seed');\n")
	writeProjectFile(c, root, "migrations/0000000001_a.down.sql", "drop table a;\n")
	stdout, stderr, err := runCLIProcess(ctx, root, binary, "migrations", "up")
	c.Assert(err, qt.IsNil, qt.Commentf("stdout:\n%s\nstderr:\n%s", stdout, stderr))
	writeProjectFile(c, root, "atlas.hcl",
		fmt.Sprintf("env \"prod\" {\n  url = %q\n  migration {\n    dir = \"file://migrations\"\n  }\n}\n", databaseURL))

	status, stderr, err := runCLIProcess(ctx, root, binary, "migrations", "status", "--env", "prod")
	c.Assert(err, qt.IsNil, qt.Commentf("stdout:\n%s\nstderr:\n%s", status, stderr))
	stdout, stderr, err = runCLIProcess(ctx, root, binary, "migrations", "up", "--env", "prod")
	c.Assert(err, qt.IsNil, qt.Commentf("stdout:\n%s\nstderr:\n%s", stdout, stderr))

	c.Assert(status, qt.Contains, "Applied Migrations: 1")
	conn, err := dbschema.ConnectToDatabase(ctx, databaseURL)
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)
	var rows int
	c.Assert(conn.QueryRowContext(ctx, "SELECT count(*) FROM a").Scan(&rows), qt.IsNil)
	c.Assert(rows, qt.Equals, 1)
}

// newRevisionFormatDatabase creates a throwaway database beside the one
// adminURL names, and drops it when the test ends.
func newRevisionFormatDatabase(c *qt.C, ctx context.Context, adminURL string) string {
	c.Helper()
	adminDB, err := sql.Open("pgx", adminURL)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { _ = adminDB.Close() })
	parsed, err := url.Parse(adminURL)
	c.Assert(err, qt.IsNil)
	name := fmt.Sprintf("%s_rf_%d", path.Base(parsed.Path), time.Now().UnixNano())
	createE2EDatabase(c, ctx, adminDB, name)
	c.Cleanup(func() { dropE2EDatabase(c, context.Background(), adminDB, name) })
	return replaceDatabaseName(c, adminURL, name)
}
