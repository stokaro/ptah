//go:build integration

package integration_test

import (
	"context"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/dbtarget"
)

// hyphenatedDatabase creates a database whose name needs quotes on the server
// of engine, and returns its URL and a connection to it.
func hyphenatedDatabase(c *qt.C, engine dbtarget.Engine) (string, *dbschema.DatabaseConnection) {
	c.Helper()
	adminURL := dbtarget.URL(c, engine)
	admin := connectDevDialect(c, adminURL)
	name := strings.ReplaceAll(devDialectScratchName(), "_", "-")
	_, err := admin.ExecContext(c.Context(), "CREATE DATABASE `"+name+"`")
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() {
		c.Check(dropRefreshingDatabase(context.WithoutCancel(c.Context()), admin, "`"+name+"`"), qt.IsNil)
	})
	url := renameInPath(c, adminURL, name)
	return url, connectDevDialect(c, url)
}

// A refreshable view that depends on another one keeps waiting for it after
// its schedule changes. The declaration names the other view without a
// database. Below 26.11 the server stores that name as MODIFY REFRESH writes
// it and matches it to no view, so the changed view never refreshes again. The
// database here needs quotes, which an unquoted qualifier breaks on every
// line.
func TestClickHouseChangedRefreshKeepsItsDependencyE2E(t *testing.T) {
	declared := func(c *qt.C, period string) string {
		return writtenSchema(c, "CREATE TABLE src (id Int32) ENGINE = MergeTree ORDER BY id;\n"+
			"CREATE MATERIALIZED VIEW mv_a REFRESH EVERY 1 SECOND ENGINE = MergeTree ORDER BY id AS SELECT id FROM src;\n"+
			"CREATE MATERIALIZED VIEW mv_b REFRESH EVERY "+period+" DEPENDS ON mv_a ENGINE = MergeTree ORDER BY id AS SELECT id FROM src;\n")
	}
	for _, line := range storedViewLines {
		t.Run(line.name, func(t *testing.T) {
			c := qt.New(t)
			url, conn := hyphenatedDatabase(c, line.engine)
			apply := func(period string) string {
				result := runPtahIn(c, "schema", "apply", "--db-url", url, "--schema-file", declared(c, period), "--auto-approve")
				c.Assert(result.ExitCode, qt.Equals, 0, historyComment(result))
				return result.Stdout
			}
			apply("1 HOUR")

			changed := apply("1 SECOND")
			again := apply("1 SECOND")

			c.Assert(changed, qt.Contains, "MODIFY REFRESH EVERY 1 SECOND DEPENDS ON ")
			c.Assert(again, qt.Equals, "Schema is synced, no changes to be made.\n")
			// 24.10 gives the view its first refresh when it is created, so
			// only a second one proves that the dependency is met.
			var before, after string
			const last = "SELECT toString(last_refresh_time) FROM system.view_refreshes WHERE database = currentDatabase() AND view = 'mv_b'"
			c.Assert(conn.QueryRowContext(c.Context(), last).Scan(&before), qt.IsNil)
			_, err := conn.ExecContext(c.Context(), "SELECT sleep(3) FORMAT Null")
			c.Assert(err, qt.IsNil)
			c.Assert(conn.QueryRowContext(c.Context(), last).Scan(&after), qt.IsNil)
			c.Assert(after > before, qt.IsTrue, qt.Commentf("last refresh %s, three seconds later %s", before, after))
		})
	}
}
