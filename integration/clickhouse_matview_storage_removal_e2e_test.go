//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/clirun"
)

// Removing a view also asks the generator to restore it in the down file. A
// view that keeps its rows in a table of its own comes back with that table's
// engine and key, and without the rows the removal dropped. A view that sends
// its rows to a table comes back with TO and the same table, which kept the
// rows the view sent it before the removal.
func TestClickHouseRemovedViewStorageRunsBothDirectionsE2E(t *testing.T) {
	tests := []struct {
		view, created string
		restoredRows  uint64
	}{
		{view: "plain", created: "CREATE MATERIALIZED VIEW `plain` ENGINE = MergeTree ORDER BY tuple() AS", restoredRows: 0},
		{view: "keyed", created: "CREATE MATERIALIZED VIEW `keyed` ENGINE = MergeTree ORDER BY c SETTINGS index_granularity = 8192 AS", restoredRows: 0},
		{view: "routed", created: "CREATE MATERIALIZED VIEW `routed` TO `dst` AS", restoredRows: 17},
	}
	for _, test := range tests {
		t.Run(test.view, func(t *testing.T) {
			c := qt.New(t)
			url, _ := clickHouseViewStorageFixture(c)
			conn := connectDevDialect(c, url)
			rebuildExec(c, conn, "INSERT INTO src VALUES (1, 17)")
			stored := make(map[string]string, 3)
			for _, view := range []string{"plain", "keyed", "routed"} {
				stored[view] = materializedStorageStatement(c, conn, view)
			}
			schema := inspectedWithoutMaterializedView(c, url, test.view)
			migrations := filepath.Join(c.TempDir(), "migrations")
			c.Assert(os.MkdirAll(migrations, 0o755), qt.IsNil)

			generated := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "generate",
				"--db-url", url, "--schema-file", schema, "--migrations-dir", migrations, "--name", "remove_view",
			)

			c.Assert(generated.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", generated.Stdout, generated.Stderr))
			downs, err := filepath.Glob(filepath.Join(migrations, "*.down.sql"))
			c.Assert(err, qt.IsNil)
			c.Assert(downs, qt.HasLen, 1)
			down, err := os.ReadFile(downs[0])
			c.Assert(err, qt.IsNil)
			c.Assert(string(down), qt.Contains, test.created)
			runPtahNative(c, "migrations", "up", "--db-url", url, "--migrations-dir", migrations, "--allow-destructive")
			var remaining uint64
			c.Assert(conn.QueryRowContext(c.Context(), "SELECT count() FROM system.tables WHERE database = currentDatabase() AND name = ?", test.view).Scan(&remaining), qt.IsNil)
			c.Assert(remaining, qt.Equals, uint64(0))
			runPtahNative(c, "migrations", "down", "--db-url", url, "--migrations-dir", migrations, "--target", "0", "--confirm")

			c.Assert(materializedStorageStatement(c, conn, "plain"), qt.Contains, "ENGINE = MergeTree ORDER BY tuple()")
			c.Assert(materializedStorageStatement(c, conn, "keyed"), qt.Equals, stored["keyed"])
			c.Assert(materializedStorageStatement(c, conn, "routed"), qt.Equals, stored["routed"])
			c.Assert(materializedStorageRows(c, conn, test.view), qt.Equals, test.restoredRows)
			rebuildExec(c, conn, "INSERT INTO src VALUES (2, 23)")
			c.Assert(materializedStorageRows(c, conn, test.view), qt.Equals, test.restoredRows+23)
		})
	}
}

// The SQL schema reader applies DROP VIEW to the description, leaving the
// source table and the other materialized views unchanged.
func inspectedWithoutMaterializedView(c *qt.C, url, view string) string {
	c.Helper()
	inspected := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "inspect", "--db-url", url, "--format", "sql")
	c.Assert(inspected.ExitCode, qt.Equals, 0, qt.Commentf("stderr:\n%s", inspected.Stderr))
	schema := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(schema, []byte(inspected.Stdout+"\nDROP VIEW `"+view+"`;\n"), 0o600), qt.IsNil)
	return schema
}

func materializedStorageStatement(c *qt.C, conn *dbschema.DatabaseConnection, view string) string {
	c.Helper()
	var statement string
	c.Assert(conn.QueryRowContext(c.Context(),
		"SELECT create_table_query FROM system.tables WHERE database = currentDatabase() AND name = ?", view,
	).Scan(&statement), qt.IsNil)
	return statement
}

func materializedStorageRows(c *qt.C, conn *dbschema.DatabaseConnection, view string) uint64 {
	c.Helper()
	var sum uint64
	c.Assert(conn.QueryRowContext(c.Context(), "SELECT sum(c) FROM `"+view+"`").Scan(&sum), qt.IsNil)
	return sum
}
