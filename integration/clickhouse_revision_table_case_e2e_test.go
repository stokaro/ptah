//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// TestGenerateKeepsATableThatDiffersFromTheRevisionTableInCaseE2E plans, on a
// database that holds the user tables Schema_Migrations and Users, a schema
// that declares both and adds the table extra, and applies the plan.
// ClickHouse keeps table names apart by case, so Schema_Migrations is a table
// of the user's and not the revision table schema_migrations: the plan creates
// extra alone, the apply succeeds, and the database holds every table. Read as
// the revision table, Schema_Migrations is missing from the read, the plan
// creates it, and the apply fails because the table exists.
func TestGenerateKeepsATableThatDiffersFromTheRevisionTableInCaseE2E(t *testing.T) {
	tests := []struct {
		name   string
		engine dbtarget.Engine
	}{
		{name: "26.11", engine: dbtarget.ClickHouse},
		{name: "24.10", engine: dbtarget.ClickHouse2410},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := createdDevDialectDatabase(c, dbtarget.URL(c, test.engine), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			conn := connectDevDialect(c, database)
			rebuildExec(c, conn,
				"CREATE TABLE `Schema_Migrations` (`id` UInt64) ENGINE = MergeTree ORDER BY id",
				"CREATE TABLE `Users` (`id` UInt64) ENGINE = MergeTree ORDER BY id")
			inspected := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "inspect", "--db-url", database, "--format", "sql")
			c.Assert(inspected.ExitCode, qt.Equals, 0, historyComment(inspected))
			schema := filepath.Join(c.TempDir(), "schema.sql")
			c.Assert(os.WriteFile(schema, []byte(inspected.Stdout+
				"\nCREATE TABLE `extra` (`id` UInt64) ENGINE = MergeTree ORDER BY id;\n"), 0o600), qt.IsNil)
			migrations := filepath.Join(c.TempDir(), "migrations")
			c.Assert(os.MkdirAll(migrations, 0o750), qt.IsNil)

			generated := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "generate",
				"--db-url", database, "--schema-file", schema, "--migrations-dir", migrations, "--name", "extra")
			ups, err := filepath.Glob(filepath.Join(migrations, "*.up.sql"))
			c.Assert(err, qt.IsNil)
			applied := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "up", "--db-url", database, "--migrations-dir", migrations)

			c.Assert(generated.ExitCode, qt.Equals, 0, historyComment(generated))
			c.Assert(ups, qt.HasLen, 1)
			up, err := os.ReadFile(ups[0])
			c.Assert(err, qt.IsNil)
			c.Assert(string(up), qt.Contains, "CREATE TABLE `extra`")
			c.Assert(string(up), qt.Not(qt.Contains), "Schema_Migrations")
			c.Assert(string(up), qt.Not(qt.Contains), "CREATE TABLE `Users`")
			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			rows, err := conn.QueryContext(c.Context(), "SELECT name FROM system.tables WHERE database = currentDatabase() ORDER BY name")
			c.Assert(err, qt.IsNil)
			var names []string
			for rows.Next() {
				var name string
				c.Assert(rows.Scan(&name), qt.IsNil)
				names = append(names, name)
			}
			c.Assert(rows.Err(), qt.IsNil)
			c.Assert(rows.Close(), qt.IsNil)
			c.Assert(slices.Contains(names, "extra"), qt.IsTrue, qt.Commentf("%v", names))
			c.Assert(slices.Contains(names, "Schema_Migrations"), qt.IsTrue, qt.Commentf("%v", names))
			c.Assert(slices.Contains(names, "schema_migrations"), qt.IsTrue, qt.Commentf("%v", names))
		})
	}
}
