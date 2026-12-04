//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// clickHouseNullSafeSchema keeps the Nullable column n in the sorting key
// through the null-safe comparison, and stores the comparison's other spelling
// in a DEFAULT. Measured on 24.10.4 and 25.8.33, the server creates such a
// table and refuses every INSERT with `Function isNotDistinctFrom can be used
// only in the JOIN ON section`; 25.10.7 and 26.11.9 create, fill and read it.
const clickHouseNullSafeSchema = "CREATE TABLE nullsafe (\n" +
	"  id Int32,\n" +
	"  n Nullable(Int32),\n" +
	"  d UInt8 DEFAULT n IS NOT DISTINCT FROM 0\n" +
	") ENGINE = MergeTree\n" +
	"ORDER BY (id, n <=> 0);\n"

// nullSafeTables reads the tables the scratch database holds.
var nullSafeTables = []string{"SELECT name FROM system.tables WHERE database = currentDatabase()"}

// writeNullSafeSchema writes clickHouseNullSafeSchema to a file of its own.
func writeNullSafeSchema(c *qt.C) string {
	c.Helper()
	file := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(file, []byte(clickHouseNullSafeSchema), 0o600), qt.IsNil)
	return file
}

// TestClickHouseNullSafeComparisonRefusedBelow2510E2E applies the schema to a
// 24.10 server. The capabilities of its version lack the key, so the plan is
// refused before any statement runs, and the database holds no table.
// Without the refusal the apply creates the table and exits 0, and the table
// then refuses every row.
func TestClickHouseNullSafeComparisonRefusedBelow2510E2E(t *testing.T) {
	c := qt.New(t)
	database := createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.ClickHouse2410), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
	file := writeNullSafeSchema(c)

	refused := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file", file, "--auto-approve")
	tables := catalogReadBack(c, database, nullSafeTables)

	c.Assert(refused.ExitCode, qt.Not(qt.Equals), 0, historyComment(refused))
	c.Assert(refused.Stderr, qt.Contains, `unsupported feature: ClickHouse: the ORDER BY of table "nullsafe" holds the null-safe `+
		"comparison <=>, which ClickHouse 25.10 and newer evaluate outside JOIN ON; an older server accepts the table and "+
		"then refuses every row with `Function isNotDistinctFrom can be used only in the JOIN ON section`.", historyComment(refused))
	c.Assert(tables, qt.DeepEquals, [][]string{{}})
}

// TestClickHouseNullSafeComparisonAppliesOn2510E2E applies the same schema to
// the current server, whose version selects ClickHouse2510. The table is
// created, takes a row with a NULL in the key, and reads it back, the second
// apply plans nothing, and schema inspect reads the table back as SQL.
func TestClickHouseNullSafeComparisonAppliesOn2510E2E(t *testing.T) {
	c := qt.New(t)
	database := createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.ClickHouse), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
	file := writeNullSafeSchema(c)
	args := []string{"schema", "apply", "--db-url", database, "--schema-file", file, "--auto-approve"}

	applied := runPtahIn(c, args...)
	c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
	conn := connectDevDialect(c, database)
	_, err := conn.ExecContext(c.Context(), "INSERT INTO nullsafe (id, n) VALUES (1, NULL), (2, 0)")
	c.Assert(err, qt.IsNil)
	again := runPtahIn(c, args...)
	inspected := runPtahIn(c, "schema", "inspect", "--db-url", database, "--format", "sql")
	rows := catalogReadBack(c, database, []string{
		"SELECT concat(toString(id), ' ', ifNull(toString(n), 'NULL'), ' ', toString(d)) FROM nullsafe",
		"SELECT sorting_key FROM system.tables WHERE database = currentDatabase() AND name = 'nullsafe'",
	})

	c.Assert(again.ExitCode, qt.Equals, 0, historyComment(again))
	c.Assert(again.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n", historyComment(again))
	c.Assert(inspected.ExitCode, qt.Equals, 0, historyComment(inspected))
	c.Assert(inspected.Stdout, qt.Contains, "ORDER BY (id, n <=> 0)", historyComment(inspected))
	c.Assert(rows, qt.DeepEquals, [][]string{
		{"1 NULL 0", "2 0 1"},
		{"id, n <=> 0"},
	})
}
