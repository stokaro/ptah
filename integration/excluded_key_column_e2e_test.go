//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// TestSchemaApplyExcludesAColumnOfAClickHouseSortingKey_HappyPathE2E applies a
// table and compares it with its own file, without one column of its sorting key.
// The key is no constraint, so the rest of it stays in the comparison on both
// sides, and nothing differs.
func TestSchemaApplyExcludesAColumnOfAClickHouseSortingKey_HappyPathE2E(t *testing.T) {
	c := qt.New(t)
	target := createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.ClickHouse), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
	file := writeDeclaredSchema(c, "CREATE TABLE t (a Int32, b Int32, c Int32) ENGINE = MergeTree ORDER BY (a, b);\n")
	applied := runPtahIn(c, "schema", "apply", "--db-url", target, "--schema-file", file, "--auto-approve")
	c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))

	excluded := runPtahIn(c, "schema", "apply", "--db-url", target, "--schema-file", file, "--exclude", "t.b[type=column]", "--dry-run")

	c.Assert(excluded.ExitCode, qt.Equals, 0, historyComment(excluded))
	c.Assert(excluded.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n", historyComment(excluded))
}
