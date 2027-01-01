//go:build integration

package integration_test

import (
	"context"
	"testing"
	"time"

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

// TestSchemaApplyExcludesAColumnOfAnOracleKey_HappyPathE2E holds keys over (b, a)
// in tables whose file declares another key, and leaves the column b out. Oracle
// takes one key per table, and the held one is out of the selection, so nothing
// of the keys is planned.
func TestSchemaApplyExcludesAColumnOfAnOracleKey_HappyPathE2E(t *testing.T) {
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	_, dbURL, conn := oracleCaseSensitiveAccount(c, ctx)
	const columns = " (a NUMBER(10) NOT NULL, b NUMBER(10) NOT NULL, c NUMBER(10) NOT NULL, "
	runAsAccount(c, ctx, conn, []string{
		"CREATE TABLE gs" + columns + "PRIMARY KEY (b, a))",
		"CREATE TABLE gm" + columns + "PRIMARY KEY (b, a))",
		"CREATE TABLE nm" + columns + "CONSTRAINT nm_pk PRIMARY KEY (b, a))",
	})
	file := writeDeclaredSchema(c, "CREATE TABLE gs"+columns+"PRIMARY KEY (a));\nCREATE TABLE gm"+columns+"PRIMARY KEY (c));\n"+
		"CREATE TABLE nm"+columns+"CONSTRAINT nm_pk PRIMARY KEY (c));\n")

	excluded := runPtahIn(c, "schema", "apply", "--db-url", dbURL, "--schema-file", file, "--exclude", "*.B[type=column]", "--dry-run")

	c.Assert(excluded.ExitCode, qt.Equals, 0, historyComment(excluded))
	c.Assert(excluded.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n", historyComment(excluded))
}
