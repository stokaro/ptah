//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// rowSecurityHistory is row level security and statistics over a table and a
// column whose names are also words for a kind of object. The guard reads the
// kind where the statement puts it, so each statement changes one table of the
// dev database and replays.
const rowSecurityHistory = `CREATE TABLE "user" (id int, role text, server text);
CREATE POLICY own ON "user" USING (id = 1);
CREATE POLICY by_role ON "user" USING (role = 'x');
CREATE POLICY by_server ON "user" AS PERMISSIVE FOR SELECT TO PUBLIC USING (server = 'x');
CREATE STATISTICS by_role_server ON role, server FROM "user";
ALTER POLICY by_role ON "user" USING (role = 'y');
DROP POLICY IF EXISTS by_server ON "user";
`

// TestReplayObjectKindE2E_HappyPath replays rowSecurityHistory with no trust.
func TestReplayObjectKindE2E_HappyPath(t *testing.T) {
	c := qt.New(t)
	h, dev := newPgDumpHistory(c, dbtarget.PostgreSQL)
	writePgDumpMigration(c, h, 1, "policies", rowSecurityHistory, "SELECT 1;\n")

	got := pgDumpRun(c, h, "migrations", "validate", "--migrations-dir", h.dir, "--dev-url", dev)

	c.Assert(got, qt.Contains, "migration SQL validated on dev database")
}

// informationSchemaWrites are histories that leave a relation in
// information_schema, which no cleanup empties, with the query that counts it.
var informationSchemaWrites = []struct {
	name, up, count string
}{
	{
		// The index is named on, which is not the ON keyword.
		name:  "an index named on",
		up:    `CREATE INDEX "on" ON information_schema.sql_features (feature_id);`,
		count: "SELECT count(*) FROM pg_catalog.pg_indexes WHERE schemaname = 'information_schema' AND indexname = 'on'",
	},
	{
		name:  "a table moved there",
		up:    "CREATE TABLE moved_table (id int);\nALTER TABLE moved_table SET SCHEMA information_schema;",
		count: "SELECT count(*) FROM pg_catalog.pg_tables WHERE schemaname = 'information_schema' AND tablename = 'moved_table'",
	},
}

// TestReplayObjectKindE2E_FailurePath replays each history with no trust and
// reads the dev database back: information_schema holds nothing of it.
func TestReplayObjectKindE2E_FailurePath(t *testing.T) {
	for _, test := range informationSchemaWrites {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			h, dev := newPgDumpHistory(c, dbtarget.PostgreSQL)

			got := pgDumpRefused(c, h, dev, test.up+"\n")

			c.Assert(got, qt.Contains, `rejects protected namespace "information_schema" mutation because`)
			c.Assert(pgDumpQuery[int](c, dev, test.count), qt.Equals, 0)
		})
	}
}

// TestReplayObjectKindE2E_ClickHouseDefinerHappyPath replays views whose
// DEFINER clause is written without =, which ClickHouse takes, so the kind of
// object stands after it.
func TestReplayObjectKindE2E_ClickHouseDefinerHappyPath(t *testing.T) {
	c := qt.New(t)
	shadow := createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.ClickHouse), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
	dir := writeStepDirectory(c, [][]string{{
		"CREATE TABLE t (x Int32) ENGINE = MergeTree ORDER BY x",
		"CREATE DEFINER CURRENT_USER VIEW v AS SELECT x FROM t",
		"CREATE DEFINER CURRENT_USER SQL SECURITY NONE MATERIALIZED VIEW mv ENGINE = MergeTree ORDER BY x " +
			"AS SELECT x FROM t",
	}})

	got := runPtahIn(c, "migrations", "checkpoint", "--migrations-dir", dir, "--shadow-db", shadow, "--dry-run")

	c.Assert(got.ExitCode, qt.Equals, 0, historyComment(got))
}
