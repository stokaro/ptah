//go:build integration

package integration_test

import (
	"regexp"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// limitedDropDatabase drops a test's database on a server whose
// configuration limits the size of a dropped table, so a run that leaves a
// table holding a row behind does not leave the database too.
const limitedDropDatabase = "DROP DATABASE IF EXISTS %s" + dropTail

// droppedKind is the start of a planned ClickHouse drop: the drop of a
// materialized view's storage table up to the UUID its name carries, or the
// statement's kind.
var droppedKind = regexp.MustCompile("^DROP (TABLE IF EXISTS `[^`]+`\\.`\\.inner_id\\.|VIEW|TABLE)")

// storageViews creates, in the URL's database, two materialized views
// holding rows of the table src: one created with TO INNER UUID and one
// without, and a table keep holding a row.
func storageViews(c *qt.C, target string) {
	c.Helper()
	conn := connectDevDialect(c, target)
	var inner string
	c.Assert(conn.QueryRowContext(c.Context(), "SELECT toString(generateUUIDv4())").Scan(&inner), qt.IsNil)
	for _, statement := range []string{
		"CREATE TABLE src (x UInt64) ENGINE = MergeTree ORDER BY x",
		"CREATE TABLE keep (x UInt64) ENGINE = MergeTree ORDER BY x",
		"CREATE MATERIALIZED VIEW inner_uuid TO INNER UUID '" + inner + "' ENGINE = MergeTree ORDER BY x AS SELECT x FROM src",
		"CREATE MATERIALIZED VIEW plain ENGINE = MergeTree ORDER BY x AS SELECT x FROM src",
		"INSERT INTO src VALUES (1), (2)",
		"INSERT INTO keep VALUES (1)",
	} {
		_, err := conn.ExecContext(c.Context(), statement)
		c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
	}
}

// A server whose configuration limits the size of a dropped table to 1 byte
// refuses DROP VIEW of a materialized view holding a row on 24.10 with code
// 359, whatever the statement's settings say, since 24.10 drops the view's
// storage table under the server's limit. So every cleanup drops the storage
// first, under the drop settings, and the view after it: the reset of db
// drop-all, and the plan of a scoped schema clean, which keeps the table the
// selection excludes. A view created with TO INNER UUID names its storage
// after its own UUID too, and goes the same way. Without the storage first
// the scoped clean fails on 24.10 at DROP VIEW with code 359 and leaves every
// object; 26.11 drops the view and its storage in either order.
func TestCleanupDropsAViewStorageFirstUnderAServerDropLimitE2E(t *testing.T) {
	tests := []struct {
		name    string
		engine  dbtarget.Engine
		program clirun.Target
		verb    []string
		want    [][]string
	}{
		{
			name: "26.11/db drop-all", engine: dbtarget.ClickHouseDropLimit, program: clirun.Ptah,
			verb: []string{"db", "drop-all", "--auto-approve", "--db-url"}, want: [][]string{{}},
		},
		{
			name: "24.10/db drop-all", engine: dbtarget.ClickHouse2410DropLimit, program: clirun.Ptah,
			verb: []string{"db", "drop-all", "--auto-approve", "--db-url"}, want: [][]string{{}},
		},
		{
			name: "26.11/schema clean --exclude", engine: dbtarget.ClickHouseDropLimit, program: clirun.Compat,
			verb: []string{"schema", "clean", "--exclude", "keep", "--auto-approve", "--url"}, want: [][]string{{"keep MergeTree"}},
		},
		{
			name: "24.10/schema clean --exclude", engine: dbtarget.ClickHouse2410DropLimit, program: clirun.Compat,
			verb: []string{"schema", "clean", "--exclude", "keep", "--auto-approve", "--url"}, want: [][]string{{"keep MergeTree"}},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			target := createdDevDialectDatabase(c, dbtarget.URL(c, test.engine), limitedDropDatabase, renameInPath)
			storageViews(c, target)

			got := clirun.Run(c, test.program, clirun.Options{Dir: c.TempDir()}, append(test.verb, target)...)

			c.Assert(got.ExitCode, qt.Equals, 0, historyComment(got))
			c.Assert(catalogReadBack(c, target, []string{heldTables}), qt.DeepEquals, test.want)
		})
	}
}

// The dry run of db drop-all lists the drops in the order the reset runs
// them: the storage table of each materialized view first, then the views,
// then the tables.
func TestDBDropAllDryRunListsAViewStorageFirstE2E(t *testing.T) {
	tests := []struct {
		name   string
		engine dbtarget.Engine
	}{
		{name: "26.11", engine: dbtarget.ClickHouseDropLimit},
		{name: "24.10", engine: dbtarget.ClickHouse2410DropLimit},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			target := createdDevDialectDatabase(c, dbtarget.URL(c, test.engine), limitedDropDatabase, renameInPath)
			storageViews(c, target)

			plan := runPtahIn(c, "db", "drop-all", "--db-url", target, "--dry-run")

			c.Assert(plan.ExitCode, qt.Equals, 0, historyComment(plan))
			var kinds []string
			for _, change := range plannedCleanupChanges(plan.Stdout) {
				kinds = append(kinds, droppedKind.FindString(change))
			}
			c.Assert(kinds, qt.DeepEquals, []string{
				"DROP TABLE IF EXISTS `" + databaseNameOf(c, target) + "`.`.inner_id.",
				"DROP TABLE IF EXISTS `" + databaseNameOf(c, target) + "`.`.inner_id.",
				"DROP VIEW",
				"DROP VIEW",
				"DROP TABLE",
				"DROP TABLE",
			}, qt.Commentf("%s", plan.Stdout))
		})
	}
}

// The dev cleanup a replay ends with is the realm cleanup, which drops in
// the reset's order, from the reset's inventory: a history of tables holding
// rows and a materialized view replays into the dev database of a server
// whose configuration limits the size of a dropped table, and the cleanup
// leaves the database empty. 24.10 has no row: the realm cleanup refuses a
// server older than 24.11 before it drops anything, since it cannot prove
// with CHECK GRANT that it sees the whole catalog.
func TestMigrationsValidateCleansTheDevDatabaseUnderAServerDropLimitE2E(t *testing.T) {
	c := qt.New(t)
	dev := createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.ClickHouseDropLimit), limitedDropDatabase, renameInPath)
	dir := writeStepDirectory(c, dropSizeHistory())
	hashed := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()}, "migrations", "hash", "--dir", dir)
	c.Assert(hashed.ExitCode, qt.Equals, 0, historyComment(hashed))

	got := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()},
		"migrations", "validate", "--dir", dir, "--dev-url", dev)

	c.Assert(got.ExitCode, qt.Equals, 0, historyComment(got))
	c.Assert(catalogReadBack(c, dev, []string{heldTables}), qt.DeepEquals, [][]string{{}})
}
