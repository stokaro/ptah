//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// A managed ClickHouse gives its user a Replicated database, and every table
// in it a Replicated engine, the tables that materialized views keep their rows
// in among them. These tests take such a database through the verbs that
// onboard it: export, drift against the export, and a baseline whose history is
// the export.

// managedTables are the table and the views of the database, each view with
// its own place for its rows: a table named with TO, and a table of its own
// with the default replica path and with that path written out. The columns of
// mv_typed are not the ones its query gives, which are a Nullable(String) and a
// UInt64.
var managedTables = []string{
	"CREATE TABLE base (k Date, v String) ENGINE = ReplicatedMergeTree ORDER BY k",
	"CREATE MATERIALIZED VIEW mv_to TO base AS SELECT today() AS k, 'x' AS v FROM base",
	"CREATE MATERIALIZED VIEW mv_engine (k Date, v String) ENGINE = ReplicatedMergeTree ORDER BY k AS SELECT k, v FROM base",
	"CREATE MATERIALIZED VIEW mv_versions (k Date, v String) ENGINE = ReplicatedReplacingMergeTree(k) ORDER BY v AS SELECT k, v FROM base",
	"CREATE MATERIALIZED VIEW mv_typed (v String, cnt Int32) ENGINE = ReplicatedMergeTree ORDER BY v AS SELECT toNullable(v) AS v, count() AS cnt FROM base GROUP BY v",
}

// managedRefreshedView is a view the server fills on a schedule. Each refresh
// replaces the view's table with a new one, which the server allows for a
// Replicated engine in a Replicated database only.
const managedRefreshedView = "CREATE MATERIALIZED VIEW mv_refresh REFRESH EVERY 1 HOUR (k Date, v String, n Int32) " +
	"ENGINE = ReplicatedMergeTree ORDER BY k AS SELECT today() AS k, 'x' AS v, count() AS n FROM numbers(3)"

// The export of such a database describes it: drift against it is empty with
// nothing undecided, and a history made of it baselines the database it was
// taken from. The shadow database may be of either engine, and holds nothing
// afterwards, in its catalog or in Keeper.
func TestManagedClickHouseViewsExportAndBaselineE2E(t *testing.T) {
	tests := []struct {
		name    string
		shadow  func(name string) string
		objects []string
	}{
		{"Replicated shadow database", replicatedDatabaseEngine, append([]string{managedRefreshedView}, managedTables...)},
		{"Atomic shadow database", atomicDatabaseEngine, managedTables},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			target := migratedTarget(c, [][]string{test.objects})
			shadow := keeperDatabase(c, test.shadow)

			inspected := runPtahIn(c, "schema", "inspect", "--db-url", target, "--format", "sql")
			export := filepath.Join(c.TempDir(), "schema.sql")
			c.Assert(os.WriteFile(export, []byte(inspected.Stdout), 0o600), qt.IsNil)
			drift := runPtahIn(c, "schema", "drift", "--db-url", target, "--schema-file", export)
			baselined := runPtahIn(c, "migrations", "baseline", "--db-url", target, "--shadow-db", shadow,
				"--migrations-dir", writeStepDirectory(c, [][]string{{strings.TrimSuffix(strings.TrimSpace(inspected.Stdout), ";")}}),
				"--migrations-engine", "ReplicatedMergeTree",
			)

			c.Assert(inspected.ExitCode, qt.Equals, 0, historyComment(inspected))
			c.Assert(inspected.Stdout, qt.Contains, "CREATE MATERIALIZED VIEW `mv_engine` ENGINE = ReplicatedMergeTree ORDER BY k ")
			c.Assert(inspected.Stdout, qt.Contains, "CREATE MATERIALIZED VIEW `mv_versions` ENGINE = ReplicatedReplacingMergeTree(k) ORDER BY v ")
			c.Assert(inspected.Stdout, qt.Contains, "CREATE MATERIALIZED VIEW `mv_typed` (`v` String, `cnt` Int32) ENGINE = ReplicatedMergeTree ORDER BY v ")
			c.Assert(inspected.Stdout, qt.Not(qt.Contains), "inner")
			c.Assert(inspected.Stdout, qt.Not(qt.Contains), "not captured")
			c.Assert(drift.ExitCode, qt.Equals, 0, historyComment(drift))
			c.Assert(drift.Stdout, qt.Equals, "No schema drift detected.\n", historyComment(drift))
			c.Assert(baselined.ExitCode, qt.Equals, 0, historyComment(baselined))
			c.Assert(baselined.Stdout+baselined.Stderr, qt.Contains, "Baselined 1 migration(s) through version 1", historyComment(baselined))
			c.Assert(catalogReadBack(c, shadow, []string{heldTables, leakedReplicaPaths}), qt.DeepEquals, [][]string{{}, {"0"}})
		})
	}
}

// A history that does not build the views is refused for that reason, and the
// refusal names a view. A comparison that cannot read a view's storage says
// instead that it is incomplete, which no history the operator writes can fix.
func TestManagedClickHouseViewsOutsideTheHistoryFailTheBaselineE2E(t *testing.T) {
	c := qt.New(t)
	target := migratedTarget(c, [][]string{managedTables})
	shadow := keeperDatabase(c, replicatedDatabaseEngine)

	got := runPtahIn(c, "migrations", "baseline", "--db-url", target, "--shadow-db", shadow,
		"--migrations-dir", writeStepDirectory(c, [][]string{managedTables[:1]}), "--migrations-engine", "ReplicatedMergeTree")

	c.Assert(got.ExitCode, qt.Equals, 2, historyComment(got))
	c.Assert(got.Stderr, qt.Contains, "baseline shadow check failed: extra materialized view mv_engine", historyComment(got))
	c.Assert(got.Stderr, qt.Not(qt.Contains), "incomplete", historyComment(got))
}

// refreshTables lists the tables of the URL's database a refresh fills before
// it gives them to the view, by the name the server gives them.
const refreshTables = "SELECT name FROM system.tables WHERE database = currentDatabase() AND startsWith(name, '.tmp.')"

// runningRefresh waits until the server fills a table for a refresh in
// database, and returns that table's name.
func runningRefresh(c *qt.C, database string) []string {
	c.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		tables := catalogReadBack(c, database, []string{refreshTables})[0]
		if len(tables) != 0 || time.Now().After(deadline) {
			return tables
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// The table a refresh fills belongs to the view, as the table it replaces does.
// It is no object of the schema: an export that holds it recreates it as a
// table nobody asked for, and a later drift reports it missing. The query of
// this view keeps one refresh running for the whole test, and the same table is
// there before the export and after it.
func TestClickHouseExportDuringARefreshE2E(t *testing.T) {
	const slow = "SELECT toUInt64(sleepEachRow(1)) AS k FROM numbers(120) SETTINGS max_block_size = 1"
	tests := []struct {
		name     string
		database func(name string) string
		engine   string
	}{
		{"Replicated database", replicatedDatabaseEngine, "ReplicatedMergeTree"},
		{"Atomic database", atomicDatabaseEngine, "MergeTree"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := keeperDatabase(c, test.database)
			_, err := connectDevDialect(c, database).ExecContext(c.Context(),
				"CREATE MATERIALIZED VIEW mv REFRESH EVERY 1 HOUR ENGINE = "+test.engine+" ORDER BY k AS "+slow)
			c.Assert(err, qt.IsNil)

			before := runningRefresh(c, database)
			inspected := runPtahIn(c, "schema", "inspect", "--db-url", database, "--format", "sql")
			after := runningRefresh(c, database)

			c.Assert(before, qt.HasLen, 1)
			c.Assert(after, qt.DeepEquals, before)
			c.Assert(inspected.ExitCode, qt.Equals, 0, historyComment(inspected))
			c.Assert(inspected.Stdout, qt.Contains, "CREATE MATERIALIZED VIEW `mv` REFRESH EVERY 1 HOUR ENGINE = "+test.engine+" ORDER BY k ")
			c.Assert(inspected.Stdout+inspected.Stderr, qt.Not(qt.Contains), "tmp", historyComment(inspected))
			c.Assert(inspected.Stdout, qt.Not(qt.Contains), "CREATE TABLE", historyComment(inspected))
		})
	}
}

// A view that sends its rows to another database refreshes there, so the
// database of the target holds the table the refresh fills and no view it could
// belong to. The export of that database leaves the table out, and one of the
// same form that belongs to no view stays in.
func TestClickHouseExportDuringARefreshFromAnotherDatabaseE2E(t *testing.T) {
	const other = ".tmp.inner_id.00000000-1111-2222-3333-444444444444"
	for _, line := range storedViewLines {
		t.Run(line.name, func(t *testing.T) {
			c := qt.New(t)
			// The view's database is created last, so it is dropped first and ends
			// the refresh, which the drop of the target would otherwise wait for.
			target := createdDevDialectDatabase(c, dbtarget.URL(c, line.engine), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			home := createdDevDialectDatabase(c, dbtarget.URL(c, line.engine), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			name := catalogReadBack(c, target, []string{"SELECT currentDatabase()"})[0][0]
			for _, statement := range []string{
				"CREATE TABLE " + name + ".dst (k UInt64) ENGINE = MergeTree ORDER BY k",
				"CREATE TABLE " + name + ".`" + other + "` (k UInt64) ENGINE = MergeTree ORDER BY k",
				"CREATE MATERIALIZED VIEW mv REFRESH EVERY 1 HOUR TO " + name + ".dst AS " +
					"SELECT toUInt64(sleepEachRow(1)) AS k FROM numbers(120) SETTINGS max_block_size = 1",
			} {
				_, err := connectDevDialect(c, home).ExecContext(c.Context(), statement)
				c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
			}

			before := refreshBeside(c, target, other)
			inspected := runPtahIn(c, "schema", "inspect", "--db-url", target, "--format", "sql")
			after := refreshBeside(c, target, other)

			c.Assert(before, qt.HasLen, 1)
			c.Assert(after, qt.DeepEquals, before)
			c.Assert(inspected.ExitCode, qt.Equals, 0, historyComment(inspected))
			c.Assert(inspected.Stdout, qt.Contains, "CREATE TABLE `dst`", historyComment(inspected))
			c.Assert(inspected.Stdout, qt.Contains, "CREATE TABLE `"+other+"`", historyComment(inspected))
			c.Assert(inspected.Stdout, qt.Not(qt.Contains), before[0], historyComment(inspected))
		})
	}
}

// refreshBeside is [runningRefresh] for a database that holds the table other,
// which it does not return.
func refreshBeside(c *qt.C, database, other string) []string {
	c.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		tables := catalogReadBack(c, database, []string{refreshTables + " AND name != '" + other + "'"})[0]
		if len(tables) != 0 || time.Now().After(deadline) {
			return tables
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// The server creates the table a refresh fills with CREATE OR REPLACE, so for a
// moment the table has the name of a replacement: `_tmp_replace_`, a hash of
// the database and the name it will have, and a random number. No test can wait
// for that moment, so this one creates a table of that name, the hash taken
// from the server's own function, and one that differs in the hash alone. The
// first belongs to the view and is not exported. The second is a table like any
// other: a prefix alone does not make a table the view's.
func TestClickHouseExportKnowsAReplacementOfARefreshE2E(t *testing.T) {
	for _, line := range storedViewLines {
		t.Run(line.name, func(t *testing.T) {
			c := qt.New(t)
			database := createdDevDialectDatabase(c, dbtarget.URL(c, line.engine), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			conn := connectDevDialect(c, database)
			_, err := conn.ExecContext(c.Context(), "CREATE MATERIALIZED VIEW mv REFRESH EVERY 1 HOUR ENGINE = MergeTree ORDER BY k AS SELECT 1 AS k")
			c.Assert(err, qt.IsNil)
			names := catalogReadBack(c, database, []string{
				"SELECT concat('_tmp_replace_', leftPad(lower(hex(sipHash64(concat(currentDatabase(), '.tmp.inner_id.', toString(uuid))))), 16, '0'), '_00112233aabbccdd') " +
					"FROM system.tables WHERE database = currentDatabase() AND name = 'mv'",
			})[0]
			const other = "_tmp_replace_0123456789abcdef_00112233aabbccdd"
			for _, name := range append([]string{other}, names...) {
				_, err := conn.ExecContext(c.Context(), "CREATE TABLE "+name+" (k UInt8) ENGINE = MergeTree ORDER BY k")
				c.Assert(err, qt.IsNil)
			}

			inspected := runPtahIn(c, "schema", "inspect", "--db-url", database, "--format", "sql")

			c.Assert(names, qt.HasLen, 1)
			c.Assert(inspected.ExitCode, qt.Equals, 0, historyComment(inspected))
			c.Assert(inspected.Stdout, qt.Not(qt.Contains), names[0], historyComment(inspected))
			c.Assert(inspected.Stdout, qt.Contains, "CREATE TABLE `"+other+"`", historyComment(inspected))
		})
	}
}
