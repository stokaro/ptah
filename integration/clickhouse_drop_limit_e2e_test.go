//go:build integration

package integration_test

import (
	"context"
	"fmt"
	"regexp"
	"slices"
	"strings"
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
// materialized view's storage table, or of the table a refresh of a
// refreshable view writes, up to the UUID its name carries, or the
// statement's kind.
var droppedKind = regexp.MustCompile("^DROP (TABLE IF EXISTS `[^`]+`\\.`\\.(tmp\\.)?inner_id\\.|VIEW|TABLE)")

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

// A materialized view named to, or as, owns the storage its UUID names like
// any other: the server stores its name without quotes, 24.10 for both names
// and 26.11 for to, as in `CREATE MATERIALIZED VIEW db.to (...) ENGINE = ...`,
// and the cleanup reads past that name to the storage clause. Without it the
// cleanup reads the name as a TO target, leaves the storage to DROP VIEW, and
// db drop-all fails on 24.10 with code 359 and leaves every object.
func TestCleanupDropsTheStorageOfAViewNamedLikeAKeywordE2E(t *testing.T) {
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
			conn := connectDevDialect(c, target)
			for _, statement := range []string{
				"CREATE TABLE src (x UInt64) ENGINE = MergeTree ORDER BY x",
				"CREATE MATERIALIZED VIEW `to` ENGINE = MergeTree ORDER BY x AS SELECT x FROM src",
				"CREATE MATERIALIZED VIEW `as` ENGINE = MergeTree ORDER BY x AS SELECT x FROM src",
				"INSERT INTO src VALUES (1), (2)",
			} {
				_, err := conn.ExecContext(c.Context(), statement)
				c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
			}

			got := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()}, "db", "drop-all", "--auto-approve", "--db-url", target)

			c.Assert(got.ExitCode, qt.Equals, 0, historyComment(got))
			c.Assert(catalogReadBack(c, target, []string{heldTables}), qt.DeepEquals, [][]string{{}})
		})
	}
}

// engineDatabase creates a scratch database of the database engine engine
// through adminURL, under allow_deprecated_database_ordinary, which the server
// needs to create an Ordinary one, and returns the URL naming it.
func engineDatabase(c *qt.C, adminURL, engine string) string {
	c.Helper()
	admin := connectDevDialect(c, adminURL)
	name := devDialectScratchName()
	creator := connectDevDialect(c, adminURL+"?allow_deprecated_database_ordinary=1")
	_, err := creator.ExecContext(c.Context(), "CREATE DATABASE "+name+" ENGINE = "+engine)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() {
		_, dropErr := admin.ExecContext(context.WithoutCancel(c.Context()), fmt.Sprintf(limitedDropDatabase, name))
		c.Check(dropErr, qt.IsNil)
	})
	return renameInPath(c, adminURL, name)
}

// In an Ordinary or a Memory database, which give every object the UUID of
// zeros, a materialized view's storage is named after the view,
// ".inner.<name>", and both lines drop it under the server's limit when DROP
// VIEW drops it: measured on 26.11 and 24.10 with a limit of 1 byte, DROP VIEW
// fails with code 359 on ".inner.mvo" whatever the statement's settings say.
// So the reset and a scoped clean drop that storage first. Without it db
// drop-all and the scoped clean fail at DROP VIEW with code 359 and leave
// every object. The reset also drops ".inner.mvt", the user's table that mvt
// sends its rows to, as a table after the views: mvt owns no storage.
func TestCleanupDropsAZeroUUIDViewStorageFirstUnderAServerDropLimitE2E(t *testing.T) {
	const (
		target = "CREATE TABLE `.inner.mvt` (x UInt64) ENGINE = MergeTree ORDER BY x"
		toView = "CREATE MATERIALIZED VIEW mvt TO `.inner.mvt` AS SELECT x FROM src"
	)
	dropAll := []string{"db", "drop-all", "--auto-approve", "--db-url"}
	clean := []string{"schema", "clean", "--exclude", "keep", "--auto-approve", "--url"}
	tests := []struct {
		name     string
		engine   dbtarget.Engine
		database string
		program  clirun.Target
		verb     []string
		extra    []string
		want     [][]string
	}{
		{
			name: "26.11/Ordinary/db drop-all", engine: dbtarget.ClickHouseDropLimit, database: "Ordinary", program: clirun.Ptah,
			verb: dropAll, extra: []string{target, toView}, want: [][]string{{}},
		},
		{
			name: "24.10/Ordinary/db drop-all", engine: dbtarget.ClickHouse2410DropLimit, database: "Ordinary", program: clirun.Ptah,
			verb: dropAll, extra: []string{target, toView}, want: [][]string{{}},
		},
		{
			name: "26.11/Ordinary/schema clean --exclude", engine: dbtarget.ClickHouseDropLimit, database: "Ordinary", program: clirun.Compat,
			verb: clean, want: [][]string{{"keep MergeTree"}},
		},
		{
			name: "24.10/Ordinary/schema clean --exclude", engine: dbtarget.ClickHouse2410DropLimit, database: "Ordinary", program: clirun.Compat,
			verb: clean, want: [][]string{{"keep MergeTree"}},
		},
		{
			name: "26.11/Memory/db drop-all", engine: dbtarget.ClickHouseDropLimit, database: "Memory", program: clirun.Ptah,
			verb: dropAll, extra: []string{target, toView}, want: [][]string{{}},
		},
		{
			name: "24.10/Memory/db drop-all", engine: dbtarget.ClickHouse2410DropLimit, database: "Memory", program: clirun.Ptah,
			verb: dropAll, extra: []string{target, toView}, want: [][]string{{}},
		},
		{
			name: "26.11/Memory/schema clean --exclude", engine: dbtarget.ClickHouseDropLimit, database: "Memory", program: clirun.Compat,
			verb: clean, want: [][]string{{"keep MergeTree"}},
		},
		{
			name: "24.10/Memory/schema clean --exclude", engine: dbtarget.ClickHouse2410DropLimit, database: "Memory", program: clirun.Compat,
			verb: clean, want: [][]string{{"keep MergeTree"}},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			target := engineDatabase(c, dbtarget.URL(c, test.engine), test.database)
			conn := connectDevDialect(c, target)
			statements := append([]string{
				"CREATE TABLE src (x UInt64) ENGINE = MergeTree ORDER BY x",
				"CREATE TABLE keep (x UInt64) ENGINE = MergeTree ORDER BY x",
				"CREATE MATERIALIZED VIEW mvo ENGINE = MergeTree ORDER BY x AS SELECT x FROM src",
			}, test.extra...)
			statements = append(statements, "INSERT INTO src VALUES (1), (2)", "INSERT INTO keep VALUES (1)")
			for _, statement := range statements {
				_, err := conn.ExecContext(c.Context(), statement)
				c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
			}

			got := clirun.Run(c, test.program, clirun.Options{Dir: c.TempDir()}, append(test.verb, target)...)

			c.Assert(got.ExitCode, qt.Equals, 0, historyComment(got))
			c.Assert(catalogReadBack(c, target, []string{heldTables}), qt.DeepEquals, test.want)
		})
	}
}

// A materialized view created with TO a table the user named
// ".inner_id.<the view's UUID>", the name the server gives the storage of a
// view of that UUID, owns no storage: the server stores the view with its TO
// target. A scoped clean that selects the view drops the view and keeps the
// table, which the selection never named, with its row. Without the read of
// the stored TO the plan drops the table as the view's storage.
func TestSchemaCleanKeepsAViewTargetNamedLikeItsStorageE2E(t *testing.T) {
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
			target := createdDevDialectDatabase(c, dbtarget.URL(c, test.engine), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			conn := connectDevDialect(c, target)
			var uuid string
			c.Assert(conn.QueryRowContext(c.Context(), "SELECT toString(generateUUIDv4())").Scan(&uuid), qt.IsNil)
			for _, statement := range []string{
				"CREATE TABLE src (x UInt64) ENGINE = MergeTree ORDER BY x",
				"CREATE TABLE `.inner_id." + uuid + "` (x UInt64) ENGINE = MergeTree ORDER BY x",
				"CREATE MATERIALIZED VIEW mvc UUID '" + uuid + "' TO `.inner_id." + uuid + "` AS SELECT x FROM src",
				"INSERT INTO src VALUES (1)",
			} {
				_, err := conn.ExecContext(c.Context(), statement)
				c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
			}

			got := clirun.Run(c, clirun.Compat, clirun.Options{Dir: c.TempDir()},
				"schema", "clean", "--include", "mvc", "--auto-approve", "--url", target)

			c.Assert(got.ExitCode, qt.Equals, 0, historyComment(got))
			c.Assert(catalogReadBack(c, target, []string{heldTables, "SELECT toString(count()) FROM `.inner_id." + uuid + "`"}),
				qt.DeepEquals, [][]string{{".inner_id." + uuid + " MergeTree", "src MergeTree"}, {"1"}})
		})
	}
}

// RENAME TABLE moves a materialized view's storage to another name with its
// UUID, and the view keeps writing into it: measured on 24.10 and 26.11, a
// user can then create a table under the storage's former name,
// ".inner_id.<the view's UUID>". A scoped clean that selects the view drops
// the renamed storage, which the view's statement names by UUID, first, and
// the view after it, and keeps the user's table with its row: with the
// storage gone, DROP VIEW leaves the table on both lines. Without the read of
// the storage's UUID the plan takes the user's table for the storage, drops
// it, and leaves the renamed storage, which a server drop limit then keeps
// from DROP VIEW on 24.10.
func TestSchemaCleanDropsARenamedViewStorageAndKeepsItsFormerNameE2E(t *testing.T) {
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
			conn := connectDevDialect(c, target)
			var uuid string
			c.Assert(conn.QueryRowContext(c.Context(), "SELECT toString(generateUUIDv4())").Scan(&uuid), qt.IsNil)
			for _, statement := range []string{
				"CREATE TABLE src (x UInt64) ENGINE = MergeTree ORDER BY x",
				"CREATE MATERIALIZED VIEW mv UUID '" + uuid + "' ENGINE = MergeTree ORDER BY x AS SELECT x FROM src",
				"INSERT INTO src VALUES (1)",
				"RENAME TABLE `.inner_id." + uuid + "` TO renamed",
				"CREATE TABLE `.inner_id." + uuid + "` (x UInt64) ENGINE = MergeTree ORDER BY x",
				"INSERT INTO `.inner_id." + uuid + "` VALUES (7)",
			} {
				_, err := conn.ExecContext(c.Context(), statement)
				c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
			}

			got := clirun.Run(c, clirun.Compat, clirun.Options{Dir: c.TempDir()},
				"schema", "clean", "--include", "mv", "--auto-approve", "--url", target)

			c.Assert(got.ExitCode, qt.Equals, 0, historyComment(got))
			c.Assert(catalogReadBack(c, target, []string{heldTables, "SELECT toString(sum(x)) FROM `.inner_id." + uuid + "`"}),
				qt.DeepEquals, [][]string{{".inner_id." + uuid + " MergeTree", "src MergeTree"}, {"7"}})
		})
	}
}

// RENAME TABLE can move a materialized view's storage to another database,
// and a user can then create a table under the storage's former name,
// ".inner_id.<the view's UUID>". Measured on 24.10, DROP VIEW then drops that
// table, under the server's drop limit, and leaves the moved storage; 26.11
// drops only the view. A scoped clean that selects only the view keeps the
// table, so it is refused on both lines before it drops anything, and every
// object keeps its rows; its dry run is refused with the same reason, where
// without the check it prints a plan the run refuses. Without the refusal,
// the clean on 24.10 drops the
// user's table with its row. A clean that drops the table too drops it before
// the view and keeps the moved storage; dropped after the view, the table
// stops DROP VIEW on 24.10 with code 359.
func TestSchemaCleanRefusesAViewWhoseStorageMovedToAnotherDatabaseE2E(t *testing.T) {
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
			admin := dbtarget.URL(c, test.engine)
			moved := createdDevDialectDatabase(c, admin, limitedDropDatabase, func(_ *qt.C, _, name string) string { return name })
			target := createdDevDialectDatabase(c, admin, limitedDropDatabase, renameInPath)
			conn := connectDevDialect(c, target)
			var uuid string
			c.Assert(conn.QueryRowContext(c.Context(), "SELECT toString(generateUUIDv4())").Scan(&uuid), qt.IsNil)
			for _, statement := range []string{
				"CREATE TABLE src (x UInt64) ENGINE = MergeTree ORDER BY x",
				"CREATE MATERIALIZED VIEW mv UUID '" + uuid + "' ENGINE = MergeTree ORDER BY x AS SELECT x FROM src",
				"INSERT INTO src VALUES (1)",
				"RENAME TABLE `.inner_id." + uuid + "` TO " + moved + ".kept_rows",
				"CREATE TABLE `.inner_id." + uuid + "` (x UInt64) ENGINE = MergeTree ORDER BY x",
				"INSERT INTO `.inner_id." + uuid + "` VALUES (7)",
			} {
				_, err := conn.ExecContext(c.Context(), statement)
				c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
			}

			planned := clirun.Run(c, clirun.Compat, clirun.Options{Dir: c.TempDir()},
				"schema", "clean", "--include", "mv", "--dry-run", "--url", target)

			c.Assert(planned.ExitCode, qt.Equals, 1, historyComment(planned))
			c.Assert(planned.Stderr, qt.Contains,
				`cleanup would drop objects it keeps: dropping "mv" drops table ".inner_id.`+uuid+`", which the plan keeps.`)

			got := clirun.Run(c, clirun.Compat, clirun.Options{Dir: c.TempDir()},
				"schema", "clean", "--include", "mv", "--auto-approve", "--url", target)

			c.Assert(got.ExitCode, qt.Equals, 1, historyComment(got))
			c.Assert(got.Stderr, qt.Contains,
				`cleanup would drop objects it keeps: dropping "mv" drops table ".inner_id.`+uuid+`", which the plan keeps.`)
			c.Assert(catalogReadBack(c, target, []string{
				heldTables,
				"SELECT toString(sum(x)) FROM `.inner_id." + uuid + "`",
				"SELECT toString(sum(x)) FROM " + moved + ".kept_rows",
			}), qt.DeepEquals, [][]string{
				{".inner_id." + uuid + " MergeTree", "mv MaterializedView", "src MergeTree"}, {"7"}, {"1"},
			})

			dropped := clirun.Run(c, clirun.Compat, clirun.Options{Dir: c.TempDir()},
				"schema", "clean", "--exclude", "src", "--auto-approve", "--url", target)

			c.Assert(dropped.ExitCode, qt.Equals, 0, historyComment(dropped))
			c.Assert(catalogReadBack(c, target, []string{heldTables, "SELECT toString(sum(x)) FROM " + moved + ".kept_rows"}),
				qt.DeepEquals, [][]string{{"src MergeTree"}, {"1"}})
		})
	}
}

// The dry run of db drop-all lists the drops in the order the reset runs
// them: the storage table of each materialized view first, then the views,
// then the tables. Each statement names the database, the views and tables
// the reader reports as the storage tables the cleanup catalog lists.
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
			c.Assert(plannedCleanupChanges(plan.Stdout), qt.All(qt.Matches),
				"DROP (TABLE|VIEW) IF EXISTS `"+regexp.QuoteMeta(databaseNameOf(c, target))+"`\\.`[^`]+`"+regexp.QuoteMeta(dropTail))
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

// A refresh of a refreshable view writes ".tmp.inner_id.<the view's UUID>"
// and exchanges it with the view's storage. Under a server value of
// max_table_size_to_drop = 1, 24.10 fails to drop what the exchange leaves
// and keeps that table holding rows; DROP VIEW then fails with code 359 on it
// whatever the statement's SETTINGS say. db drop-all lists the table with the
// view's storage, before the view, and drops it under the drop settings, so
// the database ends empty. 26.11 leaves no such table. Without the ranking
// the dry run does not list the table, and the cleanup fails at DROP VIEW and
// leaves the view, its storage, the table and src.
//
// The view is created EMPTY and refreshed twice. The exchange leaves the
// storage the refresh replaced, so only a refresh over filled storage leaves a
// table with rows. Without EMPTY, CREATE schedules a refresh of its own, and a
// SYSTEM REFRESH VIEW that arrives before that one starts is merged into it:
// one refresh runs, over empty storage. Measured on 24.10 with eight parallel
// clients, that left no table with rows in 14 of 1200 runs; this order left one
// in all 1200.
func TestDBDropAllDropsALeftoverRefreshTableFirstE2E(t *testing.T) {
	tests := []struct {
		name   string
		engine dbtarget.Engine
		// leftover is the count of tables a refresh left holding rows.
		leftover string
		want     []string
	}{
		{
			name: "26.11", engine: dbtarget.ClickHouseDropLimit, leftover: "0",
			want: []string{"inner_id.", "DROP VIEW", "DROP TABLE"},
		},
		{
			name: "24.10", engine: dbtarget.ClickHouse2410DropLimit, leftover: "1",
			want: []string{"inner_id.", "tmp.inner_id.", "DROP VIEW", "DROP TABLE"},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			target := createdDevDialectDatabase(c, dbtarget.URL(c, test.engine), limitedDropDatabase, renameInPath)
			conn := connectDevDialect(c, target)
			for _, statement := range []string{
				"CREATE TABLE src (x UInt64) ENGINE = MergeTree ORDER BY x",
				"INSERT INTO src VALUES (1), (2)",
				"CREATE MATERIALIZED VIEW mvr REFRESH EVERY 1 HOUR ENGINE = MergeTree ORDER BY x EMPTY AS SELECT x FROM src",
			} {
				_, err := conn.ExecContext(c.Context(), statement)
				c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
			}
			for range 2 {
				_, err := conn.ExecContext(c.Context(), "SYSTEM REFRESH VIEW mvr")
				c.Assert(err, qt.IsNil)
				// A failed refresh is the state under test, so the server's
				// report of it is logged rather than asserted.
				_, waited := conn.ExecContext(c.Context(), "SYSTEM WAIT VIEW mvr")
				c.Logf("SYSTEM WAIT VIEW mvr: %v", waited)
			}
			_, err := conn.ExecContext(c.Context(), "SYSTEM STOP VIEW mvr")
			c.Assert(err, qt.IsNil)
			c.Assert(catalogReadBack(c, target, []string{
				"SELECT toString(count()) FROM system.tables WHERE database = currentDatabase() " +
					"AND startsWith(name, '.tmp.inner_id.') AND total_rows > 0",
			}), qt.DeepEquals, [][]string{{test.leftover}})

			plan := runPtahIn(c, "db", "drop-all", "--db-url", target, "--dry-run")

			c.Assert(plan.ExitCode, qt.Equals, 0, historyComment(plan))
			var kinds []string
			for _, change := range plannedCleanupChanges(plan.Stdout) {
				kinds = append(kinds, strings.TrimPrefix(droppedKind.FindString(change),
					"DROP TABLE IF EXISTS `"+databaseNameOf(c, target)+"`.`."))
			}
			c.Assert(slices.Compact(kinds), qt.DeepEquals, test.want, qt.Commentf("%s", plan.Stdout))

			dropped := runPtahIn(c, "db", "drop-all", "--auto-approve", "--db-url", target)

			c.Assert(dropped.ExitCode, qt.Equals, 0, historyComment(dropped))
			c.Assert(catalogReadBack(c, target, []string{heldTables}), qt.DeepEquals, [][]string{{}})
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
	hashed := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()}, "migrations", "hash", "--migrations-dir", dir)
	c.Assert(hashed.ExitCode, qt.Equals, 0, historyComment(hashed))

	got := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()},
		"migrations", "validate", "--migrations-dir", dir, "--dev-url", dev)

	c.Assert(got.ExitCode, qt.Equals, 0, historyComment(got))
	c.Assert(catalogReadBack(c, dev, []string{heldTables}), qt.DeepEquals, [][]string{{}})
}
