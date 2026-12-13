//go:build integration

package clickhouse_test

import (
	"context"
	"database/sql"
	"fmt"
	"net/url"
	"slices"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	clickhousedb "ptah.run/internal/dbschema/clickhouse"
	"ptah.run/internal/dbtarget"
	"ptah.run/internal/sqlident"
)

// TestInnerTableSubtractionKeepsADeclaredDotNameLive pins which spelling of a
// materialized view's storage the read subtracts.
//
// The storage name follows the database engine, and the view's own row says
// which: an Atomic database gives the view a UUID and names the storage
// ".inner_id.<that uuid>", an Ordinary database leaves the UUID at all zeros and
// names it ".inner.<view name>". Measured on 26.7.3.19 and 24.10.4.191 alike.
//
// Subtracting both spellings unconditionally removed a real table. A leading dot
// is legal in a quoted ClickHouse name, so a user table can be called
// ".inner.user_counts" in an Atomic database where the view "user_counts" stores
// its rows somewhere else entirely, and that table vanished from the table read,
// from the index read, and from what DropAllTables destroys.
//
// The realm database this test opens uses the server default, which is Atomic on
// both pinned lines -- so the decoy here is a real table, not storage, and the
// read has to say so.
func TestInnerTableSubtractionKeepsADeclaredDotNameLive(t *testing.T) {
	c := qt.New(t)
	db, database := openLiveClickHouseRealmDatabase(t, dbtarget.ClickHouse)
	sourceTable := sqlident.Qualified(platform.ClickHouse, database, "users")
	storedView := sqlident.Qualified(platform.ClickHouse, database, "user_counts")
	decoyTable := sqlident.Qualified(platform.ClickHouse, database, ".inner.user_counts")
	executeClickHouseViewPlan(t, db, []string{
		"CREATE TABLE " + sourceTable + " (id UInt64) ENGINE = MergeTree ORDER BY id",
		"CREATE MATERIALIZED VIEW " + storedView +
			" ENGINE = MergeTree ORDER BY tuple() AS SELECT count() AS c FROM " + sourceTable,
		"CREATE TABLE " + decoyTable +
			" (x UInt64, INDEX x_minmax x TYPE minmax GRANULARITY 1) ENGINE = MergeTree ORDER BY x",
	})

	readback, err := clickhousedb.NewClickHouseReader(db, database).ReadSchemaContext(t.Context())
	c.Assert(err, qt.IsNil)
	c.Assert(clickHouseTableNames(readback), qt.DeepEquals, []string{".inner.user_counts", "users"})
	c.Assert(readback.MatViews, qt.HasLen, 1)
	c.Assert(readback.MatViews[0].Name, qt.Equals, "user_counts")
	// The index read subtracts the same set, so the decoy's index has to survive
	// with it.
	c.Assert(readback.Indexes, qt.HasLen, 1)
	c.Assert(readback.Indexes[0].TableName, qt.Equals, ".inner.user_counts")

	// The view's actual storage is still subtracted: exactly the two tables
	// above are reported, and system.tables holds one more row than that.
	var storedTables uint64
	err = db.QueryRowContext(
		t.Context(),
		"SELECT count() FROM system.tables WHERE database = ? AND engine LIKE '%MergeTree'",
		database,
	).Scan(&storedTables)
	c.Assert(err, qt.IsNil)
	c.Assert(storedTables, qt.Equals, uint64(3))

	// A reset that leaves the decoy behind is not a reset: the next replay of
	// the same DDL fails on a table that already exists.
	err = clickhousedb.NewClickHouseWriter(db, database).DropAllTables(t.Context())
	c.Assert(err, qt.IsNil)
	var remaining uint64
	err = db.QueryRowContext(
		t.Context(),
		"SELECT count() FROM system.tables WHERE database = ? AND is_temporary = 0",
		database,
	).Scan(&remaining)
	c.Assert(err, qt.IsNil)
	c.Assert(remaining, qt.Equals, uint64(0))
}

// TestReadKeepsATableNamedLikeAViewStorageLive pins which of the tables named
// like a materialized view's storage the read reports, on both lines: a table
// a view writes TO is the user's table whatever it is called, and so is a
// table that took the name of a storage renamed away, while the renamed
// storage is the view's and is left out. Measured on 24.10 and 26.11, the
// server accepts each shape, and RENAME TABLE keeps the storage's UUID, which
// the view's statement names. Subtracted by name, the user's table is missing
// from the table and the index read, and a plan creates a table that exists.
func TestReadKeepsATableNamedLikeAViewStorageLive(t *testing.T) {
	tests := []struct {
		name   string
		server dbtarget.Engine
	}{
		{name: "26.11", server: dbtarget.ClickHouse},
		{name: "24.10", server: dbtarget.ClickHouse2410},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db, database := openLiveClickHouseRealmDatabase(t, test.server)
			var target, stored string
			c.Assert(db.QueryRowContext(t.Context(), "SELECT toString(generateUUIDv4(1)), toString(generateUUIDv4(2))").
				Scan(&target, &stored), qt.IsNil)
			qualified := func(name string) string { return sqlident.Qualified(platform.ClickHouse, database, name) }
			executeClickHouseViewPlan(t, db, []string{
				"CREATE TABLE " + qualified("src") + " (x UInt64) ENGINE = MergeTree ORDER BY x",
				"CREATE TABLE " + qualified(".inner_id."+target) +
					" (x UInt64, INDEX x_minmax x TYPE minmax GRANULARITY 1) ENGINE = MergeTree ORDER BY x",
				"CREATE MATERIALIZED VIEW " + qualified("mvc") + " UUID '" + target + "' TO " + qualified(".inner_id."+target) +
					" AS SELECT x FROM " + qualified("src"),
				"CREATE MATERIALIZED VIEW " + qualified("mvs") + " UUID '" + stored + "' ENGINE = MergeTree ORDER BY x" +
					" AS SELECT x FROM " + qualified("src"),
				"RENAME TABLE " + qualified(".inner_id."+stored) + " TO " + qualified("renamed"),
				"CREATE TABLE " + qualified(".inner_id."+stored) +
					" (x UInt64, INDEX x_minmax x TYPE minmax GRANULARITY 1) ENGINE = MergeTree ORDER BY x",
			})

			readback, err := clickhousedb.NewClickHouseReader(db, database).ReadSchemaContext(t.Context())

			c.Assert(err, qt.IsNil)
			kept := slices.Sorted(slices.Values([]string{".inner_id." + target, ".inner_id." + stored}))
			c.Assert(clickHouseTableNames(readback), qt.DeepEquals, append(slices.Clone(kept), "src"))
			indexed := make([]string, 0, len(readback.Indexes))
			for _, index := range readback.Indexes {
				indexed = append(indexed, index.TableName)
			}
			c.Assert(indexed, qt.DeepEquals, kept)
		})
	}
}

// TestReadDuringARefreshLeavesItsTemporaryTableOutLive pins that a read taken
// while a refreshable view refreshes reports only the tables the user declared.
//
// A refresh writes into ".tmp.inner_id.<the view's uuid>" and then exchanges it
// with the view's target, for a view with its own storage and for one with a TO
// target alike. The table is a MergeTree table that exists only while the
// refresh runs. Without its name in the subtracted set, a read that meets it
// reports a table nobody declared, or fails on its empty engine while
// ClickHouse is still creating it. The views here refresh slowly, so the read runs while
// both temporary tables exist, and the count taken after the read proves it
// did. The test runs on both release lines CI starts, because the temporary
// table is the server's and not Ptah's.
func TestReadDuringARefreshLeavesItsTemporaryTableOutLive(t *testing.T) {
	for _, server := range []dbtarget.Engine{dbtarget.ClickHouse, dbtarget.ClickHouse2410} {
		t.Run(server.String(), func(t *testing.T) {
			c := qt.New(t)
			db, database := openLiveClickHouseRealmDatabase(t, server)
			target := sqlident.Qualified(platform.ClickHouse, database, "totals")
			// Twenty one-row blocks at half a second each keep a refresh running
			// for ten seconds.
			slowBody := " AS SELECT number AS n FROM numbers(20) WHERE sleepEachRow(0.5) = 0 SETTINGS max_block_size = 1"
			executeClickHouseViewPlan(t, db, []string{
				"CREATE TABLE " + target + " (n UInt64) ENGINE = MergeTree ORDER BY n",
				"CREATE MATERIALIZED VIEW " + sqlident.Qualified(platform.ClickHouse, database, "stored") +
					" REFRESH EVERY 1 HOUR ENGINE = MergeTree ORDER BY n" + slowBody,
				"CREATE MATERIALIZED VIEW " + sqlident.Qualified(platform.ClickHouse, database, "routed") +
					" REFRESH EVERY 1 HOUR TO " + target + slowBody,
			})
			waitForRefreshTemporaryTables(c, db, database, 2)

			readback, err := clickhousedb.NewClickHouseReader(db, database).ReadSchemaContext(t.Context())

			c.Assert(err, qt.IsNil)
			c.Assert(clickHouseTableNames(readback), qt.DeepEquals, []string{"totals"})
			c.Assert(refreshTemporaryTables(c, db, database), qt.Equals, uint64(2))
		})
	}
}

// refreshTemporaryTables counts the temporary tables refreshes are writing in
// database.
func refreshTemporaryTables(c *qt.C, db *sql.DB, database string) uint64 {
	c.Helper()
	var count uint64
	err := db.QueryRowContext(
		c.Context(),
		"SELECT count() FROM system.tables WHERE database = ? AND startsWith(name, '.tmp.inner_id.')",
		database,
	).Scan(&count)
	c.Assert(err, qt.IsNil)
	return count
}

// waitForRefreshTemporaryTables waits until want refreshes are writing their
// temporary tables in database, and fails the test after thirty seconds.
func waitForRefreshTemporaryTables(c *qt.C, db *sql.DB, database string, want uint64) {
	c.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for refreshTemporaryTables(c, db, database) != want {
		c.Assert(time.Now().Before(deadline), qt.IsTrue, qt.Commentf("%d refreshes never ran at once", want))
		time.Sleep(100 * time.Millisecond)
	}
}

// TestDropAllTablesRemovesATargetNamedLikeInnerStorageLive pins that the reset
// does not decide what to destroy by deriving storage names.
//
// A materialized view created with `TO <target>` owns no storage of its own, and
// in an Ordinary database ".inner.<view name>" is nevertheless exactly what a
// storage-owning view of that name would be called -- the target may even be
// that table. Measured on 26.7.3.19, both statements are accepted. So a reset
// that subtracted a derived ".inner.mv" left a real table standing, and the
// replay every caller of DropAllTables performs afterwards then failed on a
// table that already existed.
//
// The reset now takes its table inventory after the views are dropped, where no
// derivation is needed: what is still present is a table.
//
// This is the one shape the Atomic test above cannot reach, because an Atomic
// database names storage after the view's own UUID and no target collides with
// that. The database is therefore created as Ordinary, which needs the
// deprecated-engine setting; a server that refuses it skips rather than passes.
func TestDropAllTablesRemovesATargetNamedLikeInnerStorageLive(t *testing.T) {
	c := qt.New(t)
	db, database := openLiveClickHouseOrdinaryDatabase(t, dbtarget.ClickHouse)
	sourceTable := sqlident.Qualified(platform.ClickHouse, database, "users")
	targetTable := sqlident.Qualified(platform.ClickHouse, database, ".inner.mv")
	routingView := sqlident.Qualified(platform.ClickHouse, database, "mv")
	migration := []string{
		"CREATE TABLE " + sourceTable + " (id UInt64) ENGINE = MergeTree ORDER BY id",
		"CREATE TABLE " + targetTable + " (c UInt64) ENGINE = MergeTree ORDER BY tuple()",
		"CREATE MATERIALIZED VIEW " + routingView + " TO " + targetTable +
			" AS SELECT count() AS c FROM " + sourceTable,
	}
	executeClickHouseViewPlan(t, db, migration)

	err := clickhousedb.NewClickHouseWriter(db, database).DropAllTables(t.Context())
	c.Assert(err, qt.IsNil)

	var remaining uint64
	err = db.QueryRowContext(
		t.Context(),
		"SELECT count() FROM system.tables WHERE database = ? AND is_temporary = 0",
		database,
	).Scan(&remaining)
	c.Assert(err, qt.IsNil)
	c.Assert(remaining, qt.Equals, uint64(0))

	// The reset is only a reset if the same migration runs again on top of it.
	executeClickHouseViewPlan(t, db, migration)
}

// openLiveClickHouseOrdinaryDatabase opens a throwaway database whose engine is
// Ordinary, the engine under which ClickHouse names materialized-view storage
// after the view rather than after a UUID. Ordinary is deprecated, so both the
// creating connection and the working one carry
// allow_deprecated_database_ordinary; a server that refuses the engine skips the
// test rather than passing it.
func openLiveClickHouseOrdinaryDatabase(t *testing.T, server dbtarget.Engine) (*sql.DB, string) {
	c := qt.New(t)
	t.Helper()
	adminURL := dbtarget.URL(t, server)

	parsedAdmin, err := url.Parse(adminURL)
	c.Assert(err, qt.IsNil)
	adminQuery := parsedAdmin.Query()
	adminQuery.Set("allow_deprecated_database_ordinary", "1")
	parsedAdmin.RawQuery = adminQuery.Encode()

	admin, err := sql.Open("clickhouse", parsedAdmin.String())
	c.Assert(err, qt.IsNil)
	c.Assert(admin.PingContext(t.Context()), qt.IsNil)

	database := fmt.Sprintf("ptah_ordinary_%d", time.Now().UnixNano())
	quotedDatabase := sqlident.Quote(platform.ClickHouse, database)
	_, err = admin.ExecContext(t.Context(), "CREATE DATABASE "+quotedDatabase+" ENGINE = Ordinary")
	if err != nil {
		c.Check(admin.Close(), qt.IsNil)
		t.Skip("server refuses the deprecated Ordinary database engine: " + err.Error())
	}

	working := *parsedAdmin
	working.Path = "/" + database
	working.RawPath = ""
	db, err := sql.Open("clickhouse", working.String())
	c.Assert(err, qt.IsNil)
	c.Assert(db.PingContext(t.Context()), qt.IsNil)

	t.Cleanup(func() {
		c.Check(db.Close(), qt.IsNil)
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_, cleanupErr := admin.ExecContext(
			cleanupCtx,
			"DROP DATABASE IF EXISTS "+quotedDatabase+" SYNC",
		)
		c.Check(cleanupErr, qt.IsNil)
		c.Check(admin.Close(), qt.IsNil)
	})
	return db, database
}

// clickHouseTableNames returns the names of the tables a read reported, in the
// order the reader produced them.
func clickHouseTableNames(schema *catalog.Database) []string {
	names := make([]string, 0, len(schema.Tables))
	for _, table := range schema.Tables {
		names = append(names, table.Name)
	}
	return names
}
