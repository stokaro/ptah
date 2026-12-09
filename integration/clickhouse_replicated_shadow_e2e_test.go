//go:build integration

package integration_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// A migration directory written for a replicated ClickHouse cluster names its
// tables' engines bare, ReplicatedMergeTree with no Keeper path, and its target
// is a database of the Replicated engine, which refuses a table of any other
// engine family. These tests replay such a directory on a shadow database of
// either engine through the shipped binary and read back what the server and
// its Keeper hold afterwards.

// replicatedHistory is the directory's two migrations, each a list of
// statements, in the shape the files hold them.
var replicatedHistory = [][]string{
	{
		"CREATE TABLE events (id UInt64, payload String) ENGINE = ReplicatedMergeTree ORDER BY id",
		"CREATE TABLE events_daily (day Date, n UInt64) ENGINE = ReplicatedSummingMergeTree ORDER BY day",
		"CREATE MATERIALIZED VIEW events_daily_mv TO events_daily AS SELECT toDate(now()) AS day, count() AS n FROM events",
	},
	{
		"ALTER TABLE events ADD COLUMN source String DEFAULT ''",
	},
}

// replicatedDatabaseEngine is the engine clause of a Replicated database whose
// Keeper path is its own name, so two scratch databases never share one.
func replicatedDatabaseEngine(name string) string {
	return fmt.Sprintf("ENGINE = Replicated('/clickhouse/databases/%s', '{shard}', '{replica}')", name)
}

// atomicDatabaseEngine is the engine clause of an Atomic database.
func atomicDatabaseEngine(string) string { return "ENGINE = Atomic" }

// keeperDatabase creates a scratch database with the engine clause engine
// returns for its name on the ClickHouse server with Keeper, dropped with SYNC
// when the test ends, and returns its URL.
func keeperDatabase(c *qt.C, engine func(name string) string) string {
	c.Helper()
	adminURL := dbtarget.URL(c, dbtarget.ClickHouseKeeper)
	admin := connectDevDialect(c, adminURL)
	name := devDialectScratchName()
	_, err := admin.ExecContext(c.Context(), "CREATE DATABASE "+name+" "+engine(name))
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() {
		_, dropErr := admin.ExecContext(context.Background(), "DROP DATABASE IF EXISTS "+name+" SYNC")
		c.Check(dropErr, qt.IsNil)
	})
	return renameInPath(c, adminURL, name)
}

// writeStepDirectory writes history as a ptah-format directory and
// returns its path. Each migration's down file drops nothing a test reads.
func writeStepDirectory(c *qt.C, history [][]string) string {
	c.Helper()
	dir := c.TempDir()
	for index, statements := range history {
		prefix := fmt.Sprintf("%010d_step", index+1)
		up := strings.Join(statements, ";\n") + ";\n"
		c.Assert(os.WriteFile(filepath.Join(dir, prefix+".up.sql"), []byte(up), 0o600), qt.IsNil)
		c.Assert(os.WriteFile(filepath.Join(dir, prefix+".down.sql"), []byte("SELECT 1;\n"), 0o600), qt.IsNil)
	}
	return dir
}

// migratedTarget is a Replicated database holding what history creates, run
// statement by statement as an operator ran it.
func migratedTarget(c *qt.C, history [][]string) string {
	c.Helper()
	target := keeperDatabase(c, replicatedDatabaseEngine)
	conn := connectDevDialect(c, target)
	for _, statements := range history {
		for _, statement := range statements {
			_, err := conn.ExecContext(c.Context(), statement)
			c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
		}
	}
	return target
}

// leakedReplicaPaths reads the Keeper table paths keyed on a UUID that no
// table on the server owns: a replica the replay registered and its cleanup
// left behind. Every table of the server is in the read, the target's and any
// other test's. A path the replay accepts is keyed on the table's UUID, and a
// drop with SYNC removes that node; a table at a fixed path leaves its parent
// nodes behind when dropped, so a name that is not a UUID says nothing about
// the replay and is not read.
const leakedReplicaPaths = "SELECT toString(count()) FROM system.zookeeper WHERE path = '/clickhouse/tables' " +
	"AND match(name, '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$') " +
	"AND name NOT IN (SELECT toString(uuid) FROM system.tables)"

// heldTables lists the tables of the URL's database, with their engines.
const heldTables = "SELECT name || ' ' || engine FROM system.tables WHERE database = currentDatabase()"

func TestBaselineShadowReplaysABareReplicatedHistoryE2E(t *testing.T) {
	tests := []struct {
		name   string
		shadow func(name string) string
	}{
		{name: "Atomic shadow database", shadow: atomicDatabaseEngine},
		{name: "Replicated shadow database", shadow: replicatedDatabaseEngine},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			target := migratedTarget(c, replicatedHistory)
			shadow := keeperDatabase(c, test.shadow)

			got := runPtahIn(c, "migrations", "baseline",
				"--db-url", target,
				"--migrations-dir", writeStepDirectory(c, replicatedHistory),
				"--shadow-db", shadow,
				"--migrations-engine", "ReplicatedMergeTree",
			)

			c.Assert(got.ExitCode, qt.Equals, 0, historyComment(got))
			c.Assert(catalogReadBack(c, target, []string{
				heldTables,
				"SELECT toString(version) FROM schema_migrations WHERE state = 'applied'",
			}), qt.DeepEquals, [][]string{
				{
					"events ReplicatedMergeTree", "events_daily ReplicatedSummingMergeTree",
					"events_daily_mv MaterializedView", "schema_migrations ReplicatedMergeTree",
				},
				{"1", "2"},
			})
			c.Assert(catalogReadBack(c, shadow, []string{heldTables, leakedReplicaPaths}),
				qt.DeepEquals, [][]string{{}, {"0"}})
		})
	}
}

func TestCheckpointShadowReplaysABareReplicatedHistoryE2E(t *testing.T) {
	tests := []struct {
		name   string
		shadow func(name string) string
	}{
		{name: "Atomic shadow database", shadow: atomicDatabaseEngine},
		{name: "Replicated shadow database", shadow: replicatedDatabaseEngine},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			shadow := keeperDatabase(c, test.shadow)
			dir := writeStepDirectory(c, replicatedHistory)
			checkpoint := []string{
				"migrations", "checkpoint",
				"--migrations-dir", dir,
				"--shadow-db", shadow,
				"--migrations-engine", "ReplicatedMergeTree",
			}

			written := runPtahIn(c, checkpoint...)
			// A fresh database bootstraps from the newest checkpoint, so this
			// run replays the checkpoint file, which names the replica path
			// the server reported for the bare engine.
			replayed := runPtahIn(c, append(checkpoint, "--version", "4", "--dry-run")...)

			c.Assert(written.ExitCode, qt.Equals, 0, historyComment(written))
			c.Assert(replayed.ExitCode, qt.Equals, 0, historyComment(replayed))
			checkpointUp, err := os.ReadFile(filepath.Join(dir, "0000000003_checkpoint.checkpoint.up.sql"))
			c.Assert(err, qt.IsNil)
			c.Assert(string(checkpointUp), qt.Matches,
				`(?s).*CREATE TABLE `+"`events`"+` .*ENGINE = ReplicatedMergeTree\('/clickhouse/tables/\{uuid\}/\{shard\}', '\{replica\}'\).*`)
			c.Assert(catalogReadBack(c, shadow, []string{heldTables, leakedReplicaPaths}),
				qt.DeepEquals, [][]string{{}, {"0"}})
		})
	}
}

// fixedPathEngine is the revision table engine a replicated target on an
// Atomic database is often given: one Keeper path for every database, so the
// revision table on each node joins one replica set.
const fixedPathEngine = "ReplicatedMergeTree('/clickhouse/tables/{shard}/schema_migrations', '{replica}')"

// documentedEngine is the revision table engine the ClickHouse page shows,
// whose path names the database and the table.
const documentedEngine = "ReplicatedMergeTree('/clickhouse/tables/{shard}/{database}/{table}', '{replica}')"

// atomicTargetWithEvents is an Atomic database holding the table the history
// of fixedPathHistory creates, as an operator created it there: an Atomic
// database expands {uuid} in the default replica path only for a UUID the
// statement names.
func atomicTargetWithEvents(c *qt.C) string {
	c.Helper()
	target := keeperDatabase(c, atomicDatabaseEngine)
	conn := connectDevDialect(c, target)
	var tableUUID string
	c.Assert(conn.QueryRowContext(c.Context(), "SELECT toString(generateUUIDv4())").Scan(&tableUUID), qt.IsNil)
	_, err := conn.ExecContext(c.Context(),
		"CREATE TABLE events UUID '"+tableUUID+"' (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id")
	c.Assert(err, qt.IsNil)
	return target
}

// fixedPathHistory creates the one table atomicTargetWithEvents holds.
var fixedPathHistory = [][]string{{"CREATE TABLE events (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id"}}

// shadowMetadataEngines reads, from the server's query log, the engine of each
// revision table the URL's database was asked to create. The tables are gone
// once the replay's cleanup has run, and with them their Keeper nodes, so the
// statement the server executed is what remains to read.
const shadowMetadataEngines = "SELECT extract(query, 'ENGINE = [A-Za-z]+[(][^)]*[)]') FROM system.query_log " +
	"WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND is_initial_query " +
	"AND query_kind = 'Create' AND query LIKE '%schema_migrations%'"

// targetRevisionReplicas reads the replica path of the target's revision
// table, with the database name written as <db>, and the replicas Keeper holds
// under it.
var targetRevisionReplicas = []string{
	"SELECT replaceOne(zookeeper_path, currentDatabase(), '<db>') FROM system.replicas " +
		"WHERE database = currentDatabase() AND table = 'schema_migrations'",
	"SELECT name FROM system.zookeeper WHERE path = (SELECT zookeeper_path || '/replicas' FROM system.replicas " +
		"WHERE database = currentDatabase() AND table = 'schema_migrations')",
}

// The revision table engine is chosen for the target, and a fixed Keeper path
// there would register a shadow revision table at the same path as one more
// replica of the target's. The replay keeps the engine family and removes the
// path and the replica name, so the server derives each shadow table's path
// from its own UUID, and keeps every other argument; the target keeps the
// value as written.
func TestBaselineShadowConfinesANamedRevisionTableEngineE2E(t *testing.T) {
	tests := []struct {
		name         string
		engine       string
		shadow       func(name string) string
		targetTable  string
		targetPath   string
		shadowEngine string
	}{
		{
			name:         "fixed path on an Atomic shadow database",
			engine:       fixedPathEngine,
			shadow:       atomicDatabaseEngine,
			targetTable:  "schema_migrations ReplicatedMergeTree",
			targetPath:   "/clickhouse/tables/01/schema_migrations",
			shadowEngine: "ENGINE = ReplicatedMergeTree()",
		},
		{
			name:         "fixed path on a Replicated shadow database",
			engine:       fixedPathEngine,
			shadow:       replicatedDatabaseEngine,
			targetTable:  "schema_migrations ReplicatedMergeTree",
			targetPath:   "/clickhouse/tables/01/schema_migrations",
			shadowEngine: "ENGINE = ReplicatedMergeTree()",
		},
		{
			name:         "documented path on a Replicated shadow database",
			engine:       documentedEngine,
			shadow:       replicatedDatabaseEngine,
			targetTable:  "schema_migrations ReplicatedMergeTree",
			targetPath:   "/clickhouse/tables/01/<db>/schema_migrations",
			shadowEngine: "ENGINE = ReplicatedMergeTree()",
		},
		{
			name:         "version column kept on an Atomic shadow database",
			engine:       "ReplicatedReplacingMergeTree('/clickhouse/tables/{shard}/{database}/{table}', '{replica}', version)",
			shadow:       atomicDatabaseEngine,
			targetTable:  "schema_migrations ReplicatedReplacingMergeTree",
			targetPath:   "/clickhouse/tables/01/<db>/schema_migrations",
			shadowEngine: "ENGINE = ReplicatedReplacingMergeTree(version)",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			target := atomicTargetWithEvents(c)
			shadow := keeperDatabase(c, test.shadow)

			got := runPtahIn(c, "migrations", "baseline",
				"--db-url", target,
				"--migrations-dir", writeStepDirectory(c, fixedPathHistory),
				"--shadow-db", shadow,
				"--migrations-engine", test.engine,
			)

			c.Assert(got.ExitCode, qt.Equals, 0, historyComment(got))
			_, err := connectDevDialect(c, shadow).ExecContext(c.Context(), "SYSTEM FLUSH LOGS")
			c.Assert(err, qt.IsNil)
			c.Assert(catalogReadBack(c, target, append([]string{
				heldTables,
				"SELECT toString(version) FROM schema_migrations WHERE state = 'applied'",
			}, targetRevisionReplicas...)), qt.DeepEquals, [][]string{
				{"events ReplicatedMergeTree", test.targetTable},
				{"1"},
				{test.targetPath},
				{"r1"},
			})
			c.Assert(catalogReadBack(c, shadow, []string{heldTables, leakedReplicaPaths, shadowMetadataEngines}),
				qt.DeepEquals, [][]string{{}, {"0"}, {test.shadowEngine, test.shadowEngine}})
		})
	}
}

// A replica path the statement names is a path another table may own, the
// production table's included, and a table registered under it joins that
// table's replica set. The replay refuses it before anything registers, both
// in a migration and as the revision table's engine, where the path is
// computed rather than written: the server evaluates concat to a fixed path,
// and the replay has no literal to remove.
func TestBaselineShadowRefusesANamedReplicaPathE2E(t *testing.T) {
	tests := []struct {
		name    string
		history [][]string
		engine  string
		wantErr string
	}{
		{
			name: "migration names the path",
			history: [][]string{{
				"CREATE TABLE events (id UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/ptah_named/events', '{replica}') ORDER BY id",
			}},
			engine:  "ReplicatedMergeTree",
			wantErr: `(?s).*clickhouse migration replay rejects REPLICATEDMERGETREE table engine because its replica path "/clickhouse/tables/ptah_named/events" does not contain \{uuid\}.*`,
		},
		{
			name:    "revision table engine computes the path",
			history: replicatedHistory,
			engine:  "ReplicatedMergeTree(concat('/clickhouse/tables/ptah_named/', 'schema_migrations'), '{replica}')",
			wantErr: `(?s).*migrations engine "ReplicatedMergeTree\(concat\('/clickhouse/tables/ptah_named/', 'schema_migrations'\), '\{replica\}'\)" is refused on this database: .*because its first argument is not one string literal.*`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			target := keeperDatabase(c, atomicDatabaseEngine)
			shadow := keeperDatabase(c, atomicDatabaseEngine)

			got := runPtahIn(c, "migrations", "baseline",
				"--db-url", target,
				"--migrations-dir", writeStepDirectory(c, test.history),
				"--shadow-db", shadow,
				"--migrations-engine", test.engine,
			)

			c.Assert(got.ExitCode, qt.Not(qt.Equals), 0, historyComment(got))
			c.Assert(got.Stderr, qt.Matches, test.wantErr)
			c.Assert(catalogReadBack(c, target, []string{
				heldTables,
				"SELECT toString(count()) FROM system.zookeeper WHERE path = '/clickhouse/tables' AND name = 'ptah_named'",
			}), qt.DeepEquals, [][]string{{}, {"0"}})
		})
	}
}

// Without --shadow-db, a directory of SQL migrations has no Go entities to
// compare the target with. The run is refused, and the refusal names the two
// ways to give the verification a source; the target, built from the same
// migrations, records no baseline.
func TestBaselineWithoutEntitiesRefusesE2E(t *testing.T) {
	c := qt.New(t)
	history := [][]string{{"CREATE TABLE events (id UInt64, payload String) ENGINE = MergeTree ORDER BY id"}}
	target := createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.ClickHouse), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
	conn := connectDevDialect(c, target)
	_, err := conn.ExecContext(c.Context(), history[0][0])
	c.Assert(err, qt.IsNil)

	got := runPtahIn(c, "migrations", "baseline", "--db-url", target, "--migrations-dir", writeStepDirectory(c, history))

	c.Assert(got.ExitCode, qt.Not(qt.Equals), 0, historyComment(got))
	c.Assert(got.Stderr, qt.Matches, `(?s).*baseline drift verification has nothing to compare against: `+
		`the Go entities under --root-dir "\./" declare no object; pass --shadow-db .*`)
	c.Assert(catalogReadBack(c, target, []string{heldTables}), qt.DeepEquals, [][]string{{"events MergeTree"}})
}
