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

	"ptah.run/internal/clirun"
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
//
// A refreshable view leaves two kinds of node behind without Ptah, measured on
// 24.10, 26.3 and 26.12, and neither is read: an empty one, with no replica
// under it, and that of the table a refresh replaced, which the server drops
// as `.tmp.inner_id.<uuid>` after database_atomic_delay_before_drop_table_sec.
// The cleanup drops a view's table under its other name, `.inner_id.<uuid>`.
const leakedReplicaPaths = "SELECT toString(count()) FROM system.zookeeper WHERE path = '/clickhouse/tables' " +
	"AND numChildren > 0 AND match(name, '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$') " +
	"AND name NOT IN (SELECT toString(uuid) FROM system.tables) " +
	"AND name NOT IN (SELECT toString(uuid) FROM system.dropped_tables WHERE startsWith(table, '.tmp.inner_id.'))"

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
				"SELECT toString(version) FROM schema_migrations_log WHERE operation = 'baseline' AND state = 'marked_no_sql'",
			}), qt.DeepEquals, [][]string{
				{
					"events ReplicatedMergeTree", "events_daily ReplicatedSummingMergeTree",
					"events_daily_mv MaterializedView", "schema_migrations ReplicatedMergeTree",
					"schema_migrations_log ReplicatedMergeTree",
				},
				{"1", "2"}, {"1", "2"},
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
			// run replays the checkpoint file, which writes the bare engine:
			// the table's path and replica name are the server's defaults.
			replayed := runPtahIn(c, append(checkpoint, "--version", "4", "--dry-run")...)

			c.Assert(written.ExitCode, qt.Equals, 0, historyComment(written))
			c.Assert(replayed.ExitCode, qt.Equals, 0, historyComment(replayed))
			checkpointUp, err := os.ReadFile(filepath.Join(dir, "0000000003_checkpoint.checkpoint.up.sql"))
			c.Assert(err, qt.IsNil)
			c.Assert(string(checkpointUp), qt.Matches,
				`(?s).*CREATE TABLE `+"`events`"+` .*ENGINE = ReplicatedMergeTree ORDER BY .*`)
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
	// A fixed Keeper path cannot host a second table for the log.
	tests := []struct {
		name         string
		engine       string
		shadow       func(name string) string
		targetTables []string
		targetPath   string
		shadowEngine string
	}{
		{
			name:         "fixed path on an Atomic shadow database",
			engine:       fixedPathEngine,
			shadow:       atomicDatabaseEngine,
			targetTables: []string{"events ReplicatedMergeTree", "schema_migrations ReplicatedMergeTree"},
			targetPath:   "/clickhouse/tables/01/schema_migrations",
			shadowEngine: "ENGINE = ReplicatedMergeTree()",
		},
		{
			name:         "fixed path on a Replicated shadow database",
			engine:       fixedPathEngine,
			shadow:       replicatedDatabaseEngine,
			targetTables: []string{"events ReplicatedMergeTree", "schema_migrations ReplicatedMergeTree"},
			targetPath:   "/clickhouse/tables/01/schema_migrations",
			shadowEngine: "ENGINE = ReplicatedMergeTree()",
		},
		{
			name:         "documented path on a Replicated shadow database",
			engine:       documentedEngine,
			shadow:       replicatedDatabaseEngine,
			targetTables: []string{"events ReplicatedMergeTree", "schema_migrations ReplicatedMergeTree", "schema_migrations_log ReplicatedMergeTree"},
			targetPath:   "/clickhouse/tables/01/<db>/schema_migrations",
			shadowEngine: "ENGINE = ReplicatedMergeTree()",
		},
		{
			name:         "version column kept on an Atomic shadow database",
			engine:       "ReplicatedReplacingMergeTree('/clickhouse/tables/{shard}/{database}/{table}', '{replica}', version)",
			shadow:       atomicDatabaseEngine,
			targetTables: []string{"events ReplicatedMergeTree", "schema_migrations ReplicatedReplacingMergeTree", "schema_migrations_log ReplicatedReplacingMergeTree"},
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
				test.targetTables,
				{"1"},
				{test.targetPath},
				{"r1"},
			})
			c.Assert(catalogReadBack(c, shadow, []string{heldTables, leakedReplicaPaths, shadowMetadataEngines}),
				qt.DeepEquals, [][]string{{}, {"0"}, {test.shadowEngine, test.shadowEngine}})
		})
	}
}

// productionEvents is a production table at a fixed replica path, holding
// one row: a table registered under the same path joins its replica set, and
// a TRUNCATE there empties it.
func productionEvents(c *qt.C) string {
	c.Helper()
	production := keeperDatabase(c, atomicDatabaseEngine)
	conn := connectDevDialect(c, production)
	for _, statement := range []string{
		"CREATE TABLE events (w DateTime, n UInt64) " +
			"ENGINE = ReplicatedMergeTree('/clickhouse/tables/ptah_named/prod_events', '{replica}') ORDER BY w",
		"INSERT INTO events VALUES (now(), 1)",
	} {
		_, err := conn.ExecContext(c.Context(), statement)
		c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
	}
	return production
}

// productionUntouched reads what productionEvents holds and the Keeper nodes
// under its path's parent: one row, one replica, and no other table path.
var productionUntouched = []string{
	"SELECT toString(count()) FROM events",
	"SELECT name FROM system.zookeeper WHERE path = '/clickhouse/tables/ptah_named/prod_events/replicas'",
	"SELECT name FROM system.zookeeper WHERE path = '/clickhouse/tables/ptah_named'",
}

// A replica path the statement names is a path another table may own, the
// production table's included, and a table registered under it joins that
// table's replica set. The replay refuses it before anything registers, both
// in a migration and as the revision table's engine, where the path is
// computed rather than written: the server evaluates concat to a fixed path,
// and the replay has no literal to remove. A path behind a block comment that
// holds /* is refused too: the server ends such a comment at its matching */
// and reads the path after it, where a reader that ends the comment at the
// first */ reads a bare engine and a TRUNCATE that empties production. A path
// behind a carriage return in a line comment is refused before the replay
// starts: the server reads the rest of that line as comment text.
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
			name: "materialized view's own table names the production path",
			history: [][]string{{
				"CREATE TABLE src (w DateTime, n UInt64) ENGINE = ReplicatedMergeTree ORDER BY w",
				"CREATE MATERIALIZED VIEW mv (w DateTime, n UInt64) ENGINE = " +
					"ReplicatedMergeTree('/clickhouse/tables/ptah_named/prod_events', 'r2') ORDER BY w AS SELECT w, n FROM src",
			}},
			engine:  "ReplicatedMergeTree",
			wantErr: `(?s).*clickhouse migration replay rejects REPLICATEDMERGETREE table engine because its replica path "/clickhouse/tables/ptah_named/prod_events" does not contain \{uuid\}.*`,
		},
		{
			name: "materialized view names the UUID its table's path expands to",
			history: [][]string{{
				"CREATE TABLE src (w DateTime, n UInt64) ENGINE = ReplicatedMergeTree ORDER BY w",
				"CREATE MATERIALIZED VIEW mv TO INNER UUID '5fdc6cd4-6a3c-4d6b-9b7e-0a1f0e7d1c11' (w DateTime, n UInt64) " +
					"ENGINE = ReplicatedMergeTree ORDER BY w AS SELECT w, n FROM src",
			}},
			engine:  "ReplicatedMergeTree",
			wantErr: `(?s).*clickhouse migration replay rejects REPLICATEDMERGETREE table engine because the statement names the UUID of the table.*`,
		},
		{
			name:    "revision table engine computes the path",
			history: replicatedHistory,
			engine:  "ReplicatedMergeTree(concat('/clickhouse/tables/ptah_named/', 'schema_migrations'), '{replica}')",
			wantErr: `(?s).*migrations engine "ReplicatedMergeTree\(concat\('/clickhouse/tables/ptah_named/', 'schema_migrations'\), '\{replica\}'\)" is refused on this database: .*because its first argument is not one string literal.*`,
		},
		{
			name: "nested comment that ends in a line comment hides the production path",
			history: [][]string{
				{"CREATE TABLE events (w DateTime, n UInt64) ENGINE = ReplicatedMergeTree /* /* */ -- */ " +
					"('/clickhouse/tables/ptah_named/prod_events', 'r2') ORDER BY w"},
				{"TRUNCATE TABLE events"},
			},
			engine:  "ReplicatedMergeTree",
			wantErr: `(?s).*clickhouse migration replay rejects nested block comment because ClickHouse ends a block comment that holds /\* at its matching \*/.*`,
		},
		{
			name: "nested comment that hides a sorting key hides the production path",
			history: [][]string{
				{"CREATE TABLE events (w DateTime, n UInt64) ENGINE = ReplicatedMergeTree /* /* */ ORDER BY w */ " +
					"('/clickhouse/tables/ptah_named/prod_events', 'r2') ORDER BY w"},
				{"TRUNCATE TABLE events"},
			},
			engine:  "ReplicatedMergeTree",
			wantErr: `(?s).*clickhouse migration replay rejects nested block comment because ClickHouse ends a block comment that holds /\* at its matching \*/.*`,
		},
		{
			name: "carriage return in a dash comment hides the production path",
			history: [][]string{
				{"CREATE TABLE events (w DateTime, n UInt64) ENGINE = ReplicatedMergeTree -- x\r/*\n" +
					"('/clickhouse/tables/ptah_named/prod_events', 'r2') ORDER BY w -- */ ORDER BY w"},
				{"TRUNCATE TABLE events"},
			},
			engine: "ReplicatedMergeTree",
			wantErr: `(?s).*migration 1 cannot run up on clickhouse: 0000000001_step\.up\.sql: ` +
				`a line comment holds a carriage return that no line feed follows at line 1, column 77: .*`,
		},
		{
			name: "carriage return in a double slash comment hides the production path",
			history: [][]string{
				{"CREATE TABLE events (w DateTime, n UInt64) ENGINE = ReplicatedMergeTree // x\r/*\n" +
					"('/clickhouse/tables/ptah_named/prod_events', 'r2') ORDER BY w // */ ORDER BY w"},
				{"TRUNCATE TABLE events"},
			},
			engine: "ReplicatedMergeTree",
			wantErr: `(?s).*migration 1 cannot run up on clickhouse: 0000000001_step\.up\.sql: ` +
				`a line comment holds a carriage return that no line feed follows at line 1, column 77: .*`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			production := productionEvents(c)
			target := keeperDatabase(c, atomicDatabaseEngine)
			shadow := keeperDatabase(c, atomicDatabaseEngine)

			got := runPtahIn(c, "migrations", "baseline",
				"--db-url", target,
				"--migrations-dir", writeStepDirectory(c, test.history),
				"--shadow-db", shadow,
				"--migrations-engine", test.engine,
			)

			c.Assert(got.ExitCode, qt.Not(qt.Equals), 0, historyComment(got))
			c.Assert(catalogReadBack(c, production, productionUntouched), qt.DeepEquals,
				[][]string{{"1"}, {"r1"}, {"prod_events"}})
			c.Assert(got.Stderr, qt.Matches, test.wantErr)
			c.Assert(catalogReadBack(c, target, []string{heldTables}), qt.DeepEquals, [][]string{{}})
		})
	}
}

// windowViewHistory creates a source table and a window view over it whose
// INNER ENGINE is local and whose ENGINE is engine. The server gives a window
// view two inner tables, one for each clause.
func windowViewHistory(engine string) [][]string {
	return [][]string{{
		"CREATE TABLE events (ts DateTime, id UInt64) ENGINE = MergeTree ORDER BY ts",
		"CREATE WINDOW VIEW wv INNER ENGINE = AggregatingMergeTree ORDER BY w_id ENGINE = " + engine +
			" AS SELECT count() AS n, tumbleStart(w_id) AS w FROM events GROUP BY tumble(ts, INTERVAL '1' SECOND) AS w_id",
	}}
}

// A window view names two engines, INNER ENGINE first, and the server creates
// a table with each. The replay reads both: an ENGINE clause that reaches past
// the shadow database is refused behind a local INNER ENGINE, as it is alone.
// The 24.10 server runs no Keeper, and the replay refuses before it asks the
// server for one.
func TestBaselineShadowRefusesAWindowViewEngineE2E(t *testing.T) {
	tests := []struct {
		name    string
		engine  string
		wantErr string
	}{
		{
			name:    "engine at the production replica path",
			engine:  "ReplicatedMergeTree('/clickhouse/tables/01/prod_events', 'r2') ORDER BY w",
			wantErr: `(?s).*clickhouse migration replay rejects REPLICATEDMERGETREE table engine because its replica path "/clickhouse/tables/01/prod_events" does not contain \{uuid\}.*`,
		},
		{
			name:    "engine that writes to another database",
			engine:  "Distributed(c, prod, events)",
			wantErr: `(?s).*clickhouse migration replay rejects DISTRIBUTED table engine .*`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			adminURL := dbtarget.URL(c, dbtarget.ClickHouse2410)
			target := createdDevDialectDatabase(c, adminURL, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			shadow := createdDevDialectDatabase(c, adminURL, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)

			got := runPtahIn(c, "migrations", "baseline",
				"--db-url", target,
				"--migrations-dir", writeStepDirectory(c, windowViewHistory(test.engine)),
				"--shadow-db", shadow,
			)

			c.Assert(got.ExitCode, qt.Not(qt.Equals), 0, historyComment(got))
			c.Assert(got.Stderr, qt.Matches, test.wantErr)
			c.Assert(catalogReadBack(c, target, []string{heldTables}), qt.DeepEquals, [][]string{{}})
		})
	}
}

// ClickHouse 24.10 reads a heredoc tag of any characters but a dollar sign,
// where 26.11 reads `$a`, a minus and `b$`. On 24.10 the heredoc below holds
// the column default's closing parenthesis, and the server creates a URL table
// the 26.11 reading takes for a comment. The replay refuses a statement the
// two lines read apart before the shadow runs it, on either line.
func TestBaselineShadowRefusesAHeredocTagOnlyOlderServersReadE2E(t *testing.T) {
	tests := []struct {
		name string
		tag  string
	}{
		{name: "tag with a hyphen", tag: "$a-b$"},
		{name: "tag with a space", tag: "$a b$"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			adminURL := dbtarget.URL(c, dbtarget.ClickHouse2410)
			target := createdDevDialectDatabase(c, adminURL, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			shadow := createdDevDialectDatabase(c, adminURL, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			history := [][]string{{
				"CREATE TABLE events (id UInt64, s String DEFAULT " + test.tag + " /* " + test.tag + ") " +
					"ENGINE = URL('http://127.0.0.1:1/x', CSV) -- */) ENGINE = MergeTree ORDER BY id",
			}}

			got := runPtahIn(c, "migrations", "baseline",
				"--db-url", target,
				"--migrations-dir", writeStepDirectory(c, history),
				"--shadow-db", shadow,
			)

			c.Assert(got.ExitCode, qt.Not(qt.Equals), 0, historyComment(got))
			c.Assert(got.Stderr, qt.Matches, `(?s).*clickhouse migration replay rejects heredoc tag because ClickHouse 24\.10 reads a heredoc tag of any characters but a dollar sign, .*`)
			c.Assert(catalogReadBack(c, target, []string{heldTables}), qt.DeepEquals, [][]string{{}})
		})
	}
}

// Each statement below hides a URL engine from a reader that misses one
// spelling the server reads: a nested block comment, a carriage return inside
// a line comment, a heredoc tag, and a typographic quote around a string or a
// name. The replay refuses each on either release line before the shadow runs
// it. Ptah's lexer reads every one of these spellings as the server does, so
// the replay guard refuses the statement, or the run refuses the file before
// it starts, for the carriage return. The guard also reads each statement on
// the shadow server, with formatQuery: with the lexer's readings of the four
// spellings taken out, the server's reading refuses every row, as "statement
// the server reads otherwise". The tag $a-b$ hides the engine on 24.10 alone, which reads it
// as a heredoc tag where 26.11 does not.
func TestBaselineShadowRefusesWhatTheServerReadsOtherwiseE2E(t *testing.T) {
	const url = "ENGINE = URL('http://127.0.0.1:1/x', CSV)"
	spellings := []struct {
		name      string
		statement string
	}{
		{
			name:      "nested block comment",
			statement: "CREATE TABLE events (id UInt64) /* /* */ -- */ " + url + " /*\nENGINE = Memory -- */",
		},
		{
			name:      "carriage return in a line comment",
			statement: "CREATE TABLE events (id UInt64) -- x\r/*\n" + url + " -- */ ENGINE = Memory",
		},
		{
			name:      "heredoc tag that begins with a digit",
			statement: "CREATE TABLE events (id UInt64, s String DEFAULT $1x$ /* $1x$) " + url + " -- */) ENGINE = Memory",
		},
		{
			name:      "typographic quotes around a string",
			statement: "CREATE TABLE events (id UInt64, s String DEFAULT \u2018/*\u2019) " + url + " -- */) ENGINE = Memory",
		},
		{
			name:      "typographic quotes around a name",
			statement: "CREATE TABLE events (\u201c/*\u201d String, y String) " + url + " -- */ ) ENGINE = Memory",
		},
	}
	type row struct {
		name      string
		engine    dbtarget.Engine
		statement string
	}
	var tests []row
	for _, spelling := range spellings {
		tests = append(tests,
			row{name: "26.11 " + spelling.name, engine: dbtarget.ClickHouse, statement: spelling.statement},
			row{name: "24.10 " + spelling.name, engine: dbtarget.ClickHouse2410, statement: spelling.statement},
		)
	}
	tests = append(tests, row{
		name:      "24.10 heredoc tag with a hyphen",
		engine:    dbtarget.ClickHouse2410,
		statement: "CREATE TABLE events (id UInt64, s String DEFAULT $a-b$ /* $a-b$) " + url + " -- */) ENGINE = Memory",
	})

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			adminURL := dbtarget.URL(c, test.engine)
			target := createdDevDialectDatabase(c, adminURL, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			shadow := createdDevDialectDatabase(c, adminURL, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)

			got := runPtahIn(c, "migrations", "baseline",
				"--db-url", target,
				"--migrations-dir", writeStepDirectory(c, [][]string{{test.statement}}),
				"--shadow-db", shadow,
			)

			c.Assert(got.ExitCode, qt.Not(qt.Equals), 0, historyComment(got))
			c.Assert(got.Stderr, qt.Matches, `(?s).*(clickhouse migration replay rejects `+
				`(URL table engine|nested block comment|heredoc tag|statement the server reads otherwise) because |`+
				`a line comment holds a carriage return that no line feed follows ).*`)
			c.Assert(catalogReadBack(c, target, []string{heldTables}), qt.DeepEquals, [][]string{{}})
		})
	}
}

// The revision table engine is chosen for the target, and a shadow database
// replays with it. A Replicated engine there needs a server with Keeper, which
// a shadow Ptah starts from a docker:// URL is not, and neither is the
// ClickHouse server of this suite, the Keeper server's release line without
// its Keeper: the run is refused before the shadow creates anything, naming
// the engine and the shadow, where the server's own refusal (code 225) names
// neither.
func TestBaselineShadowWithoutKeeperRefusesAReplicatedRevisionTableE2E(t *testing.T) {
	c := qt.New(t)
	history := [][]string{{"CREATE TABLE events (id UInt64) ENGINE = MergeTree ORDER BY id"}}
	target := keeperDatabase(c, atomicDatabaseEngine)
	_, err := connectDevDialect(c, target).ExecContext(c.Context(), history[0][0])
	c.Assert(err, qt.IsNil)
	shadow := createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.ClickHouse), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)

	got := runPtahIn(c, "migrations", "baseline",
		"--db-url", target,
		"--migrations-dir", writeStepDirectory(c, history),
		"--shadow-db", shadow,
		"--migrations-engine", fixedPathEngine,
	)

	c.Assert(got.ExitCode, qt.Not(qt.Equals), 0, historyComment(got))
	c.Assert(got.Stderr, qt.Matches, `(?s).*shadow.*migrations engine "ReplicatedMergeTree\('/clickhouse/tables/\{shard\}/schema_migrations', '\{replica\}'\)" is refused on this database: `+
		`clickhouse migration replay rejects REPLICATEDMERGETREE table engine because the server of the shadow or dev database has no Keeper connection.*`)
	c.Assert(catalogReadBack(c, target, []string{heldTables}), qt.DeepEquals, [][]string{{"events MergeTree"}})
	c.Assert(catalogReadBack(c, shadow, []string{heldTables}), qt.DeepEquals, [][]string{{}})
}

// A schema apply rehearses its plan on the dev database before it runs it on
// the target. On a target of the Replicated database engine a bare Replicated
// MergeTree table is how every table is written; on an Atomic dev database the
// server takes the same statement only with a UUID it names, and the replay
// guard gives it one. The rehearsal sends the statements the guard accepted,
// with that addition, both the plan's and the ones that recreate what the
// target already holds. The held table is written in the form the server
// reports it in, with its default replica path spelled out. The target also
// holds the apply's log, which a Replicated database takes with the bare
// engine.
func TestSchemaApplyRehearsesABareReplicatedTableE2E(t *testing.T) {
	tests := []struct {
		name       string
		held       []string
		schema     string
		wantTables []string
	}{
		{
			name:       "plan creates the table",
			schema:     "CREATE TABLE events (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id;\n",
			wantTables: []string{"events ReplicatedMergeTree", "ptah_schema_apply_log ReplicatedMergeTree"},
		},
		{
			name: "target holds a table the rehearsal recreates",
			held: []string{"CREATE TABLE events (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id"},
			schema: "CREATE TABLE events (id UInt64) " +
				"ENGINE = ReplicatedMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}') ORDER BY id;\n" +
				"CREATE TABLE totals (day Date, n UInt64) ENGINE = ReplicatedSummingMergeTree ORDER BY day;\n",
			wantTables: []string{
				"events ReplicatedMergeTree", "ptah_schema_apply_log ReplicatedMergeTree", "totals ReplicatedSummingMergeTree",
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			target := migratedTarget(c, [][]string{test.held})
			dev := keeperDatabase(c, atomicDatabaseEngine)
			dir := c.TempDir()
			c.Assert(os.WriteFile(filepath.Join(dir, "schema.sql"), []byte(test.schema), 0o600), qt.IsNil)

			got := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: dir}, "schema", "apply",
				"--db-url", target, "--schema-file", "schema.sql", "--dev-url", dev, "--auto-approve")

			c.Assert(got.ExitCode, qt.Equals, 0, historyComment(got))
			c.Assert(catalogReadBack(c, target, []string{heldTables + " ORDER BY name"}), qt.DeepEquals,
				[][]string{test.wantTables})
			c.Assert(catalogReadBack(c, dev, []string{heldTables, leakedReplicaPaths}), qt.DeepEquals,
				[][]string{{}, {"0"}})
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
