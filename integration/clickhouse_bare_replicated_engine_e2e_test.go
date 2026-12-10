//go:build integration

package integration_test

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// bareReplicatedSchema declares two tables with Replicated engines written
// bare, the way ClickHouse documents the server's default Keeper path and
// replica name: one with no arguments, and one with the argument of the engine
// it replicates.
const bareReplicatedSchema = "CREATE TABLE events (id UInt64, ver UInt64) ENGINE = ReplicatedMergeTree ORDER BY id;\n" +
	"CREATE TABLE versions (id UInt64, ver UInt64) ENGINE = ReplicatedReplacingMergeTree(ver) ORDER BY id;\n"

// replicatedDatabaseClause is the engine of a Replicated database whose Keeper
// path is its own name, for [keeperDatabaseOf].
const replicatedDatabaseClause = "Replicated('/clickhouse/databases/{database_name}', '{shard}', '{replica}')"

// bareReplicatedDatabase creates a Replicated database, whose Keeper path is
// its own name, on the ClickHouse server with Keeper, and returns its URL.
func bareReplicatedDatabase(c *qt.C) string {
	c.Helper()
	return keeperDatabaseOf(c, replicatedDatabaseClause)
}

// keeperDatabaseOf creates a database of engine on the ClickHouse server with
// Keeper, dropped with SYNC when the test ends, and returns its URL.
// {database_name} in engine stands for the database's name.
func keeperDatabaseOf(c *qt.C, engine string) string {
	c.Helper()
	adminURL := dbtarget.URL(c, dbtarget.ClickHouseKeeper)
	admin := connectDevDialect(c, adminURL)
	name := devDialectScratchName()
	_, err := admin.ExecContext(c.Context(), "CREATE DATABASE "+name+" ENGINE = "+strings.ReplaceAll(engine, "{database_name}", name))
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() {
		_, dropErr := admin.ExecContext(context.Background(), "DROP DATABASE IF EXISTS "+name+" SYNC")
		c.Check(dropErr, qt.IsNil)
	})
	return renameInPath(c, adminURL, name)
}

// TestApplyKeepsABareReplicatedClickHouseTableE2E applies a schema of bare
// Replicated engines twice, then applies what schema inspect writes for the
// database it created, and reads the engines the server holds. The server
// stores a bare engine with its default_replica_path and default_replica_name
// filled in, so a comparison that reads the engine as written plans an engine
// change on the second apply, which the planner refuses for a replicated
// table. A declaration that names another Keeper path is still a change, and
// is refused for the same reason.
func TestApplyKeepsABareReplicatedClickHouseTableE2E(t *testing.T) {
	c := qt.New(t)
	database := bareReplicatedDatabase(c)
	write := func(name, schema string) string {
		file := filepath.Join(c.TempDir(), name)
		c.Assert(os.WriteFile(file, []byte(schema), 0o600), qt.IsNil)
		return file
	}
	bare := write("bare.sql", bareReplicatedSchema)
	moved := write("moved.sql", "CREATE TABLE events (id UInt64, ver UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/elsewhere/{shard}', '{replica}') ORDER BY id;\n"+
		"CREATE TABLE versions (id UInt64, ver UInt64) ENGINE = ReplicatedReplacingMergeTree(ver) ORDER BY id;\n")
	apply := func(file string) []string {
		return []string{"schema", "apply", "--db-url", database, "--schema-file", file, "--auto-approve"}
	}

	created := runPtahIn(c, apply(bare)...)
	kept := runPtahIn(c, apply(bare)...)
	inspected := runPtahIn(c, "schema", "inspect", "--db-url", database, "--format", "sql")
	replayed := runPtahIn(c, apply(write("inspected.sql", inspected.Stdout))...)
	refused := runPtahIn(c, apply(moved)...)

	c.Assert(created.ExitCode, qt.Equals, 0, historyComment(created))
	c.Assert(kept.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n", historyComment(kept))
	c.Assert(inspected.ExitCode, qt.Equals, 0, historyComment(inspected))
	// The path and replica name are the server's defaults, so inspect writes
	// the bare engine with its other arguments, the form a Replicated
	// database on 24.10 takes.
	c.Assert(inspected.Stdout, qt.Matches, `(?s).*ENGINE = ReplicatedMergeTree ORDER BY .*ENGINE = ReplicatedReplacingMergeTree\(ver\) ORDER BY .*`)
	c.Assert(replayed.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n", historyComment(replayed))
	c.Assert(refused.ExitCode, qt.Not(qt.Equals), 0, historyComment(refused))
	c.Assert(refused.Stderr, qt.Matches, `(?s).*Ptah does not create table events again, because its engine ReplicatedMergeTree\('/clickhouse/tables/\{uuid\}/\{shard\}', '\{replica\}'\) is replicated.*`)
	// The engine and its arguments stand before the first clause; 24.10 and
	// 26.11 spell the key clauses after them differently.
	reads := []string{"SELECT concat(name, ' ', substring(engine_full, 1, position(engine_full, ' PRIMARY KEY') - 1)) " +
		"FROM system.tables WHERE database = currentDatabase() AND name IN ('events', 'versions')"}
	c.Assert(catalogReadBack(c, database, reads), qt.DeepEquals, [][]string{{
		"events ReplicatedMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}')",
		"versions ReplicatedReplacingMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}', ver)",
	}})
}
