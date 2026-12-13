//go:build integration

package integration_test

import (
	"strconv"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// TestCheckpointLeavesOutTheWorkloadEntitiesTheServerHeldE2E checkpoints a
// history of one table on a server that holds a resource and a workload. The
// entities belong to the server, no reset of the shadow database removes
// them, and the read of the replayed history returns them. The checkpoint
// writes what the replay created, so it writes neither entity and names both
// in a note: written, a replay of the file elsewhere creates entities the
// history never declared. Workload entities exist from 24.11, so the test runs
// on 26.11 alone, and it drops exactly the entities it created.
func TestCheckpointLeavesOutTheWorkloadEntitiesTheServerHeldE2E(t *testing.T) {
	c := qt.New(t)
	shadow := createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.ClickHouse), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
	conn := connectDevDialect(c, shadow)
	p := "pk" + strconv.FormatInt(time.Now().UnixNano(), 36) + "_"
	dropWorkloadEntitiesOnCleanup(c, conn, p, "DROP WORKLOAD IF EXISTS "+p+"root", "DROP RESOURCE IF EXISTS "+p+"io")
	rebuildExec(c, conn, "CREATE RESOURCE "+p+"io (READ DISK default)", "CREATE WORKLOAD "+p+"root")
	dir := writeStepDirectory(c, [][]string{{"CREATE TABLE t (id UInt64) ENGINE = MergeTree ORDER BY id"}})

	got := runPtahIn(c, "migrations", "checkpoint", "--migrations-dir", dir, "--shadow-db", shadow, "--dry-run")

	c.Assert(got.ExitCode, qt.Equals, 0, historyComment(got))
	c.Assert(got.Stdout, qt.Contains, "CREATE TABLE `t`")
	c.Assert(got.Stdout, qt.Not(qt.Contains), p)
	c.Assert(got.Stderr, qt.Contains, "note: the checkpoint leaves out 2 objects the server held before the replay: "+
		"ptah.run/clickhouse/workload-entity "+p+"io, ptah.run/clickhouse/workload-entity "+p+"root\n")
}

// TestCheckpointRefusesWhatPtahDoesNotModelE2E checkpoints a history that
// builds an object Ptah does not model: a materialized view that stores its
// rows with an engine of its own, which the read records as a storage Ptah
// does not model, and a dictionary, which the read does not describe at all.
// Written from that read, the file creates the view with ENGINE = MergeTree
// ORDER BY tuple() and leaves the dictionary out, and the checkpoint exits 0.
// The checkpoint refuses instead and names each object. A dictionary whose
// source is a ClickHouse table needs trusted replay SQL.
func TestCheckpointRefusesWhatPtahDoesNotModelE2E(t *testing.T) {
	halves := []struct {
		name    string
		history []string
		wantErr string
	}{
		{
			name: "a view with a storage of its own",
			history: []string{
				"CREATE TABLE src (x UInt64) ENGINE = MergeTree ORDER BY x",
				"CREATE MATERIALIZED VIEW mv ENGINE = ReplacingMergeTree ORDER BY x AS SELECT x FROM src",
			},
			wantErr: `(?s).*a snapshot of the database would leave out what the read could not establish: ` +
				`the storage of materialized view mv \(the view stores its rows with ENGINE = ReplacingMergeTree ORDER BY x[^)]*, ` +
				`which Ptah does not model\).*`,
		},
		{
			name: "a dictionary",
			history: []string{
				"CREATE TABLE src (x UInt64, v String) ENGINE = MergeTree ORDER BY x",
				"CREATE DICTIONARY d (x UInt64, v String) PRIMARY KEY x SOURCE(CLICKHOUSE(TABLE 'src')) LAYOUT(FLAT()) LIFETIME(0)",
			},
			wantErr: `(?s).*a snapshot of the database would leave out what the read could not establish: ` +
				`the dictionary d \(Ptah does not model dictionaries\).*`,
		},
	}
	type row struct {
		name    string
		engine  dbtarget.Engine
		history []string
		wantErr string
	}
	var tests []row
	for _, half := range halves {
		tests = append(tests,
			row{name: "26.11 " + half.name, engine: dbtarget.ClickHouse, history: half.history, wantErr: half.wantErr},
			row{name: "24.10 " + half.name, engine: dbtarget.ClickHouse2410, history: half.history, wantErr: half.wantErr},
		)
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			shadow := createdDevDialectDatabase(c, dbtarget.URL(c, test.engine), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			dir := writeStepDirectory(c, [][]string{test.history})

			got := runPtahIn(c, "migrations", "checkpoint", "--migrations-dir", dir, "--shadow-db", shadow,
				"--trust-replay-sql", "--dry-run")

			c.Assert(got.ExitCode, qt.Equals, 2, historyComment(got))
			c.Assert(got.Stderr, qt.Matches, test.wantErr)
			c.Assert(got.Stdout, qt.Not(qt.Contains), "CREATE MATERIALIZED VIEW")
		})
	}
}
