//go:build integration

package integration_test

import (
	"context"
	"os"
	"path/filepath"
	"regexp"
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
	// The server may hold entities of other tests too, so the note is pinned
	// by the two names it must carry, not by its count.
	c.Assert(got.Stderr, qt.Matches, `(?s).*note: the checkpoint leaves out \d+ objects the server held before the replay: [^\n]*`+
		regexp.QuoteMeta("ptah.run/clickhouse/workload-entity "+p+"io")+`.*`)
	c.Assert(got.Stderr, qt.Matches, `(?s).*note: the checkpoint leaves out \d+ objects the server held before the replay: [^\n]*`+
		regexp.QuoteMeta("ptah.run/clickhouse/workload-entity "+p+"root")+`.*`)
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

// TestCheckpointWritesATableThatDiffersFromARevisionTableInCaseE2E checkpoints
// a history whose table is Schema_Migrations. ClickHouse names are
// case-sensitive, so it is a table of the history's and not Ptah's revision
// table, schema_migrations: the read keeps it, and the checkpoint writes it.
// With the revision names compared without regard to case, the read leaves the
// table out, and the snapshot then finds it among the objects of the database
// and refuses it as an engine Ptah does not model.
func TestCheckpointWritesATableThatDiffersFromARevisionTableInCaseE2E(t *testing.T) {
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
			shadow := createdDevDialectDatabase(c, dbtarget.URL(c, test.engine), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			dir := writeStepDirectory(c, [][]string{{"CREATE TABLE Schema_Migrations (id UInt64) ENGINE = MergeTree ORDER BY id"}})

			got := runPtahIn(c, "migrations", "checkpoint", "--migrations-dir", dir, "--shadow-db", shadow, "--dry-run")

			c.Assert(got.ExitCode, qt.Equals, 0, historyComment(got))
			c.Assert(got.Stdout, qt.Contains, "CREATE TABLE `Schema_Migrations`")
		})
	}
}

// TestCheckpointWritesARefreshDependencyWithoutTheShadowDatabaseE2E checkpoints
// a history whose refreshable view mv_b refreshes after mv_a, then applies the
// checkpoint into another database. The server stores the dependency
// qualified, DEPENDS ON <shadow>.mv_a; written so, the checkpoint names the
// shadow database, and the applied mv_b refreshes after the shadow's view.
// Written without the qualifier, as the views' bodies are, mv_b depends on the
// mv_a of the database the checkpoint is applied to. Refreshable views need
// no setting on 26.11, so the test runs there.
func TestCheckpointWritesARefreshDependencyWithoutTheShadowDatabaseE2E(t *testing.T) {
	c := qt.New(t)
	adminURL := dbtarget.URL(c, dbtarget.ClickHouse)
	shadow := createdDevDialectDatabase(c, adminURL, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
	target := createdDevDialectDatabase(c, adminURL, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
	dir := writeStepDirectory(c, [][]string{{
		"CREATE TABLE src (x UInt64) ENGINE = MergeTree ORDER BY x",
		"CREATE MATERIALIZED VIEW mv_a REFRESH EVERY 1 HOUR ENGINE = MergeTree ORDER BY tuple() AS SELECT count() AS c FROM src",
		"CREATE MATERIALIZED VIEW mv_b REFRESH EVERY 1 HOUR DEPENDS ON mv_a ENGINE = MergeTree ORDER BY tuple() AS SELECT count() AS c FROM src",
	}})

	checkpoint := runPtahIn(c, "migrations", "checkpoint", "--migrations-dir", dir, "--shadow-db", shadow)
	up, err := os.ReadFile(filepath.Join(dir, "0000000002_checkpoint.checkpoint.up.sql"))
	c.Assert(err, qt.IsNil, historyComment(checkpoint))
	applied := runPtahIn(c, "migrations", "up", "--migrations-dir", dir, "--db-url", target)
	var stored string
	c.Assert(connectDevDialect(c, target).QueryRowContext(c.Context(),
		"SELECT create_table_query FROM system.tables WHERE database = currentDatabase() AND name = 'mv_b'").Scan(&stored), qt.IsNil)

	c.Assert(checkpoint.ExitCode, qt.Equals, 0, historyComment(checkpoint))
	c.Assert(string(up), qt.Contains, "DEPENDS ON mv_a")
	c.Assert(string(up), qt.Not(qt.Contains), databaseNameOf(c, shadow))
	c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
	c.Assert(stored, qt.Contains, "DEPENDS ON "+databaseNameOf(c, target)+".mv_a")
}

// TestCheckpointWritesNoRoleTheServerHeldE2E checkpoints, as the
// administrator, a history of one table on a server that holds a role. A
// ClickHouse role belongs to the server, and the reset of the shadow database
// leaves it. The read a checkpoint takes describes roles only where the
// server's preset claims role management, which the default preset does not,
// so the role reaches neither the file nor the note: measured on 26.11 and
// 24.10. The test pins that, since a read that described the role would write
// it into every database the file is applied to.
func TestCheckpointWritesNoRoleTheServerHeldE2E(t *testing.T) {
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
			shadow := createdDevDialectDatabase(c, dbtarget.URL(c, test.engine), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			conn := connectDevDialect(c, shadow)
			role := "pk" + strconv.FormatInt(time.Now().UnixNano(), 36) + "_held"
			rebuildExec(c, conn, "CREATE ROLE "+role)
			c.Cleanup(func() {
				_, err := conn.ExecContext(context.WithoutCancel(c.Context()), "DROP ROLE IF EXISTS "+role)
				c.Check(err, qt.IsNil)
			})
			dir := writeStepDirectory(c, [][]string{{"CREATE TABLE t (id UInt64) ENGINE = MergeTree ORDER BY id"}})

			got := runPtahIn(c, "migrations", "checkpoint", "--migrations-dir", dir, "--shadow-db", shadow, "--dry-run")

			c.Assert(got.ExitCode, qt.Equals, 0, historyComment(got))
			c.Assert(got.Stdout, qt.Contains, "CREATE TABLE `t`")
			c.Assert(got.Stdout, qt.Not(qt.Contains), role)
			c.Assert(got.Stderr, qt.Not(qt.Contains), role)
		})
	}
}
