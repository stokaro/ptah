//go:build integration

package integration_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// TestMigrationsUpNamesTheLimitTheStatementSets_HappyPathE2E runs a migration
// whose INSERT exceeds a limit its own SETTINGS clause sets, and one that
// exceeds the server's default for a limit nobody set. The first error names the
// statement and the setting, and the second the places to look, the default
// among them. Neither gives the settings profile as the cause: nothing sets a
// limit there.
func TestMigrationsUpNamesTheLimitTheStatementSets_HappyPathE2E(t *testing.T) {
	const (
		timeLimit   = "INSERT INTO t SELECT sleep(2) SETTINGS max_execution_time = 1"
		memoryLimit = "INSERT INTO t SELECT length(groupArray(number)) FROM numbers(10000000) SETTINGS max_memory_usage = 1000000"
		own         = "; the statement's own SETTINGS clause sets "
	)
	// The server's default for max_query_size is 262144 bytes.
	longView := "CREATE VIEW v AS SELECT '" + strings.Repeat("x", 270_000) + "' AS s"
	tests := []struct {
		name      string
		engine    dbtarget.Engine
		statement string
		want      string
	}{
		{name: "a time limit on 26.12", engine: dbtarget.ClickHouse, statement: timeLimit, want: own + "max_execution_time, the limit that stopped it"},
		{name: "a time limit on 24.10", engine: dbtarget.ClickHouse2410, statement: timeLimit, want: own + "max_execution_time, the limit that stopped it"},
		{name: "a memory limit on 26.12", engine: dbtarget.ClickHouse, statement: memoryLimit, want: own + "max_memory_usage, the limit that stopped it"},
		{name: "a memory limit on 24.10", engine: dbtarget.ClickHouse2410, statement: memoryLimit, want: own + "max_memory_usage, the limit that stopped it"},
		{
			name: "a default on 26.12", engine: dbtarget.ClickHouse, statement: longView,
			want: "; a limit in the settings profile of the connection's user or in the server's default stopped the statement",
		},
		{
			name: "a default on 24.10", engine: dbtarget.ClickHouse2410, statement: longView,
			want: "; a limit in the settings profile of the connection's user or in the server's default stopped the statement",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			target := createdDevDialectDatabase(c, dbtarget.URL(c, test.engine), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			dir := writeStepDirectory(c, [][]string{{"CREATE TABLE t (n UInt64) ENGINE = MergeTree ORDER BY n", test.statement}})

			got := runPtahIn(c, "migrations", "up", "--db-url", target, "--migrations-dir", dir)

			c.Assert(got.ExitCode, qt.Not(qt.Equals), 0)
			c.Assert(got.Stderr, qt.Contains, test.want)
		})
	}
}
