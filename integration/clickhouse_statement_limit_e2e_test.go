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
// exceeds the server's default. The first error names the statement and the
// setting, and the second the places to look, the default among them, also where
// the clause gives the setting a value that did not stop the statement. A clause
// of a subquery that gives the reported maximum is one more place.
func TestMigrationsUpNamesTheLimitTheStatementSets_HappyPathE2E(t *testing.T) {
	const (
		timeLimit   = "INSERT INTO t SELECT sleep(2) SETTINGS max_execution_time = 1"
		memoryLimit = "INSERT INTO t SELECT length(groupArray(number)) FROM numbers(10000000) SETTINGS max_memory_usage = 1000000"
		innerLimit  = "INSERT INTO t SELECT number FROM (SELECT number FROM numbers(9) WHERE number IN (SELECT number FROM numbers(9)) SETTINGS max_rows_in_set = 2)"
		own         = "; the statement's own SETTINGS clause sets "
		places      = "in the settings of the connection's user, its roles or its profile or in the server's default stopped the statement"
	)
	// The server's default for max_query_size is 262144 bytes.
	longView := "CREATE VIEW v AS SELECT '" + strings.Repeat("x", 270_000) + "' AS s"
	// The server's default for max_ast_depth is 1000, and the server checks the
	// text before it reads the clause.
	deep := "SELECT 1" + strings.Repeat("+1", 1100) + " SETTINGS max_ast_depth = 1000000"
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
			want: "; a limit " + places,
		},
		{
			name: "a default on 24.10", engine: dbtarget.ClickHouse2410, statement: longView,
			want: "; a limit " + places,
		},
		{
			name: "a default the clause raises on 26.12", engine: dbtarget.ClickHouse, statement: "INSERT INTO t " + deep,
			want: "; a limit " + places,
		},
		{
			name: "a default a subquery raises on 24.10", engine: dbtarget.ClickHouse2410, statement: "INSERT INTO t SELECT * FROM (" + deep + ")",
			want: "; a limit " + places,
		},
		{
			name: "a limit a subquery sets on 26.12", engine: dbtarget.ClickHouse, statement: innerLimit,
			want: "; a limit in a SETTINGS clause of the statement (max_rows_in_set), " + places,
		},
		{
			name: "a limit a subquery sets on 24.10", engine: dbtarget.ClickHouse2410, statement: innerLimit,
			want: "; a limit in a SETTINGS clause of the statement (max_rows_in_set), " + places,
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
