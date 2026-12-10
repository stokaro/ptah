//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"
)

// TestSchemaApplyLogsInEveryClickHouseDatabaseEngineE2E applies two schemas
// in turn to a Replicated and an Atomic database on the ClickHouse server with
// Keeper, and reads the schema apply log back. That server's profile sets
// database_replicated_allow_only_replicated_engine, under which a Replicated
// database refuses a MergeTree table with code 56, so a log created with the
// engine every other database takes records no entry there. In an Atomic
// database the bare replicated engine is refused with code 36, so the log
// stays a MergeTree table. A run that sends no statement writes no entry,
// so the second run's entries say its plan reached the database.
func TestSchemaApplyLogsInEveryClickHouseDatabaseEngineE2E(t *testing.T) {
	tests := []struct {
		name string
		// database is the engine of the database, with {database_name} for
		// its name.
		database string
		// tables is the engine of the tables the schemas declare, one the
		// database accepts.
		tables string
		// want is the engine and its arguments the server reports for the log.
		want string
	}{
		{
			name:     "replicated database",
			database: replicatedDatabaseEngine,
			tables:   "ReplicatedMergeTree",
			want:     "ReplicatedMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}')",
		},
		{
			name:     "atomic database",
			database: "Atomic",
			tables:   "MergeTree",
			want:     "MergeTree",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := keeperDatabaseOf(c, test.database)
			apply := func(name, columns string) []string {
				file := filepath.Join(c.TempDir(), name)
				schema := "CREATE TABLE events (" + columns + ") ENGINE = " + test.tables + " ORDER BY id;\n"
				c.Assert(os.WriteFile(file, []byte(schema), 0o600), qt.IsNil)
				return []string{"schema", "apply", "--db-url", database, "--schema-file", file, "--auto-approve"}
			}

			first := runPtahIn(c, apply("first.sql", "id UInt64, name String")...)
			second := runPtahIn(c, apply("second.sql", "id UInt64, name String, note String")...)

			c.Assert(first.ExitCode, qt.Equals, 0, historyComment(first))
			c.Assert(second.ExitCode, qt.Equals, 0, historyComment(second))
			c.Assert(first.Stderr+second.Stderr, qt.Not(qt.Contains), "schema apply log")
			// The engine and its arguments stand before the first clause;
			// 24.10 and 26.11 spell the key clauses after them differently.
			reads := []string{
				"SELECT substring(engine_full, 1, position(engine_full, ' PRIMARY KEY') - 1) " +
					"FROM system.tables WHERE database = currentDatabase() AND name = 'ptah_schema_apply_log'",
				"SELECT concat(toString(seq), ' ', state) FROM ptah_schema_apply_log",
				"SELECT toString(uniqExact(run_id)) FROM ptah_schema_apply_log",
			}
			c.Assert(catalogReadBack(c, database, reads), qt.DeepEquals, [][]string{
				{test.want},
				{"1 started", "1 started", "2 applied", "2 applied"},
				{"2"},
			})
		})
	}
}
