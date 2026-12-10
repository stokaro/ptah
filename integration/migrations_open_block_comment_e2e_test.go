//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// ClickHouse and the PostgreSQL family nest block comments, so a glob such as
// logs/*.csv inside a comment opens a comment that needs a */ of its own, and
// the outer one runs to the end of the file with every statement after it.
// `migrations up` refuses such a file before its first statement, naming the
// file and the line where the open comment begins, and records nothing: split
// anyway, the statements after the comment are comment text, and the file
// would be recorded as applied with only the statements before it run.
func TestMigrationsUpRefusesAFileEndingInsideABlockCommentE2E(t *testing.T) {
	tests := []struct {
		name   string
		engine dbtarget.Engine
		drop   string
		// up is the migration body.
		up string
		// tables reads the names of the tables the database holds, one row.
		tables string
		// recorded counts the versions the revision table holds.
		recorded string
		wantErr  string
	}{
		{
			name:   "ClickHouse comment before every statement",
			engine: dbtarget.ClickHouse,
			drop:   "DROP DATABASE IF EXISTS %s SYNC",
			up: "/* load files logs/*.csv */\nCREATE TABLE a (id UInt64) ENGINE = MergeTree ORDER BY id;\n" +
				"CREATE TABLE b (id UInt64) ENGINE = MergeTree ORDER BY id;\n",
			tables:   "SELECT arrayStringConcat(groupArray(name), ' ') FROM (SELECT name FROM system.tables WHERE database = currentDatabase() ORDER BY name)",
			recorded: "SELECT toString(count()) FROM schema_migrations",
			wantErr: `(?s).*migration 1 cannot run up on clickhouse: 0000000001_step\.up\.sql: the script ends inside a block comment that begins at line 1, column 1: ` +
				`each /\* inside a block comment opens a comment that needs a \*/ of its own.*`,
		},
		{
			name:   "ClickHouse comment between statements",
			engine: dbtarget.ClickHouse,
			drop:   "DROP DATABASE IF EXISTS %s SYNC",
			up: "CREATE TABLE a (id UInt64) ENGINE = MergeTree ORDER BY id;\n/* backfill from logs/*.csv */\n" +
				"CREATE TABLE b (id UInt64) ENGINE = MergeTree ORDER BY id;\nCREATE TABLE c (id UInt64) ENGINE = MergeTree ORDER BY id;\n",
			tables:   "SELECT arrayStringConcat(groupArray(name), ' ') FROM (SELECT name FROM system.tables WHERE database = currentDatabase() ORDER BY name)",
			recorded: "SELECT toString(count()) FROM schema_migrations",
			wantErr:  `(?s).*migration 1 cannot run up on clickhouse: 0000000001_step\.up\.sql: the script ends inside a block comment that begins at line 2, column 1: .*`,
		},
		{
			name:     "PostgreSQL comment between statements",
			engine:   dbtarget.PostgreSQL,
			drop:     "DROP DATABASE IF EXISTS %s WITH (FORCE)",
			up:       "CREATE TABLE a (id int);\n/* backfill from logs/*.csv */\nCREATE TABLE b (id int);\nCREATE TABLE c (id int);\n",
			tables:   "SELECT string_agg(table_name, ' ' ORDER BY table_name) FROM information_schema.tables WHERE table_schema = 'public'",
			recorded: "SELECT count(*)::text FROM schema_migrations",
			wantErr:  `(?s).*migration 1 cannot run up on postgres: 0000000001_step\.up\.sql: the script ends inside a block comment that begins at line 2, column 1: .*`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			target := createdDevDialectDatabase(c, dbtarget.URL(c, test.engine), test.drop, renameInPath)
			dir := c.TempDir()
			c.Assert(os.WriteFile(filepath.Join(dir, "0000000001_step.up.sql"), []byte(test.up), 0o600), qt.IsNil)
			c.Assert(os.WriteFile(filepath.Join(dir, "0000000001_step.down.sql"), []byte("SELECT 1;\n"), 0o600), qt.IsNil)

			got := runPtahIn(c, "migrations", "up", "--db-url", target, "--migrations-dir", dir)

			c.Assert(got.ExitCode, qt.Not(qt.Equals), 0, historyComment(got))
			c.Assert(catalogReadBack(c, target, []string{test.tables, test.recorded}), qt.DeepEquals,
				[][]string{{"schema_migrations"}, {"0"}})
			c.Assert(got.Stderr, qt.Matches, test.wantErr)
		})
	}
}
