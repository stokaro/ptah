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
// ClickHouse ends a line comment at a line feed alone, so in a file whose
// lines end in a carriage return alone the first line comment runs to the end
// of the file. `migrations up` refuses such a file before its first
// statement, naming the file and the line where the comment text begins, and
// records nothing: split anyway, the statements in the comment are comment
// text, and the file would be recorded as applied with only the statements
// before it run. `migrations lint` reports the same file at the same line and
// column, so a file lint passes is not refused at apply time.
func TestMigrationsUpRefusesAFileEndingInsideABlockCommentE2E(t *testing.T) {
	tests := []struct {
		name    string
		engine  dbtarget.Engine
		dialect string
		drop    string
		// up is the migration body.
		up string
		// tables reads the names of the tables the database holds, one row.
		tables string
		// recorded counts the versions the revision table holds.
		recorded string
		wantErr  string
		// wantLint is what `migrations lint` reports on the same directory.
		wantLint string
	}{
		{
			name:    "ClickHouse comment before every statement",
			engine:  dbtarget.ClickHouse,
			dialect: "clickhouse",
			drop:    "DROP DATABASE IF EXISTS %s SYNC",
			up: "/* load files logs/*.csv */\nCREATE TABLE a (id UInt64) ENGINE = MergeTree ORDER BY id;\n" +
				"CREATE TABLE b (id UInt64) ENGINE = MergeTree ORDER BY id;\n",
			tables:   "SELECT arrayStringConcat(groupArray(name), ' ') FROM (SELECT name FROM system.tables WHERE database = currentDatabase() ORDER BY name)",
			recorded: "SELECT toString(count()) FROM schema_migrations",
			wantErr: `(?s).*migration 1 cannot run up on clickhouse: 0000000001_step\.up\.sql: the script ends inside a block comment that begins at line 1, column 1: ` +
				`each /\* inside a block comment opens a comment that needs a \*/ of its own.*`,
			wantLint: `(?s).*0000000001_step\.up\.sql:1 \[error\] correctness/syntax-error: the script ends inside a block comment ` +
				`that begins at line 1, column 1: .*`,
		},
		{
			name:    "ClickHouse comment between statements",
			engine:  dbtarget.ClickHouse,
			dialect: "clickhouse",
			drop:    "DROP DATABASE IF EXISTS %s SYNC",
			up: "CREATE TABLE a (id UInt64) ENGINE = MergeTree ORDER BY id;\n/* backfill from logs/*.csv */\n" +
				"CREATE TABLE b (id UInt64) ENGINE = MergeTree ORDER BY id;\nCREATE TABLE c (id UInt64) ENGINE = MergeTree ORDER BY id;\n",
			tables:   "SELECT arrayStringConcat(groupArray(name), ' ') FROM (SELECT name FROM system.tables WHERE database = currentDatabase() ORDER BY name)",
			recorded: "SELECT toString(count()) FROM schema_migrations",
			wantErr:  `(?s).*migration 1 cannot run up on clickhouse: 0000000001_step\.up\.sql: the script ends inside a block comment that begins at line 2, column 1: .*`,
			wantLint: `(?s).*0000000001_step\.up\.sql:2 \[error\] correctness/syntax-error: the script ends inside a block comment ` +
				`that begins at line 2, column 1: .*`,
		},
		{
			name:     "ClickHouse line comment in a file whose lines end in a carriage return",
			engine:   dbtarget.ClickHouse,
			dialect:  "clickhouse",
			drop:     "DROP DATABASE IF EXISTS %s SYNC",
			up:       "-- create the table\rCREATE TABLE a (id UInt64) ENGINE = MergeTree ORDER BY id;\r",
			tables:   "SELECT arrayStringConcat(groupArray(name), ' ') FROM (SELECT name FROM system.tables WHERE database = currentDatabase() ORDER BY name)",
			recorded: "SELECT toString(count()) FROM schema_migrations",
			wantErr: `(?s).*migration 1 cannot run up on clickhouse: 0000000001_step\.up\.sql: a line comment holds a carriage return ` +
				`that no line feed follows at line 1, column 20: the server reads the text after it as part of the comment.*`,
			wantLint: `(?s).*0000000001_step\.up\.sql:1 \[error\] correctness/syntax-error: a line comment holds a carriage return ` +
				`that no line feed follows at line 1, column 20: .*`,
		},
		{
			name:     "PostgreSQL comment between statements",
			engine:   dbtarget.PostgreSQL,
			dialect:  "postgres",
			drop:     "DROP DATABASE IF EXISTS %s WITH (FORCE)",
			up:       "CREATE TABLE a (id int);\n/* backfill from logs/*.csv */\nCREATE TABLE b (id int);\nCREATE TABLE c (id int);\n",
			tables:   "SELECT string_agg(table_name, ' ' ORDER BY table_name) FROM information_schema.tables WHERE table_schema = 'public'",
			recorded: "SELECT count(*)::text FROM schema_migrations",
			wantErr:  `(?s).*migration 1 cannot run up on postgres: 0000000001_step\.up\.sql: the script ends inside a block comment that begins at line 2, column 1: .*`,
			wantLint: `(?s).*0000000001_step\.up\.sql:2 \[error\] correctness/syntax-error: the script ends inside a block comment ` +
				`that begins at line 2, column 1: .*`,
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

			linted := runPtahIn(c, "migrations", "lint", "--dialect", test.dialect, "--migrations-dir", dir)

			c.Assert(linted.ExitCode, qt.Equals, 1, historyComment(linted))
			c.Assert(linted.Stdout, qt.Matches, test.wantLint)
		})
	}
}

// A typographic quote is a string literal on ClickHouse, and a glob inside it
// opens no comment: `migrations up` applies the file and records it.
func TestMigrationsUpAppliesAGlobInATypographicQuoteE2E(t *testing.T) {
	c := qt.New(t)
	target := createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.ClickHouse), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
	dir := c.TempDir()
	up := "SELECT \u2018logs/*.csv\u2019;\nCREATE TABLE a (id UInt64) ENGINE = MergeTree ORDER BY id;\n"
	c.Assert(os.WriteFile(filepath.Join(dir, "0000000001_step.up.sql"), []byte(up), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "0000000001_step.down.sql"), []byte("DROP TABLE a;\n"), 0o600), qt.IsNil)

	got := runPtahIn(c, "migrations", "up", "--db-url", target, "--migrations-dir", dir)

	c.Assert(got.ExitCode, qt.Equals, 0, historyComment(got))
	c.Assert(catalogReadBack(c, target, []string{
		"SELECT toString(count()) FROM system.tables WHERE database = currentDatabase() AND name = 'a'",
		"SELECT toString(count()) FROM schema_migrations",
	}), qt.DeepEquals, [][]string{{"1"}, {"1"}})
}

func TestSQLiteOpenBlockCommentRefusesSchemaAndMigrationE2E(t *testing.T) {
	c := qt.New(t)
	target := "sqlite://" + filepath.Join(c.TempDir(), "target.db")
	original := writeSQLSchema(c, "CREATE TABLE a (id int); CREATE TABLE b (id int);")
	applied := runPtahIn(c, "schema", "apply", "--db-url", target, "--schema-file", original, "--auto-approve")
	c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))

	const broken = "CREATE TABLE a (id int);\n/* missing close\nCREATE TABLE b (id int);\n"
	schema := writeSQLSchema(c, broken)
	refused := runPtahIn(c, "schema", "apply", "--db-url", target, "--schema-file", schema, "--auto-approve")
	c.Assert(refused.ExitCode, qt.Not(qt.Equals), 0, historyComment(refused))
	c.Assert(refused.Stderr, qt.Contains, "the script ends inside a block comment that begins at line 2, column 1")
	c.Assert(catalogReadBack(c, target, []string{"SELECT CAST(COUNT(*) AS TEXT) FROM sqlite_schema WHERE name = 'b'"}),
		qt.DeepEquals, [][]string{{"1"}})

	dir := c.TempDir()
	migration := "CREATE TABLE c (id int);\n/* missing close\nCREATE TABLE d (id int);\n"
	c.Assert(os.WriteFile(filepath.Join(dir, "0000000001_step.up.sql"), []byte(migration), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "0000000001_step.down.sql"), []byte("DROP TABLE c;\n"), 0o600), qt.IsNil)
	up := runPtahIn(c, "migrations", "up", "--db-url", target, "--migrations-dir", dir)
	c.Assert(up.ExitCode, qt.Not(qt.Equals), 0, historyComment(up))
	c.Assert(up.Stderr, qt.Contains, "the script ends inside a block comment that begins at line 2, column 1")
	c.Assert(catalogReadBack(c, target, []string{"SELECT CAST(COUNT(*) AS TEXT) FROM sqlite_schema WHERE name IN ('c', 'd')",
		"SELECT CAST(COUNT(*) AS TEXT) FROM schema_migrations"}), qt.DeepEquals, [][]string{{"0"}, {"0"}})
	linted := runPtahIn(c, "migrations", "lint", "--dialect", "sqlite", "--migrations-dir", dir)
	c.Assert(linted.ExitCode, qt.Equals, 1, historyComment(linted))
	c.Assert(linted.Stdout, qt.Contains, "0000000001_step.up.sql:2 [error] correctness/syntax-error")
}
