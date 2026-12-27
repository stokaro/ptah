//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
)

func TestSQLiteQuotedUpdateTriggerSurvivesRebuildE2E(t *testing.T) {
	tests := []struct{ name, column string }{
		{"brackets", "[first or last, name]"},
		{"backticks", "`first or last, name`"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			table := "CREATE TABLE kinds (id INTEGER PRIMARY KEY, " + test.column + " TEXT, code "
			remaining := "CREATE TABLE trigger_log (note TEXT);\n" +
				"CREATE TRIGGER kind_log AFTER UPDATE OF " + test.column +
				" ON kinds BEGIN INSERT INTO trigger_log VALUES ('updated'); END;\n"
			live := table + "TEXT);\n" + remaining + "INSERT INTO kinds VALUES (1, 'old', 'x');\n"
			desired := table + "TEXT NOT NULL DEFAULT 'x');\n" + remaining
			fixture := newSQLiteCarryFixture(c, live, desired)

			result := runPtahIn(c, "schema", "apply", "--db-url", fixture.url, "--schema-file", fixture.schema, "--auto-approve")
			c.Assert(result.ExitCode, qt.Equals, 0, historyComment(result))
			c.Assert(result.Stdout, qt.Contains, "DROP TABLE")
			_, err := fixture.db.ExecContext(t.Context(), "UPDATE kinds SET "+test.column+" = 'new' WHERE id = 1")
			c.Assert(err, qt.IsNil)
			var count int
			c.Assert(fixture.db.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM trigger_log").Scan(&count), qt.IsNil)
			c.Assert(count, qt.Equals, 1)
		})
	}
}

func TestSQLiteBadKeyReferenceStopsSchemaCommandsE2E(t *testing.T) {
	const live = "CREATE TABLE kinds (id INTEGER PRIMARY KEY, name TEXT);\nINSERT INTO kinds VALUES (1, 'kept');\n"
	tests := []struct{ name, key, kind string }{
		{"single-column primary key", "CONSTRAINT kinds_pk PRIMARY KEY (idd)", "primary key"},
		{"composite primary key", "CONSTRAINT kinds_pk PRIMARY KEY (id, idd)", "primary key"},
		{"unique constraint", "CONSTRAINT kinds_unique UNIQUE (idd)", "unique"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			desired := "CREATE TABLE kinds (id INTEGER, name TEXT, " + test.key + ");\n"
			fixture := newSQLiteCarryFixture(c, live, desired)

			validate := runPtahIn(c, "schema", "validate", "--dialect", "sqlite", "--schema-file", fixture.schema)
			compare := runPtahIn(c, "schema", "compare", "--db-url", fixture.url, "--schema-file", fixture.schema)
			apply := runPtahIn(c, "schema", "apply", "--db-url", fixture.url, "--schema-file", fixture.schema, "--auto-approve")

			c.Assert(validate.ExitCode, qt.Not(qt.Equals), 0, historyComment(validate))
			c.Assert(validate.Stdout+validate.Stderr, qt.Contains, test.kind)
			c.Assert(validate.Stdout+validate.Stderr, qt.Contains, "idd")
			c.Assert(compare.ExitCode, qt.Not(qt.Equals), 0, historyComment(compare))
			c.Assert(compare.Stderr, qt.Contains, "idd")
			c.Assert(apply.ExitCode, qt.Not(qt.Equals), 0, historyComment(apply))
			c.Assert(apply.Stderr, qt.Contains, "idd")
			c.Assert(fixture.stored(c), qt.Contains, "id INTEGER PRIMARY KEY")
		})
	}
}
