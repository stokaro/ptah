//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"
)

func TestSQLiteQuotedUpdateTriggerSurvivesRebuildE2E(t *testing.T) {
	tests := []struct{ name, column, update string }{
		{"brackets", "[first or last, name]", "UPDATE kinds SET [first or last, name] = 'new' WHERE id = 1"},
		{"backticks", "`first or last, name`", "UPDATE kinds SET `first or last, name` = 'new' WHERE id = 1"},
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
			_, err := fixture.db.ExecContext(t.Context(), test.update)
			c.Assert(err, qt.IsNil)
			var count int
			c.Assert(fixture.db.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM trigger_log").Scan(&count), qt.IsNil)
			c.Assert(count, qt.Equals, 1)
		})
	}
}

func TestSQLiteBadKeyReferenceStopsSchemaCommandsE2E(t *testing.T) {
	const live = "CREATE TABLE kinds (id INTEGER PRIMARY KEY, name TEXT);\nINSERT INTO kinds VALUES (1, 'kept');\n"
	const base = "tables:\n  kinds:\n    columns:\n      id: {type: INTEGER}\n      name: {type: TEXT}\n"
	tests := []struct{ name, key, kind string }{
		{"single-column primary key", "    primary_key: [idd]\n", "primary key"},
		{"composite primary key", "    primary_key: [id, idd]\n", "primary key"},
		{"unique constraint", "    constraints:\n      kinds_unique: {type: UNIQUE, columns: [idd]}\n", "unique"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			fixture := newSQLiteCarryFixture(c, live, live)
			schema := filepath.Join(c.TempDir(), "schema.yaml")
			c.Assert(os.WriteFile(schema, []byte(base+test.key), 0o600), qt.IsNil)

			validate := runPtahIn(c, "schema", "validate", "--dialect", "sqlite", "--schema-file", schema)
			compare := runPtahIn(c, "schema", "compare", "--db-url", fixture.url, "--schema-file", schema)
			apply := runPtahIn(c, "schema", "apply", "--db-url", fixture.url, "--schema-file", schema, "--auto-approve")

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
