//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
)

const (
	sqliteViewTriggerTable = "CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT);\n"
	sqliteViewTriggerOld   = sqliteViewTriggerTable + "CREATE VIEW visible_items AS SELECT id, label FROM items;\n"
	sqliteViewTriggerNew   = sqliteViewTriggerTable + "CREATE VIEW visible_items AS SELECT label, id FROM items;\n"
	sqliteViewTrigger      = "CREATE TRIGGER v_insert INSTEAD OF INSERT ON visible_items " +
		"BEGIN INSERT INTO items VALUES (NEW.id, NEW.label); END;\n"
)

func TestSQLiteViewReplacementKeepsTriggersE2E(t *testing.T) {
	for _, test := range []struct {
		name, live, desired, expectedLabel string
	}{
		{
			name: "unchanged trigger", live: sqliteViewTriggerOld + sqliteViewTrigger,
			desired: sqliteViewTriggerNew + sqliteViewTrigger, expectedLabel: "stored",
		},
		{
			name: "changed trigger", live: sqliteViewTriggerOld + sqliteViewTrigger,
			desired: sqliteViewTriggerNew + "CREATE TRIGGER v_insert INSTEAD OF INSERT ON visible_items " +
				"BEGIN INSERT INTO items VALUES (NEW.id, upper(NEW.label)); END;\n", expectedLabel: "STORED",
		},
		{
			name: "added trigger", live: sqliteViewTriggerOld,
			desired: sqliteViewTriggerNew + sqliteViewTrigger, expectedLabel: "stored",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			fixture := newSQLiteCarryFixture(c, test.live, test.desired)
			applied := runPtahIn(c, "schema", "apply", "--db-url", fixture.url, "--schema-file", fixture.schema, "--auto-approve")
			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			c.Assert(applied.Stdout, qt.Contains, `CREATE TRIGGER "v_insert"`, historyComment(applied))
			assertSQLiteViewTriggerWrites(c, fixture, test.expectedLabel)
			second := runPtahIn(c, "schema", "apply", "--db-url", fixture.url, "--schema-file", fixture.schema, "--auto-approve")
			c.Assert(second.ExitCode, qt.Equals, 0, historyComment(second))
			c.Assert(second.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n")
		})
	}
}

func TestSQLiteViewReplacementKeepsExcludedTriggerE2E(t *testing.T) {
	c := qt.New(t)
	fixture := newSQLiteCarryFixture(c, sqliteViewTriggerOld+sqliteViewTrigger, sqliteViewTriggerNew)
	const exclude = "visible_items.v_insert[type=trigger]"
	applied := fixture.apply(c, exclude, "--auto-approve")
	c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
	assertSQLiteViewTriggerWrites(c, fixture, "stored")
	second := fixture.compatApply(c, exclude)
	c.Assert(second.ExitCode, qt.Equals, 0, historyComment(second))
	c.Assert(second.Stdout, qt.Equals, "Schema is synced, no changes to be made\n")
}

func assertSQLiteViewTriggerWrites(c *qt.C, fixture sqliteCarryFixture, wantLabel string) {
	c.Helper()
	// Read the new schema before preparing the write. SQLite can reject a
	// write to a view from a connection's cached pre-migration schema when
	// that schema had no trigger on the view yet.
	c.Assert(readSQLiteCount(c, fixture.db, "SELECT count(*) FROM sqlite_schema WHERE name = 'v_insert'"), qt.Equals, 1)
	_, err := fixture.db.ExecContext(c.Context(), "INSERT INTO visible_items (id, label) VALUES (7, 'stored')")
	c.Assert(err, qt.IsNil)
	var label string
	err = fixture.db.QueryRowContext(c.Context(), "SELECT label FROM items WHERE id = 7").Scan(&label)
	c.Assert(err, qt.IsNil)
	c.Assert(label, qt.Equals, wantLabel)
}

func TestSQLiteViewReplacementOmitsRemovedTriggerE2E(t *testing.T) {
	c := qt.New(t)
	fixture := newSQLiteCarryFixture(c, sqliteViewTriggerOld+sqliteViewTrigger, sqliteViewTriggerNew)
	applied := runPtahIn(c, "schema", "apply", "--db-url", fixture.url, "--schema-file", fixture.schema, "--auto-approve")
	c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
	c.Assert(readSQLiteCount(c, fixture.db, "SELECT count(*) FROM sqlite_schema WHERE name = 'v_insert'"), qt.Equals, 0)
}

func TestSQLiteViewMigrationAndRollbackKeepTriggerE2E(t *testing.T) {
	c := qt.New(t)
	fixture := newSQLiteCarryFixture(c, sqliteViewTriggerOld+sqliteViewTrigger, sqliteViewTriggerNew+sqliteViewTrigger)
	migrations := c.TempDir()
	generated := runPtahIn(c, "migrations", "generate", "--db-url", fixture.url, "--schema-file", fixture.schema,
		"--migrations-dir", migrations, "--name", "change_view")
	c.Assert(generated.ExitCode, qt.Equals, 0, historyComment(generated))
	up := runPtahIn(c, "migrations", "up", "--db-url", fixture.url, "--migrations-dir", migrations)
	c.Assert(up.ExitCode, qt.Equals, 0, historyComment(up))
	assertSQLiteViewTriggerWrites(c, fixture, "stored")
	_, err := fixture.db.ExecContext(c.Context(), "DELETE FROM items")
	c.Assert(err, qt.IsNil)
	down := runPtahIn(c, "migrations", "down", "--db-url", fixture.url, "--migrations-dir", migrations, "--target", "0", "--confirm")
	c.Assert(down.ExitCode, qt.Equals, 0, historyComment(down))
	assertSQLiteViewTriggerWrites(c, fixture, "stored")
}
