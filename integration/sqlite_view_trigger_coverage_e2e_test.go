//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
)

func TestSQLiteViewMigrationAndRollbackKeepUndescribedTriggerE2E(t *testing.T) {
	c := qt.New(t)
	const trigger = "CREATE TRIGGER v_update INSTEAD OF UPDATE OF label ON visible_items " +
		"BEGIN UPDATE items SET label = NEW.label WHERE id = OLD.id; END"
	fixture := newSQLiteCarryFixture(c, sqliteViewTriggerOld+trigger+"; INSERT INTO items VALUES (7, 'initial');", "")
	inspected := runPtahIn(c, "schema", "inspect", "--db-url", fixture.url, "--format", "hcl")
	c.Assert(inspected.ExitCode, qt.Equals, 0, historyComment(inspected))
	c.Assert(inspected.Stdout, qt.Contains, "ptah:not-described trigger")

	changed := strings.Replace(inspected.Stdout, "SELECT id, label FROM items", "SELECT label, id FROM items", 1)
	c.Assert(changed, qt.Not(qt.Equals), inspected.Stdout)
	schema := filepath.Join(c.TempDir(), "schema.hcl")
	c.Assert(os.WriteFile(schema, []byte(changed), 0o600), qt.IsNil)
	migrations := c.TempDir()
	generated := runPtahIn(c, "migrations", "generate", "--db-url", fixture.url, "--schema-file", schema,
		"--migrations-dir", migrations, "--name", "change_view")
	c.Assert(generated.ExitCode, qt.Equals, 0, historyComment(generated))

	up := runPtahIn(c, "migrations", "up", "--db-url", fixture.url, "--migrations-dir", migrations)
	c.Assert(up.ExitCode, qt.Equals, 0, historyComment(up))
	assertSQLiteOmittedViewTrigger(c, fixture, trigger, "after up")

	down := runPtahIn(c, "migrations", "down", "--db-url", fixture.url, "--migrations-dir", migrations, "--target", "0", "--confirm")
	c.Assert(down.ExitCode, qt.Equals, 0, historyComment(down))
	assertSQLiteOmittedViewTrigger(c, fixture, trigger, "after down")
}

func assertSQLiteOmittedViewTrigger(c *qt.C, fixture sqliteCarryFixture, wantSQL, label string) {
	c.Helper()
	var stored string
	err := fixture.db.QueryRowContext(c.Context(), "SELECT sql FROM sqlite_schema WHERE name = 'v_update'").Scan(&stored)
	c.Assert(err, qt.IsNil)
	c.Assert(stored, qt.Equals, wantSQL)
	_, err = fixture.db.ExecContext(c.Context(), "UPDATE visible_items SET label = ? WHERE id = 7", label)
	c.Assert(err, qt.IsNil)
	var observed string
	c.Assert(fixture.db.QueryRowContext(c.Context(), "SELECT label FROM items WHERE id = 7").Scan(&observed), qt.IsNil)
	c.Assert(observed, qt.Equals, label)
}
