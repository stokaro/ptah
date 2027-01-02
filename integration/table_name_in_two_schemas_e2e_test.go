//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// A foreign key of app.users that references users names the table of the search
// path, as the server reads it, and not app.users. The plan creates each of the
// two keys once, and the next plan finds nothing to change. PostgreSQL answers a
// key written twice with SQLSTATE 42710.
func TestSchemaApplyOneTableNameInTwoSchemasE2E(t *testing.T) {
	const desired = `CREATE SCHEMA app;
CREATE TABLE users (id INTEGER PRIMARY KEY);
CREATE TABLE app.users (
  id INTEGER PRIMARY KEY,
  boss INTEGER CONSTRAINT fk_boss REFERENCES users (id),
  deputy INTEGER CONSTRAINT fk_deputy REFERENCES app.users (id)
);
`
	c := qt.New(t)
	url := dbtarget.Scratch(c, dbtarget.PostgreSQL)

	applied := applySchemaFile(c, url, desired, "--auto-approve")

	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	var keys string
	row := connectDevDialect(c, url).QueryRowContext(c.Context(), "SELECT string_agg(conname || ' ' || confrelid::regclass::text, ', ' ORDER BY conname)"+
		" FROM pg_constraint WHERE contype = 'f' AND conrelid = 'app.users'::regclass")
	c.Assert(row.Scan(&keys), qt.IsNil)
	c.Assert(keys, qt.Equals, "fk_boss users, fk_deputy app.users")
	again := applySchemaFile(c, url, desired, "--dry-run")
	c.Assert(again.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", again.Stdout, again.Stderr))
	c.Assert(again.Stdout, qt.Contains, "Schema is synced, no changes to be made.")
}
