//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"
)

func TestApplyRefusesCollidingYAMLTableNamesE2E(t *testing.T) {
	c := qt.New(t)
	fixture := newSQLiteCarryFixture(c, `
CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT);
INSERT INTO users VALUES (1, 'user@example.test');
`, "")
	schema := filepath.Join(c.TempDir(), "schema.yaml")
	c.Assert(os.WriteFile(schema, []byte(`
tables:
  accounts:
    name: users
    columns: {id: {type: INTEGER, primary: true}}
  users:
    columns: {id: {type: INTEGER, primary: true}, email: {type: TEXT}}
`), 0o600), qt.IsNil)

	result := runPtahIn(c, "schema", "apply", "--db-url", fixture.url, "--schema-file", schema, "--auto-approve")
	c.Assert(result.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("%s", result.Stdout))
	c.Assert(result.Stderr, qt.Contains, `table "users" is declared by both table entry "accounts" and table entry "users"`)
	var email string
	c.Assert(fixture.db.QueryRowContext(c.Context(), "SELECT email FROM users WHERE id = 1").Scan(&email), qt.IsNil)
	c.Assert(email, qt.Equals, "user@example.test")
}
