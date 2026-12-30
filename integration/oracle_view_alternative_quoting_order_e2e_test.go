//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// TestSchemaApplyOracleCreatesAViewAfterTheViewItReadsPastAQuotedLiteralE2E
// applies a view whose body holds q'[it's]' before it reads a second view,
// which reads a table. Each object is declared before the one it reads. The
// dependency order reads the q-quoted literal as one string, so it sees the
// read after it and creates the second view first. Read as an ordinary string,
// the apostrophe inside the literal opens a second string that hides the
// read, and the first view is created before the view it reads, which Oracle
// refuses with ORA-00942.
//
// The views are compared by status as well as by presence: a view created
// over a missing object with FORCE exists and is INVALID.
func TestSchemaApplyOracleCreatesAViewAfterTheViewItReadsPastAQuotedLiteralE2E(t *testing.T) {
	c := qt.New(t)
	account := newOracleRoutineAccountWithPrivileges(c, "CREATE VIEW")
	entities := c.TempDir()
	c.Assert(os.WriteFile(filepath.Join(entities, "views.go"), []byte(`package entities

//ptah:schema:view name="a_notes" body="SELECT q'[it's]' AS note, id FROM b_rows"
type NotesView struct{}

//ptah:schema:view name="b_rows" body="SELECT id FROM q_rows"
type RowsView struct{}

//ptah:schema:table name="q_rows"
type QRows struct {
	//ptah:schema:field name="id" type="NUMBER" primary="true"
	ID int
}
`), 0o600), qt.IsNil)
	options := clirun.Options{Dir: c.TempDir(), Timeout: 3 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}

	applied := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", account.url, "--root-dir", entities, "--auto-approve")

	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	c.Assert(oracleTexts(c, account.owner, "SELECT object_name || ' ' || object_type || ' ' || status FROM user_objects "+
		"WHERE object_name IN ('A_NOTES', 'B_ROWS', 'Q_ROWS') ORDER BY 1"), qt.DeepEquals, []string{
		"A_NOTES VIEW VALID", "B_ROWS VIEW VALID", "Q_ROWS TABLE VALID",
	})
	_, err := account.owner.ExecContext(c.Context(), "INSERT INTO q_rows (id) VALUES (1)")
	c.Assert(err, qt.IsNil)
	c.Assert(oracleTexts(c, account.owner, "SELECT note || ' ' || TO_CHAR(id) FROM a_notes"), qt.DeepEquals, []string{"it's 1"})
	second := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", account.url, "--root-dir", entities, "--dry-run")
	c.Assert(second.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", second.Stdout, second.Stderr))
	c.Assert(second.Stdout, qt.Contains, "Schema is synced, no changes to be made.")
}
