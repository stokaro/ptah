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

// TestSchemaApplyOracleViewCheckOptionE2E applies views with a check option.
// A body that keeps its closing semicolon creates the same view as one without
// it, and the view refuses the row its condition leaves out. Written after the
// semicolon, the option is a statement of its own, which Oracle refuses once
// the view without it exists. The account compares equal to the file, and to
// the SQL an inspection writes.
func TestSchemaApplyOracleViewCheckOptionE2E(t *testing.T) {
	c := qt.New(t)
	account := newOracleRoutineAccountWithPrivileges(c, "CREATE VIEW")
	options := clirun.Options{Dir: c.TempDir(), Timeout: 2 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}
	declared := filepath.Join(c.TempDir(), "schema.yaml")
	c.Assert(os.WriteFile(declared, []byte(`tables:
  t:
    columns:
      id: {type: INT, primary: true}
views:
  v:
    body: "SELECT id FROM t WHERE id > 0;"
    with_check: true
  w:
    body: "SELECT id FROM t WHERE id > 0"
    with_check: true
`), 0o600), qt.IsNil)

	applied := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", account.url, "--schema-file", declared, "--auto-approve")

	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	for _, insert := range []string{"INSERT INTO v VALUES (-1)", "INSERT INTO w VALUES (-1)"} {
		_, err := account.owner.ExecContext(c.Context(), insert)
		c.Assert(err, qt.ErrorMatches, "(?s).*ORA-01402.*", qt.Commentf("%s", insert))
	}
	inspected := clirun.Run(c, clirun.Ptah, options, "schema", "inspect", "--db-url", account.url, "--format", "sql")
	c.Assert(inspected.ExitCode, qt.Equals, 0, qt.Commentf("stderr:\n%s", inspected.Stderr))
	for _, schemaFile := range []string{declared, writeDeclaredSchema(c, inspected.Stdout)} {
		again := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", account.url, "--schema-file", schemaFile, "--dry-run")
		c.Assert(again.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", again.Stdout, again.Stderr))
		c.Assert(again.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n", qt.Commentf("%s", schemaFile))
	}
}

// TestSchemaApplyOracleNamedCheckOptionE2E applies a view whose check option
// has a name. ALL_VIEWS keeps the option in the text and leaves the name out,
// so the read takes it from ALL_CONSTRAINTS, and a second plan is empty.
func TestSchemaApplyOracleNamedCheckOptionE2E(t *testing.T) {
	c := qt.New(t)
	account := newOracleRoutineAccountWithPrivileges(c, "CREATE VIEW")
	options := clirun.Options{Dir: c.TempDir(), Timeout: 2 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}
	declared := writeDeclaredSchema(c, "CREATE TABLE t (id NUMBER(10) PRIMARY KEY);\n"+
		"CREATE VIEW v AS SELECT id FROM t WHERE id > 0 WITH CHECK OPTION CONSTRAINT v_ck;\n")

	applied := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", account.url, "--schema-file", declared, "--auto-approve")
	again := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", account.url, "--schema-file", declared, "--dry-run")

	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	c.Assert(oracleTexts(c, account.owner, "SELECT constraint_name FROM user_constraints WHERE constraint_type = 'V'"), qt.DeepEquals, []string{"V_CK"})
	c.Assert(again.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", again.Stdout, again.Stderr))
	c.Assert(again.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n")
}
