//go:build integration

package integration_test

import (
	"os"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// TestSchemaApplyOracleForeignKeyActionE2E_FailurePath declares foreign keys
// with an action Oracle has no clause for. The apply is refused before its
// first statement and names the clause. Written without the clause, the key
// does something else than the declaration asks for, and every later plan
// drops it and adds it back.
func TestSchemaApplyOracleForeignKeyActionE2E_FailurePath(t *testing.T) {
	tests := []struct {
		name   string
		clause string
	}{
		{name: "update cascade", clause: "ON UPDATE CASCADE"},
		{name: "update set null", clause: "ON UPDATE SET NULL"},
		{name: "delete set default", clause: "ON DELETE SET DEFAULT"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			account := newOracleRoutineAccountWithPrivileges(c, "CREATE VIEW")
			options := clirun.Options{Dir: c.TempDir(), Timeout: 2 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}

			refused := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", account.url, "--schema-file",
				writeDeclaredSchema(c, "CREATE TABLE p (id NUMBER(10) PRIMARY KEY);\n"+
					"CREATE TABLE c (id NUMBER(10) PRIMARY KEY, p_id NUMBER(10), CONSTRAINT c_p FOREIGN KEY (p_id) REFERENCES p (id) "+test.clause+");\n"),
				"--auto-approve")

			c.Assert(refused.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("stdout:\n%s", refused.Stdout))
			c.Assert(refused.Stderr, qt.Contains, "oracle does not support "+test.clause)
			c.Assert(oracleTexts(c, account.owner, "SELECT table_name FROM user_tables WHERE table_name IN ('P', 'C')"), qt.HasLen, 0)
		})
	}
}

// TestSchemaApplyOracleForeignKeyActionE2E_HappyPath applies keys that ask for
// RESTRICT and NO ACTION, which is what an Oracle key without a clause does,
// beside a key that sets the reference to NULL. The rules read back, and a
// second plan is empty.
func TestSchemaApplyOracleForeignKeyActionE2E_HappyPath(t *testing.T) {
	c := qt.New(t)
	account := newOracleRoutineAccountWithPrivileges(c, "CREATE VIEW")
	options := clirun.Options{Dir: c.TempDir(), Timeout: 2 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}
	schemaFile := writeDeclaredSchema(c, "CREATE TABLE p (id NUMBER(10) PRIMARY KEY);\n"+
		"CREATE TABLE c (id NUMBER(10) PRIMARY KEY, a NUMBER(10), b NUMBER(10), d NUMBER(10),\n"+
		"  CONSTRAINT c_a FOREIGN KEY (a) REFERENCES p (id) ON DELETE RESTRICT ON UPDATE RESTRICT,\n"+
		"  CONSTRAINT c_b FOREIGN KEY (b) REFERENCES p (id) ON DELETE NO ACTION ON UPDATE NO ACTION,\n"+
		"  CONSTRAINT c_d FOREIGN KEY (d) REFERENCES p (id) ON DELETE SET NULL);\n")

	applied := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", account.url, "--schema-file", schemaFile, "--auto-approve")

	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	c.Assert(oracleTexts(c, account.owner, "SELECT constraint_name || ' ' || delete_rule FROM user_constraints WHERE constraint_type = 'R' ORDER BY 1"),
		qt.DeepEquals, []string{"C_A NO ACTION", "C_B NO ACTION", "C_D SET NULL"})
	again := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", account.url, "--schema-file", schemaFile, "--dry-run")
	c.Assert(again.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", again.Stdout, again.Stderr))
	c.Assert(again.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n")
}
