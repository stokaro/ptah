//go:build integration

package integration_test

import (
	"os"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// TestSchemaApplyOracleSharedNameE2E_FailurePath turns a table into a view of
// its name, and the reverse. The apply is refused before its first statement:
// planned, the CREATE answers ORA-00955 while the old object holds the name,
// after the statements before it have committed. The first of the two
// migrations the refusal names drops the object, and the second creates it.
func TestSchemaApplyOracleSharedNameE2E_FailurePath(t *testing.T) {
	const (
		base  = "CREATE TABLE base (id NUMBER(10) PRIMARY KEY);\n"
		extra = "CREATE TABLE a_first (id NUMBER(10) PRIMARY KEY);\n"
		table = "CREATE TABLE v (id NUMBER(10) PRIMARY KEY);\n"
		view  = "CREATE VIEW v AS SELECT id FROM base;\n"
	)
	tests := []struct {
		name          string
		before, after string
		want          string
		wantType      string
	}{
		{name: "a table that becomes a view", before: table, after: view, wantType: "VIEW",
			want: "make the change in two migrations, the first dropping the table "},
		{name: "a view that becomes a table", before: view, after: table, wantType: "TABLE",
			want: "make the change in two migrations, the first dropping the view "},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			account := newOracleRoutineAccountWithPrivileges(c, "CREATE VIEW")
			options := clirun.Options{Dir: c.TempDir(), Timeout: 2 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}
			apply := func(schema string) clirun.Result {
				return clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", account.url, "--schema-file",
					writeDeclaredSchema(c, schema), "--auto-approve")
			}
			c.Assert(apply(base+test.before).ExitCode, qt.Equals, 0)

			refused := apply(base + extra + test.after)

			c.Assert(refused.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("stdout:\n%s", refused.Stdout))
			c.Assert(refused.Stderr, qt.Contains, "oracle keeps both kinds in one namespace in a schema")
			c.Assert(refused.Stderr, qt.Contains, test.want)
			c.Assert(oracleTexts(c, account.owner, "SELECT table_name FROM user_tables WHERE table_name = 'A_FIRST'"), qt.HasLen, 0)
			c.Assert(apply(base).ExitCode, qt.Equals, 0)
			c.Assert(apply(base+test.after).ExitCode, qt.Equals, 0)
			c.Assert(oracleTexts(c, account.owner, "SELECT object_type FROM user_objects WHERE object_name = 'V'"), qt.DeepEquals, []string{test.wantType})
		})
	}
}

// TestSchemaApplyOracleTableInPlaceOfARoutineE2E replaces a function by a table
// of its name in one plan, which drops the function first.
func TestSchemaApplyOracleTableInPlaceOfARoutineE2E(t *testing.T) {
	c := qt.New(t)
	account := newOracleRoutineAccountWithPrivileges(c, "CREATE PROCEDURE")
	options := clirun.Options{Dir: c.TempDir(), Timeout: 2 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}
	for _, step := range []struct{ schema, want string }{
		{schema: "CREATE FUNCTION x(p IN NUMBER) RETURN NUMBER IS\nBEGIN\n  RETURN p;\nEND;\n/\n", want: "FUNCTION"},
		{schema: "CREATE TABLE x (id NUMBER(10) PRIMARY KEY);\n", want: "TABLE"},
	} {
		applied := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", account.url, "--schema-file",
			writeDeclaredSchema(c, step.schema), "--auto-approve")
		c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
		c.Assert(oracleTexts(c, account.owner, "SELECT object_type FROM user_objects WHERE object_name = 'X'"), qt.DeepEquals, []string{step.want})
	}
}
