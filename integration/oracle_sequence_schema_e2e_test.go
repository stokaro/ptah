//go:build integration

package integration_test

import (
	"os"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// TestSchemaApplyOracleSequenceInAnotherAccountE2E applies a file that declares
// a sequence in the schema of another account. It is created there. Written
// without its schema, it is created in the account that applies the file.
func TestSchemaApplyOracleSequenceInAnotherAccountE2E(t *testing.T) {
	c := qt.New(t)
	applier := newOracleRoutineAccountWithPrivileges(c, "CREATE SEQUENCE, CREATE ANY SEQUENCE")
	owner := newOracleRoutineAccountWithPrivileges(c, "CREATE SEQUENCE")
	options := clirun.Options{Dir: c.TempDir(), Timeout: 2 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}

	applied := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", applier.url, "--schema-file",
		writeDeclaredSchema(c, "CREATE SEQUENCE "+owner.name+".s1 START WITH 5;\nCREATE SEQUENCE s2;\n"), "--auto-approve")

	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	const sequences = "SELECT sequence_name || ' ' || last_number FROM user_sequences"
	c.Assert(oracleTexts(c, owner.owner, sequences), qt.DeepEquals, []string{"S1 5"})
	c.Assert(oracleTexts(c, applier.owner, sequences), qt.DeepEquals, []string{"S2 1"})
}

// TestSchemaApplyOracleSequenceInItsOwnAccountE2E declares sequences in the
// schema the connection is in, one of them quoted and one with a dot in its
// name. The file compares equal to the account, and a changed cache and a
// removed sequence reach the sequences the file names.
func TestSchemaApplyOracleSequenceInItsOwnAccountE2E(t *testing.T) {
	c := qt.New(t)
	account := newOracleRoutineAccountWithPrivileges(c, "CREATE SEQUENCE")
	options := clirun.Options{Dir: c.TempDir(), Timeout: 2 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}
	kept := func(cache string) string {
		return "CREATE SEQUENCE " + account.name + ".s1" + cache + ";\nCREATE SEQUENCE " + account.name + ".\"Mixed\"" + cache + ";\n" +
			"CREATE SEQUENCE \"a.b\"" + cache + ";\n"
	}
	for _, step := range []struct {
		declared string
		want     []string
	}{
		{declared: kept("") + "CREATE SEQUENCE gone;\n", want: []string{"GONE 20", "Mixed 20", "S1 20", "a.b 20"}},
		{declared: kept(" CACHE 50"), want: []string{"Mixed 50", "S1 50", "a.b 50"}},
	} {
		schemaFile := writeDeclaredSchema(c, step.declared)
		applied := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", account.url, "--schema-file", schemaFile, "--auto-approve")
		c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
		c.Assert(oracleTexts(c, account.owner, "SELECT sequence_name || ' ' || cache_size FROM user_sequences ORDER BY 1"), qt.DeepEquals, step.want)
		again := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", account.url, "--schema-file", schemaFile, "--dry-run")
		c.Assert(again.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", again.Stdout, again.Stderr))
		c.Assert(again.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n")
	}
}
