//go:build integration

package integration_test

import (
	"os"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// oracleDefaultedRoutines is a schema file whose routines state default values
// in both spellings, with a comma, a parenthesis and a quote inside a literal, a
// call of another routine and a parameter named in quotes.
const oracleDefaultedRoutines = "-- ptah:target oracle\n" +
	"CREATE FUNCTION base_rate RETURN NUMBER IS BEGIN RETURN 0.5; END;\n/\n" +
	"CREATE FUNCTION a_tax(p IN NUMBER, rate IN NUMBER DEFAULT 0.2, extra NUMBER := base_rate) RETURN NUMBER IS BEGIN RETURN p * rate + extra; END;\n/\n" +
	"CREATE FUNCTION label(txt VARCHAR2 := 'A, \"b\" (', more IN VARCHAR2 DEFAULT q'[It's (, Me]', \"My P\" NUMBER DEFAULT NULL) RETURN VARCHAR2 IS BEGIN RETURN txt || more; END;\n/\n"

// TestSchemaApplyOracleRoutineDefaultsE2E creates routines with the default
// values of their parameters, which ALL_ARGUMENTS reports without saying what
// they are. A second plan is empty, the description of the database says them, and
// a changed one is planned and applied.
func TestSchemaApplyOracleRoutineDefaultsE2E(t *testing.T) {
	c := qt.New(t)
	account := newOracleRoutineAccountWithPrivileges(c, "CREATE PROCEDURE")
	options := clirun.Options{Dir: c.TempDir(), Timeout: 3 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}
	apply := func(declared string, arguments ...string) clirun.Result {
		return clirun.Run(c, clirun.Ptah, options, append([]string{"schema", "apply", "--db-url", account.url,
			"--schema-file", writeDeclaredSchema(c, declared)}, arguments...)...)
	}
	const calls = "SELECT a_tax(10) || ' ' || label FROM dual"

	created := apply(oracleDefaultedRoutines, "--auto-approve")
	c.Assert(created.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", created.Stdout, created.Stderr))
	c.Assert(oracleTexts(c, account.owner, calls), qt.DeepEquals, []string{`2.5 A, "b" (It's (, Me`})

	again := apply(oracleDefaultedRoutines, "--dry-run")
	c.Assert(again.ExitCode, qt.Equals, 0, qt.Commentf("stderr:\n%s", again.Stderr))
	c.Assert(again.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n")

	for _, format := range []string{"sql", "hcl"} {
		inspected := clirun.Run(c, clirun.Ptah, options, "schema", "inspect", "--db-url", account.url, "--format", format)
		c.Assert(inspected.ExitCode, qt.Equals, 0, qt.Commentf("stderr:\n%s", inspected.Stderr))
		c.Assert(inspected.Stderr, qt.Not(qt.Contains), "default value")
		back := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", account.url, "--dry-run", "--schema-file",
			writeDeclaredSchemaFile(c, "schema."+format, inspected.Stdout))
		c.Assert(back.ExitCode, qt.Equals, 0, qt.Commentf("%s: %s", format, back.Stderr))
		c.Assert(back.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n", qt.Commentf("%s", inspected.Stdout))
	}
}

// TestMigrationsOracleRoutineDefaultE2E changes the default value of one
// parameter and takes the change back. A file that leaves the default out, as one
// an older read wrote does, plans the routine without it and says so.
func TestMigrationsOracleRoutineDefaultE2E(t *testing.T) {
	c := qt.New(t)
	account := newOracleRoutineAccountWithPrivileges(c, "CREATE PROCEDURE")
	runOracleStatements(c, account, []string{"CREATE FUNCTION tax(p IN NUMBER, rate IN NUMBER DEFAULT 0.2) RETURN NUMBER IS BEGIN RETURN p * rate; END;"})
	options := clirun.Options{Dir: c.TempDir(), Timeout: 3 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}
	routine := func(rate string) string {
		return writeDeclaredSchema(c, "-- ptah:target oracle\nCREATE FUNCTION tax(p IN NUMBER, rate IN NUMBER"+rate+") RETURN NUMBER IS BEGIN RETURN p * rate; END;\n/\n")
	}
	run := func(arguments ...string) clirun.Result {
		result := clirun.Run(c, clirun.Ptah, options, append(arguments, "--db-url", account.url)...)
		c.Assert(result.ExitCode, qt.Equals, 0, qt.Commentf("%v\nstdout:\n%s\nstderr:\n%s", arguments, result.Stdout, result.Stderr))
		return result
	}
	directory := c.TempDir()

	run("migrations", "generate", "--schema-file", routine(" := 0.3"), "--migrations-dir", directory, "--name", "rate")
	run("migrations", "up", "--migrations-dir", directory)
	c.Assert(oracleTexts(c, account.owner, "SELECT TO_CHAR(tax(10)) FROM dual"), qt.DeepEquals, []string{"3"})
	run("migrations", "down", "--migrations-dir", directory, "--target", "0", "--confirm")
	c.Assert(oracleTexts(c, account.owner, "SELECT TO_CHAR(tax(10)) FROM dual"), qt.DeepEquals, []string{"2"})

	without := run("schema", "apply", "--schema-file", routine(""), "--dry-run")
	c.Assert(without.Stdout, qt.Contains, "CREATE OR REPLACE FUNCTION tax(")
	c.Assert(without.Stderr, qt.Contains, "warning: the plan replaces function tax, and parameter rate loses the default 0.2")
}
