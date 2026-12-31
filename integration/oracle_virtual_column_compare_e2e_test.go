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

// TestSchemaCompareOracleVirtualColumnE2E compares a virtual column whose
// declared expression changed. Oracle stores its own spelling of an
// expression, so without a dev database the command names the column, and
// --exit-code exits 1. The dev key of the project file is used where the flag
// is absent: the change is found, and an unchanged expression, which Oracle
// stores with two comparisons in place of BETWEEN, is no difference.
func TestSchemaCompareOracleVirtualColumnE2E(t *testing.T) {
	c := qt.New(t)
	account := newOracleRoutineAccountWithPrivileges(c, "CREATE VIEW")
	dev := newOracleRoutineAccountWithPrivileges(c, "CREATE VIEW")
	runOracleStatements(c, account, []string{
		"CREATE TABLE items (price NUMBER(10), qty NUMBER(10), total NUMBER GENERATED ALWAYS AS (price * qty) VIRTUAL, " +
			"flag NUMBER GENERATED ALWAYS AS (CASE WHEN qty BETWEEN 1 AND 9 THEN 1 ELSE 0 END) VIRTUAL)",
	})
	declare := func(total string) string {
		return writeDeclaredSchema(c, "CREATE TABLE items (price NUMBER(10), qty NUMBER(10), total NUMBER GENERATED ALWAYS AS ("+total+") VIRTUAL, "+
			"flag NUMBER GENERATED ALWAYS AS (CASE WHEN qty BETWEEN 1 AND 9 THEN 1 ELSE 0 END) VIRTUAL);\n")
	}
	changed, same := declare("price * qty * 2"), declare("price * qty")
	project := c.TempDir()
	c.Assert(os.WriteFile(filepath.Join(project, "ptah.yaml"), []byte("env:\n  local:\n    url: "+account.url+"\n    dev: "+dev.url+"\n"), 0o600), qt.IsNil)
	bare := clirun.Options{Dir: c.TempDir(), Timeout: 2 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}
	inProject := bare
	inProject.Dir = project

	undecided := clirun.Run(c, clirun.Ptah, bare, "schema", "compare", "--db-url", account.url, "--schema-file", changed, "--exit-code")
	decided := clirun.Run(c, clirun.Ptah, inProject, "schema", "compare", "--env", "local", "--schema-file", changed, "--exit-code")
	agreed := clirun.Run(c, clirun.Ptah, inProject, "schema", "compare", "--env", "local", "--schema-file", same, "--exit-code")

	c.Assert(undecided.ExitCode, qt.Equals, 1, qt.Commentf("stdout:\n%s\nstderr:\n%s", undecided.Stdout, undecided.Stderr))
	c.Assert(undecided.Stdout, qt.Contains, "No differences planned, but 2 expressions could not be compared:\n"+
		"  generated column items.flag\n  generated column items.total\n")
	c.Assert(undecided.Stderr, qt.Contains, "warning: expression not compared: generated column items.flag, generated column items.total;")
	c.Assert(decided.ExitCode, qt.Equals, 1, qt.Commentf("stdout:\n%s\nstderr:\n%s", decided.Stdout, decided.Stderr))
	c.Assert(decided.Stdout, qt.Contains, "Differences detected (1 category):")
	c.Assert(decided.Stdout, qt.Not(qt.Contains), "could not be compared")
	c.Assert(agreed.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", agreed.Stdout, agreed.Stderr))
	c.Assert(agreed.Stdout, qt.Contains, "No schema differences detected.")
	c.Assert(oracleTexts(c, dev.owner, "SELECT object_name FROM user_objects"), qt.HasLen, 0)
}

// TestSchemaCompareOracleUnreachableProjectDevE2E names the project file as
// the source of a dev database nothing answers on, as the other commands do.
// A schema with no generated column asks a dev database nothing, so the
// address is not opened.
func TestSchemaCompareOracleUnreachableProjectDevE2E(t *testing.T) {
	c := qt.New(t)
	account := newOracleRoutineAccountWithPrivileges(c, "CREATE VIEW")
	project := c.TempDir()
	c.Assert(os.WriteFile(filepath.Join(project, "ptah.yaml"),
		[]byte("env:\n  local:\n    url: "+account.url+"\n    dev: oracle://u:p@127.0.0.1:1/x\n"), 0o600), qt.IsNil)
	options := clirun.Options{Dir: project, Timeout: 2 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}

	failed := clirun.Run(c, clirun.Ptah, options, "schema", "compare", "--env", "local", "--schema-file",
		writeDeclaredSchema(c, "CREATE TABLE t (a NUMBER(10), b NUMBER GENERATED ALWAYS AS (a * 2) VIRTUAL);\n"))
	unused := clirun.Run(c, clirun.Ptah, options, "schema", "compare", "--env", "local", "--schema-file",
		writeDeclaredSchema(c, "CREATE TABLE t (a NUMBER(10));\n"))

	c.Assert(failed.ExitCode, qt.Equals, 2, qt.Commentf("stdout:\n%s", failed.Stdout))
	c.Assert(failed.Stderr, qt.Contains, "connect to the dev database named in the project file")
	c.Assert(unused.ExitCode, qt.Equals, 0, qt.Commentf("stderr:\n%s", unused.Stderr))
}
