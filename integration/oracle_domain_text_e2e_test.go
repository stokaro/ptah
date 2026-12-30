//go:build integration

package integration_test

import (
	"os"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// TestSchemaInspectOracleDomainChecksE2E inspects a domain with two checks,
// one of them with an OR inside, and applies the file to a second account.
// The domain created there refuses the values the first one refuses. Joined
// without parentheses, the OR takes in the second check, and -9 is accepted.
func TestSchemaInspectOracleDomainChecksE2E(t *testing.T) {
	c := qt.New(t)
	source := newOracleRoutineAccountOn(c, dbtarget.OracleAdmin23, "CREATE DOMAIN")
	target := newOracleRoutineAccountOn(c, dbtarget.OracleAdmin23, "CREATE DOMAIN")
	runOracleStatements(c, source, []string{
		"CREATE DOMAIN qty_d AS NUMBER CONSTRAINT a CHECK (VALUE < 0 OR VALUE = 20) CONSTRAINT b CHECK (VALUE > -5)",
	})
	options := clirun.Options{Dir: c.TempDir(), Timeout: 3 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}

	inspected := clirun.Run(c, clirun.Ptah, options, "schema", "inspect", "--db-url", source.url, "--format", "sql")
	c.Assert(inspected.ExitCode, qt.Equals, 0, qt.Commentf("stderr:\n%s", inspected.Stderr))
	applied := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", target.url, "--schema-file",
		writeDeclaredSchema(c, inspected.Stdout), "--auto-approve")
	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))

	for _, account := range []oracleRoutineAccount{source, target} {
		runOracleStatements(c, account, []string{"CREATE TABLE q (n qty_d)", "INSERT INTO q VALUES (-3)", "INSERT INTO q VALUES (20)"})
		for _, refused := range []int{-9, 7} {
			_, err := account.owner.ExecContext(c.Context(), "INSERT INTO q VALUES (:1)", refused)
			c.Assert(err, qt.ErrorMatches, "(?s).*ORA-11534.*", qt.Commentf("account %s, value %d", account.name, refused))
		}
	}
}

// TestSchemaApplyOracleDomainSequenceDefaultE2E applies a table whose column
// takes its default from a domain, and the domain from a sequence. Oracle
// stores the default of both qualified and quoted. A second plan is empty: read
// as the column's own default, it is set to NULL on every run, which Oracle
// refuses with ORA-11501. The inspected file names no account and applies to
// another one.
func TestSchemaApplyOracleDomainSequenceDefaultE2E(t *testing.T) {
	c := qt.New(t)
	source := newOracleRoutineAccountOn(c, dbtarget.OracleAdmin23, "CREATE DOMAIN, CREATE SEQUENCE")
	target := newOracleRoutineAccountOn(c, dbtarget.OracleAdmin23, "CREATE DOMAIN, CREATE SEQUENCE")
	options := clirun.Options{Dir: c.TempDir(), Timeout: 3 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}
	declared := writeDeclaredSchema(c, "CREATE SEQUENCE ticket_seq;\n"+
		"CREATE DOMAIN ticket_d AS NUMBER DEFAULT ticket_seq.NEXTVAL;\n"+
		"CREATE TABLE t (no ticket_d, a NUMBER(10));\n")

	applied := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", source.url, "--schema-file", declared, "--auto-approve")
	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	again := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", source.url, "--schema-file", declared, "--dry-run")
	c.Assert(again.ExitCode, qt.Equals, 0, qt.Commentf("stderr:\n%s", again.Stderr))
	c.Assert(again.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n")

	inspected := clirun.Run(c, clirun.Ptah, options, "schema", "inspect", "--db-url", source.url, "--format", "sql")
	c.Assert(inspected.ExitCode, qt.Equals, 0, qt.Commentf("stderr:\n%s", inspected.Stderr))
	c.Assert(inspected.Stdout, qt.Not(qt.Contains), source.name)
	replayed := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", target.url, "--schema-file",
		writeDeclaredSchema(c, inspected.Stdout), "--auto-approve")
	c.Assert(replayed.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", replayed.Stdout, replayed.Stderr))
	runOracleStatements(c, target, []string{"INSERT INTO t (a) VALUES (1)"})
	c.Assert(oracleTexts(c, target.owner, "SELECT no || ',' || a FROM t"), qt.DeepEquals, []string{"1,1"})
}
