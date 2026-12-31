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

const defaultedOracleDomains = "CREATE SEQUENCE sq;\n" +
	"CREATE DOMAIN d_seq AS NUMBER(10) DEFAULT sq.NEXTVAL;\n" +
	"CREATE DOMAIN d_text AS VARCHAR2(10) DEFAULT 'x''y';\n" +
	"CREATE DOMAIN d_num AS NUMBER DEFAULT 5;\n"

// TestSchemaApplyOracleDomainDefaultE2E creates the domains in one run and the
// table their columns are typed by in the next, which is where Oracle stores a
// domain's default in the column with NUL bytes behind it. A column that states
// the default of its domain once more is the column that leaves it out: Oracle
// refuses a statement that changes it, so a plan that holds one fails on every
// run.
func TestSchemaApplyOracleDomainDefaultE2E(t *testing.T) {
	const (
		plain  = "CREATE TABLE t (id NUMBER(10) PRIMARY KEY, a d_seq, b d_text, c d_num);\n"
		stated = `CREATE TABLE t (id NUMBER(10) PRIMARY KEY, a d_seq DEFAULT "SQ"."NEXTVAL", b d_text DEFAULT 'x''y', c d_num DEFAULT 5);` + "\n"
	)
	c := qt.New(t)
	account := newOracleRoutineAccountOn(c, dbtarget.OracleAdmin23, "CREATE SEQUENCE, CREATE DOMAIN")
	options := clirun.Options{Dir: c.TempDir(), Timeout: 2 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}
	run := func(verb, schema string, flags ...string) clirun.Result {
		return clirun.Run(c, clirun.Ptah, options, append([]string{"schema", verb, "--db-url", account.url, "--schema-file", writeDeclaredSchema(c, schema)}, flags...)...)
	}

	domains := run("apply", defaultedOracleDomains, "--auto-approve")
	table := run("apply", defaultedOracleDomains+stated, "--auto-approve")

	c.Assert(domains.ExitCode, qt.Equals, 0, qt.Commentf("stderr:\n%s", domains.Stderr))
	c.Assert(table.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", table.Stdout, table.Stderr))
	c.Assert(oracleTexts(c, account.owner, "SELECT column_name || ' ' || domain_name FROM user_tab_cols WHERE table_name = 'T' AND domain_name IS NOT NULL ORDER BY 1"),
		qt.DeepEquals, []string{"A D_SEQ", "B D_TEXT", "C D_NUM"})
	for _, schema := range []string{plain, stated} {
		compared := run("compare", defaultedOracleDomains+schema, "--exit-code")
		c.Assert(compared.ExitCode, qt.Equals, 0, qt.Commentf("schema:\n%s\nstdout:\n%s\nstderr:\n%s", schema, compared.Stdout, compared.Stderr))
	}
}
