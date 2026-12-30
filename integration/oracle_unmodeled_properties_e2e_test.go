//go:build integration

package integration_test

import (
	"os"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// TestSchemaInspectOracleUnmodeledPropertiesE2E reads an account whose objects
// have properties the model does not hold. Each is named on standard error by
// the read and by a comparison, which finds the declared objects in place, and
// a selection that leaves an object out names nothing of it.
func TestSchemaInspectOracleUnmodeledPropertiesE2E(t *testing.T) {
	c := qt.New(t)
	account := newOracleRoutineAccountWithPrivileges(c, "CREATE VIEW, CREATE MATERIALIZED VIEW, CREATE TYPE, CREATE SEQUENCE, CREATE PROCEDURE")
	runOracleStatements(c, account, []string{
		"CREATE TYPE nums AS TABLE OF NUMBER",
		"CREATE TABLE docs (id NUMBER(10) PRIMARY KEY, legacy VARCHAR2(10) INVISIBLE, st NUMBER DEFAULT ON NULL 0, g NUMBER, h NUMBER)",
		"CREATE BITMAP INDEX docs_g ON docs (g)",
		"CREATE INDEX docs_h ON docs (h) REVERSE",
		"CREATE TABLE parts (id NUMBER(10)) PARTITION BY HASH (id) PARTITIONS 4",
		"CREATE TABLE iot (id NUMBER(10) PRIMARY KEY, v NUMBER) ORGANIZATION INDEX INCLUDING id OVERFLOW",
		"CREATE SEQUENCE s1 ORDER",
		"CREATE MATERIALIZED VIEW LOG ON docs WITH PRIMARY KEY",
		"CREATE MATERIALIZED VIEW mv REFRESH FAST ON COMMIT AS SELECT id, g FROM docs",
		"CREATE MATERIALIZED VIEW mv_upd FOR UPDATE AS SELECT id, g FROM docs",
		"CREATE FUNCTION tax(p IN NUMBER, rate IN NUMBER DEFAULT 0.2) RETURN NUMBER RESULT_CACHE IS BEGIN RETURN p * rate; END;",
		"CREATE FUNCTION pf(p IN NUMBER) RETURN nums PIPELINED IS BEGIN PIPE ROW(p); RETURN; END;",
	})
	options := clirun.Options{Dir: c.TempDir(), Timeout: 2 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}

	inspected := clirun.Run(c, clirun.Ptah, options, "schema", "inspect", "--db-url", account.url, "--format", "sql")
	compared := clirun.Run(c, clirun.Ptah, options, "schema", "compare", "--db-url", account.url,
		"--schema-file", writeDeclaredSchema(c, inspected.Stdout), "--exit-code")
	selected := clirun.Run(c, clirun.Ptah, options, "schema", "inspect", "--db-url", account.url, "--format", "sql",
		"--exclude", "DOCS", "--exclude", "*[type=function|sequence|materialized_view]")

	c.Assert(inspected.ExitCode, qt.Equals, 0, qt.Commentf("stderr:\n%s", inspected.Stderr))
	named := []string{
		`function clause "PF"`, `function clause "TAX"`,
		`invisible column "DOCS.LEGACY"`, `column default "DOCS.ST"`,
		`index type "DOCS_G"`, `index type "DOCS_H"`,
		`table partitioning "PARTS"`, `table organization "IOT"`,
		`sequence option "S1"`, `materialized view option "MV"`, `materialized view option "MV_UPD"`,
	}
	for _, object := range named {
		c.Assert(inspected.Stderr, qt.Contains, object+" in the database (Ptah does not model ")
		c.Assert(compared.Stdout, qt.Contains, "  "+object+": Ptah does not model ")
	}
	c.Assert(inspected.Stdout, qt.Not(qt.Contains), "USLOG$_MV_UPD")
	c.Assert(compared.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", compared.Stdout, compared.Stderr))
	c.Assert(compared.Stdout, qt.Contains, "No schema differences detected, but ")
	c.Assert(selected.ExitCode, qt.Equals, 0, qt.Commentf("stderr:\n%s", selected.Stderr))
	c.Assert(selected.Stderr, qt.Contains, `table partitioning "PARTS"`)
	c.Assert(selected.Stderr, qt.Not(qt.Matches), `(?s).*"(DOCS|TAX|PF|S1|MV).*`)
}
