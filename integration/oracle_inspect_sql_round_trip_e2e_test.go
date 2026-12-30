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

// TestSchemaInspectSQLOracleRoutinesAndSynonymsApplyE2E inspects an Oracle
// account as SQL and applies the file to a second account. The file holds
// PL/SQL routine headers -- parameter modes, RETURN without parentheses, a
// function with no parameters, AUTHID, DETERMINISTIC, a declaration section
// and a closing name -- and a CREATE SYNONYM, and what `schema inspect`
// writes, the SQL reader reads back (stokaro/ptah#6777). The second account
// ends up holding the same objects, each VALID, and neither account has a
// change left to plan from the file.
//
// The synonym is created before the table it names, since a synonym may name
// a type a routine or a column needs. Oracle accepts a synonym for an object
// that does not exist yet and marks it INVALID when the object appears, so the
// apply compiles it once the table exists. The status is read before anything
// queries the synonym, since a query would validate it as well
// (stokaro/ptah#6911).
func TestSchemaInspectSQLOracleRoutinesAndSynonymsApplyE2E(t *testing.T) {
	c := qt.New(t)
	source := newOracleRoutineAccountWithPrivileges(c, "CREATE PROCEDURE, CREATE SYNONYM")
	target := newOracleRoutineAccountWithPrivileges(c, "CREATE PROCEDURE, CREATE SYNONYM")
	for _, statement := range []string{
		"CREATE TABLE t1 (id NUMBER(10) NOT NULL PRIMARY KEY, name VARCHAR2(30))",
		"CREATE SYNONYM syn_t1 FOR t1",
		"CREATE FUNCTION rt(p IN NUMBER, q IN VARCHAR2) RETURN NUMBER AUTHID DEFINER IS\n  v NUMBER := 1;\nBEGIN\n  RETURN p + v;\nEND;",
		"CREATE FUNCTION rt0 RETURN NUMBER DETERMINISTIC IS\nBEGIN\n  RETURN 1;\nEND rt0;",
		"CREATE PROCEDURE pr(p_id IN NUMBER, p_out OUT VARCHAR2) AUTHID CURRENT_USER IS\nBEGIN\n  SELECT name INTO p_out FROM t1 WHERE id = p_id;\nEND;",
	} {
		_, err := source.owner.ExecContext(c.Context(), statement)
		c.Assert(err, qt.IsNil, qt.Commentf("statement: %s", statement))
	}
	options := clirun.Options{Dir: c.TempDir(), Timeout: 3 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}

	inspected := clirun.Run(c, clirun.Ptah, options, "schema", "inspect", "--db-url", source.url, "--format", "sql")

	c.Assert(inspected.ExitCode, qt.Equals, 0, qt.Commentf("stderr:\n%s", inspected.Stderr))
	c.Assert(inspected.Stdout, qt.Contains, "CREATE SYNONYM SYN_T1 FOR T1;")
	schemaFile := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(schemaFile, []byte(inspected.Stdout), 0o600), qt.IsNil)

	applied := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", target.url, "--schema-file", schemaFile, "--auto-approve")

	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	c.Assert(oracleTexts(c, target.owner, "SELECT object_name || ' ' || object_type || ' ' || status FROM user_objects "+
		"WHERE object_name IN ('PR', 'RT', 'RT0', 'SYN_T1', 'T1') ORDER BY 1"), qt.DeepEquals, []string{
		"PR PROCEDURE VALID", "RT FUNCTION VALID", "RT0 FUNCTION VALID", "SYN_T1 SYNONYM VALID", "T1 TABLE VALID",
	})
	c.Assert(oracleTexts(c, target.owner, "SELECT COUNT(*) FROM syn_t1"), qt.DeepEquals, []string{"0"})
	c.Assert(oracleTexts(c, target.owner, "SELECT object_name || ' ' || authid || ' ' || deterministic FROM user_procedures "+
		"WHERE object_type IN ('FUNCTION', 'PROCEDURE') ORDER BY 1"), qt.DeepEquals, []string{
		"PR CURRENT_USER NO", "RT DEFINER NO", "RT0 DEFINER YES",
	})
	c.Assert(oracleTexts(c, target.owner, "SELECT synonym_name || ' ' || NVL(table_owner, '-') || '.' || table_name FROM user_synonyms"),
		qt.DeepEquals, []string{"SYN_T1 " + target.name + ".T1"})
	c.Assert(oracleTexts(c, target.owner, "SELECT object_name || ' ' || position || ' ' || NVL(argument_name, '-') || ' ' || in_out || ' ' || data_type "+
		"FROM user_arguments WHERE object_name IN ('PR', 'RT') ORDER BY object_name, position"), qt.DeepEquals, []string{
		"PR 1 P_ID IN NUMBER", "PR 2 P_OUT OUT VARCHAR2", "RT 0 - OUT NUMBER", "RT 1 P IN NUMBER", "RT 2 Q IN VARCHAR2",
	})
	for _, account := range []oracleRoutineAccount{target, source} {
		planned := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", account.url, "--schema-file", schemaFile, "--dry-run")
		c.Assert(planned.ExitCode, qt.Equals, 0, qt.Commentf("account %s\nstdout:\n%s\nstderr:\n%s", account.name, planned.Stdout, planned.Stderr))
		c.Assert(planned.Stdout, qt.Contains, "Schema is synced, no changes to be made.", qt.Commentf("account %s", account.name))
	}
}
