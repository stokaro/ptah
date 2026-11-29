//go:build integration

package integration_test

import (
	"database/sql"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// TestSchemaApplyOracleCollectionRoutineConvergesE2E applies two functions
// whose result and parameters are user-defined types: a nested table, and a
// varray created under a quoted mixed-case name. ALL_ARGUMENTS reports such a
// type's kind as its DATA_TYPE. Read by it, the first function returns
// `table`, and every plan replaces both functions though nobody changed them.
// Read by the type's name, the second plan is empty and the functions the
// first apply created are the ones still there.
func TestSchemaApplyOracleCollectionRoutineConvergesE2E(t *testing.T) {
	c := qt.New(t)
	account := newOracleRoutineAccountWithPrivileges(c, "CREATE SESSION, CREATE PROCEDURE, CREATE TYPE")
	for _, statement := range []string{
		"CREATE TYPE rv_nums AS TABLE OF NUMBER",
		`CREATE TYPE "MyColl" AS VARRAY(3) OF NUMBER`,
	} {
		_, err := account.owner.ExecContext(c.Context(), statement)
		c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
	}
	file := writeDeclaredSchemaFile(c, "collections.hcl", `function "COLL_F" {
  lang = "plsql"
  return = "rv_nums"
  security = "DEFINER"
  volatility = "VOLATILE"
  as = "BEGIN\n  RETURN rv_nums(1, 2);\nEND;"
}
function "COLL_A" {
  lang = "plsql"
  arg "p" {
    type = rv_nums
  }
  arg "q" {
    type = sql("\"MyColl\"")
  }
  return = "number"
  security = "DEFINER"
  volatility = "VOLATILE"
  as = "BEGIN\n  RETURN p.COUNT + q.COUNT;\nEND;"
}
`)
	apply := func(args ...string) clirun.Result {
		return clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir(), Timeout: 3 * time.Minute},
			append([]string{"schema", "apply", "--db-url", account.url, "--schema-file", file}, args...)...)
	}

	applied := apply("--auto-approve")
	created := oracleFunctionIdentities(c, account.owner)
	settled := apply("--dry-run")

	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	c.Assert(settled.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", settled.Stdout, settled.Stderr))
	c.Assert(settled.Stdout, qt.Contains, "Schema is synced, no changes to be made.")
	c.Assert(oracleFunctionStatuses(created), qt.DeepEquals, []string{"COLL_A VALID", "COLL_F VALID"})
	c.Assert(apply("--auto-approve").ExitCode, qt.Equals, 0)
	c.Assert(oracleFunctionIdentities(c, account.owner), qt.DeepEquals, created)
}

// oracleFunctionIdentities is each function the session's account owns, as
// its name, its object id and its status, in name order. A function dropped
// and created again comes back under another object id.
func oracleFunctionIdentities(c *qt.C, owner *sql.DB) []string {
	c.Helper()
	rows, err := owner.QueryContext(c.Context(),
		"SELECT object_name || ' ' || object_id || ' ' || status FROM user_objects WHERE object_type = 'FUNCTION' ORDER BY object_name")
	c.Assert(err, qt.IsNil)
	defer func() { c.Check(rows.Close(), qt.IsNil) }()
	var functions []string
	for rows.Next() {
		var function string
		c.Assert(rows.Scan(&function), qt.IsNil)
		functions = append(functions, function)
	}
	c.Assert(rows.Err(), qt.IsNil)
	return functions
}

// oracleFunctionStatuses drops the object id from each of identities.
func oracleFunctionStatuses(identities []string) []string {
	statuses := make([]string, 0, len(identities))
	for _, identity := range identities {
		fields := strings.Fields(identity)
		statuses = append(statuses, fields[0]+" "+fields[len(fields)-1])
	}
	return statuses
}
