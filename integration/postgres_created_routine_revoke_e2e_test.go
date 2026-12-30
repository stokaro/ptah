//go:build integration

package integration_test

import (
	"database/sql"
	"os"
	"path/filepath"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// PostgreSQL gives PUBLIC EXECUTE on a routine it creates and takes a REVOKE
// of a privilege the role does not hold, so a revoke on a routine the plan
// creates is planned there, unlike on MySQL and MariaDB. The apply succeeds,
// the role holds EXECUTE on the function alone, and the next plan finds
// nothing to change.
func TestSchemaApplyPostgresRevokeOnARoutineThePlanCreatesE2E(t *testing.T) {
	c := qt.New(t)
	role := changedRoutineGrantRole(c)
	url := postgresScratchURLOn(c, dbtarget.PostgreSQL, "ptah_rk_new")
	schema := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(schema, []byte("CREATE TABLE t1 (id integer PRIMARY KEY);\n"+
		"CREATE FUNCTION f() RETURNS integer LANGUAGE sql AS $$ SELECT 1 $$;\n"+
		"CREATE PROCEDURE p() LANGUAGE sql AS $$ SELECT 1 $$;\n"+
		"GRANT EXECUTE ON FUNCTION f() TO "+role+";\nGRANT EXECUTE ON PROCEDURE p() TO "+role+";\n"+
		"REVOKE EXECUTE ON PROCEDURE p() FROM "+role+";\n"), 0o600), qt.IsNil)
	options := clirun.Options{Dir: c.TempDir(), Timeout: time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}

	applied := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", url, "--schema-file", schema, "--auto-approve")

	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	c.Assert(applied.Stdout, qt.Contains, `REVOKE EXECUTE ON PROCEDURE "public"."p"() FROM "`+role+`";`)
	db, err := sql.Open("pgx", url)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { c.Check(db.Close(), qt.IsNil) })
	c.Assert(routineACL(c, db, "f()"), qt.Contains, role+"=X/")
	c.Assert(routineACL(c, db, "p()"), qt.Not(qt.Contains), role)

	again := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", url, "--schema-file", schema, "--dry-run")

	c.Assert(again.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", again.Stdout, again.Stderr))
	c.Assert(again.Stdout, qt.Contains, "Schema is synced, no changes to be made.")
}

// routineACL is the proacl entries of the routine signature on db, sorted
// only to disregard their order.
func routineACL(c *qt.C, db *sql.DB, signature string) string {
	c.Helper()
	var acl string
	c.Assert(db.QueryRowContext(c.Context(), `
		SELECT COALESCE(string_agg(entry::text, ',' ORDER BY entry::text), '')
		FROM pg_proc p CROSS JOIN LATERAL unnest(p.proacl) entry
		WHERE p.oid = $1::regprocedure`, signature).Scan(&acl), qt.IsNil)
	return acl
}
