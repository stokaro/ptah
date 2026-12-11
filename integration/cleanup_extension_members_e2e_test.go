//go:build integration

package integration_test

import (
	"context"
	"database/sql"
	"fmt"
	"regexp"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// extensionMembersSchema puts two extensions in public beside a table, a
// function and an operator of the database's own. citext and pg_trgm own
// operators, operator classes and families there, and citext owns the min
// and max aggregates.
const extensionMembersSchema = `CREATE EXTENSION citext;
CREATE EXTENSION pg_trgm;
CREATE TABLE t (id integer PRIMARY KEY, name citext);
CREATE FUNCTION f(i integer) RETURNS integer LANGUAGE sql AS 'SELECT i';
CREATE OPERATOR === (LEFTARG = integer, RIGHTARG = integer, FUNCTION = int4eq);
`

// TestCleanupPlanLeavesOutExtensionMembersE2E plans `ptah db drop-all
// --dry-run` on PostgreSQL over a schema holding citext and pg_trgm, and reads
// the plan: it lists the table, the function and the operator the database
// created, and nothing an extension owns. An extension's member goes with
// its extension, and the server refuses to drop one alone; listed, they made
// a plan of 49 changes, 46 of them drops nobody makes.
func TestCleanupPlanLeavesOutExtensionMembersE2E(t *testing.T) {
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(c.Context(), 5*time.Minute)
	defer cancel()
	adminURL := dbtarget.URL(c, dbtarget.PostgreSQL)
	admin, err := sql.Open("pgx", postgresFamilyDriverURL(c, adminURL))
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { c.Check(admin.Close(), qt.IsNil) })
	name := fmt.Sprintf("ptah_cleanup_members_%d", time.Now().UnixNano())
	createE2EDatabase(c, ctx, admin, name)
	c.Cleanup(func() { dropPostgresFamilyE2EDatabase(c, admin, name) })
	target := replaceDatabaseName(c, adminURL, name)
	db, err := sql.Open("pgx", postgresFamilyDriverURL(c, target))
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { c.Check(db.Close(), qt.IsNil) })
	_, err = db.ExecContext(ctx, extensionMembersSchema)
	c.Assert(err, qt.IsNil)

	plan := clirun.Run(c, clirun.Ptah, clirun.Options{}, "db", "drop-all", "--db-url", target, "--dry-run")

	c.Assert(plan.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", plan.Stdout, plan.Stderr))
	c.Assert(plannedCleanupChanges(plan.Stdout), qt.DeepEquals, []string{
		`DROP TABLE IF EXISTS "t" RESTRICT`,
		`DROP OPERATOR IF EXISTS public.===(integer, integer) RESTRICT`,
		`DROP FUNCTION IF EXISTS "f"(i integer) RESTRICT`,
	}, qt.Commentf("stdout:\n%s", plan.Stdout))
}

// plannedCleanupChange is one line of the list of changes a cleanup plan
// prints.
var plannedCleanupChange = regexp.MustCompile(`(?m)^- (.*)$`)

// plannedCleanupChanges is the list of changes a cleanup plan prints, each
// without its "- " marker.
func plannedCleanupChanges(stdout string) []string {
	var changes []string
	for _, match := range plannedCleanupChange.FindAllStringSubmatch(stdout, -1) {
		changes = append(changes, match[1])
	}
	return changes
}
