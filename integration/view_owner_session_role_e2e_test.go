//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

const (
	sessionOwnerHeld     = "CREATE TABLE t (id integer PRIMARY KEY); CREATE VIEW v AS SELECT id FROM t; ALTER VIEW v OWNER TO pg_monitor;"
	sessionOwnerDeclared = "CREATE TABLE t (id integer PRIMARY KEY);\nCREATE VIEW v AS SELECT id FROM t;\nCREATE TABLE added (id integer PRIMARY KEY);\n"
	// sessionOwnerOf says whether the connected role owns v, and sessionOwnerAdded
	// whether the plan ran.
	sessionOwnerOf    = "SELECT (viewowner = current_user)::text FROM pg_views WHERE viewname = 'v'"
	sessionOwnerAdded = "SELECT count(*)::int FROM pg_tables WHERE tablename = 'added'"
)

// TestSchemaApplyGivesAViewToTheSessionRoleE2E edits a plan so that it gives a
// view to the role of the session. The word is no role of the server, and the
// check of the plan's owners leaves the statement to the server, which accepts
// it. PostgreSQL 13 reads CURRENT_ROLE as a syntax error.
func TestSchemaApplyGivesAViewToTheSessionRoleE2E(t *testing.T) {
	tests := []struct {
		role   string
		engine dbtarget.Engine
	}{
		{role: "CURRENT_USER", engine: dbtarget.PostgreSQL},
		{role: "current_role", engine: dbtarget.PostgreSQL},
		{role: "SESSION_USER", engine: dbtarget.PostgreSQL},
		{role: "CURRENT_USER", engine: dbtarget.PostgreSQL13},
	}
	for _, test := range tests {
		t.Run(test.role+" on "+test.engine.String(), func(t *testing.T) {
			c := qt.New(t)
			target := scratchBuiltFrom(c, test.engine, sessionOwnerHeld)

			run := applyWithPrepended(c, target, writeSchemaSQL(c, sessionOwnerDeclared), "ALTER VIEW v OWNER TO "+test.role)

			c.Assert(run.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", run.Stdout, run.Stderr))
			c.Assert(readStrings(c, target, sessionOwnerOf), qt.DeepEquals, []string{"true"})
			c.Assert(readInt(c, target, sessionOwnerAdded), qt.Equals, 1)
		})
	}
}

// TestSchemaApplyRefusesAQuotedSessionWordE2E is the control: in quotes the word
// is the name of a role, and the server holds no such role.
func TestSchemaApplyRefusesAQuotedSessionWordE2E(t *testing.T) {
	c := qt.New(t)
	target := scratchBuiltFrom(c, dbtarget.PostgreSQL, sessionOwnerHeld)

	run := applyWithPrepended(c, target, writeSchemaSQL(c, sessionOwnerDeclared), `ALTER VIEW v OWNER TO "current_user"`)

	c.Assert(run.ExitCode, qt.Not(qt.Equals), 0)
	c.Assert(run.Stderr, qt.Contains, `gives the object to role "current_user", which the server does not hold`)
	c.Assert(readStrings(c, target, sessionOwnerOf), qt.DeepEquals, []string{"false"})
	c.Assert(readInt(c, target, sessionOwnerAdded), qt.Equals, 0)
}
