//go:build integration

package integration_test

import (
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"
)

// definerRoutine is a routine of [viewOwnerTarget] that belongs to {other}, and
// a declaration of it that no engine takes as a replacement, so the plan drops
// the routine and creates it again.
type definerRoutine struct {
	name, held, give, declared string
	// statement is what gives the routine back, and object what the refusal
	// calls it.
	statement, object string
}

var definerRoutines = []definerRoutine{
	{
		name: "a function", held: "CREATE FUNCTION pick(x bigint) RETURNS bigint LANGUAGE sql SECURITY DEFINER AS 'SELECT 1'",
		give:      "ALTER FUNCTION pick(bigint) OWNER TO {other}",
		declared:  "CREATE FUNCTION pick(x bigint) RETURNS text LANGUAGE sql SECURITY DEFINER AS $$SELECT 'a'$$;\n",
		statement: `ALTER FUNCTION "public"."pick"(x bigint) OWNER TO "{other}"`, object: "function",
	},
	{
		name: "a procedure", held: "CREATE PROCEDURE pick(x bigint) LANGUAGE sql SECURITY DEFINER AS 'SELECT 1'",
		give:      "ALTER PROCEDURE pick(bigint) OWNER TO {other}",
		declared:  "CREATE PROCEDURE pick(y bigint) LANGUAGE sql SECURITY DEFINER AS 'SELECT 1';\n",
		statement: `ALTER PROCEDURE "public"."pick"(y bigint) OWNER TO "{other}"`, object: "procedure",
	},
}

// routines reads back the owner and the identity of each routine in public.
func (t viewOwnerTarget) routines(c *qt.C) []string {
	c.Helper()
	return queryStrings(c, t.db, `SELECT p.proname || ' ' || pg_get_userbyid(p.proowner) || ' ' || p.oid::text
FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace WHERE n.nspname = 'public' ORDER BY 1`)
}

// routineOwners is [viewOwnerTarget.routines] without the identity.
func (t viewOwnerTarget) routineOwners(c *qt.C) []string {
	c.Helper()
	return queryStrings(c, t.db, `SELECT p.proname || ' ' || pg_get_userbyid(p.proowner)
FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace WHERE n.nspname = 'public' ORDER BY 1`)
}

// TestSchemaApplyRefusesARoutineOwnerItMayNotGiveE2E changes a SECURITY DEFINER
// routine of another role in a way that needs a drop, as the owner of the
// schema, which may drop the routine and may not give the new one back. The
// server would refuse the statement after the drop has run, and CockroachDB
// keeps what a plan did before the refusal. So the apply asks the server first
// and refuses, and the routine is the one it was.
func TestSchemaApplyRefusesARoutineOwnerItMayNotGiveE2E(t *testing.T) {
	requires := map[string]string{"postgresql": refusalSET, "cockroachdb": refusalMember, "yugabytedb": refusalMember}
	for _, engine := range viewOwnerEngines {
		for _, routine := range definerRoutines {
			t.Run(engine.name+"/"+routine.name, func(t *testing.T) {
				c := qt.New(t)
				applier := newViewOwnerApplier(c, engine)
				target := newViewOwnerTarget(c, engine, applier.statements(slices.Concat(viewOwnerApplierGrants,
					[]string{routine.held, routine.give, "ALTER SCHEMA public OWNER TO {applier}"}))...)
				before := target.routines(c)

				got := runPtahIn(c, "schema", "apply", "--db-url", applier.url(c, target), "--auto-approve", "--format=json",
					"--schema-file", target.schemaFile(c, viewOwnerBody, routine.declared))

				c.Assert(got.ExitCode, qt.Equals, 2, qt.Commentf("stdout:\n%s\nstderr:\n%s", got.Stdout, got.Stderr))
				c.Assert(got.Stderr, qt.Contains, target.expand(applier.expand(routine.statement+" gives the "+routine.object+
					` to role "{other}", which connected role "{applier}" may not give an object to: `+requires[engine.name])))
				c.Assert(got.Stderr, qt.Contains, target.expand(`"{other}" owns the `+routine.object+` now`))
				document := readOwnerRefusal(c, got)
				c.Assert(document.Outcome, qt.Equals, "refused")
				c.Assert(document.Refusal.Code, qt.Equals, "owner-transfer")
				c.Assert(target.routines(c), qt.DeepEquals, before)
			})
		}
	}
}

// TestSchemaApplyGivesARoutineBackToItsOwnerE2E is the control: a member of
// {other}, which may create in public, changes the same routines, and each
// belongs to {other} afterwards.
func TestSchemaApplyGivesARoutineBackToItsOwnerE2E(t *testing.T) {
	for _, engine := range viewOwnerEngines {
		for _, routine := range definerRoutines {
			t.Run(engine.name+"/"+routine.name, func(t *testing.T) {
				c := qt.New(t)
				applier := newViewOwnerApplier(c, engine)
				target := newViewOwnerTarget(c, engine, applier.statements(slices.Concat(viewOwnerApplierGrants,
					[]string{routine.held, routine.give, "GRANT {other} TO {applier}", "GRANT USAGE, CREATE ON SCHEMA public TO {other}"}))...)
				before := target.routines(c)
				schema := target.schemaFile(c, viewOwnerBody, routine.declared)
				apply := []string{"schema", "apply", "--db-url", applier.url(c, target), "--auto-approve", "--schema-file", schema}

				got := runPtahIn(c, apply...)

				c.Assert(got.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", got.Stdout, got.Stderr))
				c.Assert(got.Stdout, qt.Contains, target.expand(routine.statement)+";\n")
				c.Assert(target.routineOwners(c), qt.DeepEquals, target.ownersWant("pick {other}"))
				c.Assert(slices.Equal(target.routines(c), before), qt.IsFalse)
				again := runPtahIn(c, apply...)
				c.Assert(again.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n", qt.Commentf("stderr:\n%s", again.Stderr))
			})
		}
	}
}
