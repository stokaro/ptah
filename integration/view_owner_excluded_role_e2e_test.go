//go:build integration

package integration_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"
)

// An exclude selector that matches a role keeps Ptah from creating, altering or
// dropping that role. It does not let the objects the role owns move to
// another one: a view with security_invoker off reads its tables with its
// owner's rights, so a rebuild that left it with the role applying the plan
// would change what it shows without a word in the plan (stokaro/ptah#7597).

// excludedOwnerHeld gives my_docs, which reads with its owner's rights, and
// "Doc Totals" to {other}, and lets the applier drop both, give them back to
// {other}, and {other} own an object in public.
var excludedOwnerHeld = []string{
	"ALTER VIEW my_docs SET (security_invoker = false)",
	"ALTER VIEW my_docs OWNER TO {other}",
	`ALTER MATERIALIZED VIEW "Doc Totals" OWNER TO {other}`,
	"GRANT {other} TO {applier} WITH INHERIT TRUE, SET TRUE",
	"GRANT CREATE ON SCHEMA public TO {other}",
}

// excludedOwnerSchema declares my_docs without a column it holds and "Doc
// Totals" with another body, so the plan drops each and creates it again. It
// declares no owner and no role.
const excludedOwnerSchema = "CREATE TABLE docs (id integer PRIMARY KEY, body text NOT NULL);\n" +
	"ALTER TABLE docs ENABLE ROW LEVEL SECURITY;\n" +
	"CREATE POLICY docs_owner_sees_one ON docs FOR SELECT TO {owner} USING (id = 1);\n" +
	"CREATE VIEW my_docs WITH (security_invoker = false) AS " + viewOwnerNarrow + ";\n" +
	`CREATE MATERIALIZED VIEW "Doc Totals" AS SELECT count(*) AS total, max(id) AS last FROM docs;` + "\n"

// TestSchemaApplyKeepsAnOwnerAnExcludeSelectorMatchesE2E plans and applies a
// rebuild of my_docs and "Doc Totals", which {other} owns, as a login role
// that is not {other}, with an exclude selector that matches {other}. Both
// objects are dropped and created again, and pg_class.relowner names {other}
// for each afterwards, as it did before the plan. The plan's view effects
// record, in before_plan, the owner the server reported for my_docs when the
// plan started.
func TestSchemaApplyKeepsAnOwnerAnExcludeSelectorMatchesE2E(t *testing.T) {
	selectors := []struct {
		name    string
		exclude string
	}{
		{name: "the owner role by name", exclude: "{other}[type=role]"},
		{name: "every role", exclude: "*[type=role]"},
	}
	for _, selector := range selectors {
		t.Run(selector.name, func(t *testing.T) {
			c := qt.New(t)
			engine := viewOwnerEngines[0]
			applier := newViewOwnerApplier(c, engine)
			target := newViewOwnerTarget(c, engine, applier.statements(slices.Concat(viewOwnerApplierGrants, excludedOwnerHeld))...)
			held := target.owners(c)
			heldViewOwner := queryStrings(c, target.db,
				`SELECT pg_get_userbyid(relowner) FROM pg_class WHERE relname = 'my_docs' AND relkind = 'v'`)
			objects := target.objectIDs(c)
			schema := filepath.Join(c.TempDir(), "schema.sql")
			c.Assert(os.WriteFile(schema, []byte(target.expand(excludedOwnerSchema)), 0o600), qt.IsNil)
			address := applier.url(c, target)
			exclude := target.expand(selector.exclude)

			planned := runPtahIn(c, "schema", "plan", "--db-url", address, "--schema-file", schema,
				"--exclude", exclude, "--dry-run", "--format=json")
			applied := runPtahIn(c, "schema", "apply", "--db-url", address, "--schema-file", schema,
				"--exclude", exclude, "--auto-approve", "--format=json")

			assertRunExited(c, planned, 0)
			assertRunExited(c, applied, 0)
			var report struct {
				Plan struct {
					Statements []beforePlanUnit `json:"statements"`
				} `json:"plan"`
			}
			c.Assert(json.Unmarshal([]byte(planned.Stdout), &report), qt.IsNil, qt.Commentf("%s", planned.Stdout))
			var apply beforePlanDocument
			c.Assert(json.Unmarshal([]byte(applied.Stdout), &apply), qt.IsNil, qt.Commentf("%s", applied.Stdout))
			c.Assert(apply.Outcome, qt.Equals, "applied")
			c.Assert(held, qt.DeepEquals, target.ownersWant("Doc Totals={other}", "my_docs={other}"))
			c.Assert(heldViewOwner, qt.HasLen, 1)
			rebuilt := target.objectIDs(c)
			c.Assert(rebuilt, qt.HasLen, 2)
			c.Assert(rebuilt[0], qt.Not(qt.Equals), objects[0])
			c.Assert(rebuilt[1], qt.Not(qt.Equals), objects[1])
			c.Assert(target.owners(c), qt.DeepEquals, held, qt.Commentf("%s", applied.Stdout))
			c.Assert(heldOwners(report.Plan.Statements), qt.DeepEquals, map[string]any{
				"drop my_docs":   heldViewOwner[0],
				"create my_docs": heldViewOwner[0],
			}, qt.Commentf("%s", planned.Stdout))
			c.Assert(heldOwners(apply.Units), qt.DeepEquals, map[string]any{
				"drop my_docs":   heldViewOwner[0],
				"create my_docs": heldViewOwner[0],
			}, qt.Commentf("%s", applied.Stdout))
		})
	}
}

// excludedOwnerDockerDevURL is the dev database the rehearsal below runs on: a
// server Ptah starts, which holds none of the target's roles until the
// rehearsal gives it the ones the plan names.
const excludedOwnerDockerDevURL = "docker://postgres/16-alpine/ptahexcludedowner"

// TestSchemaApplyRehearsesTheOwnerAnExcludeSelectorMatchesE2E applies the same
// rebuild with an exclude selector that matches {other}, after a rehearsal on a
// dev database Ptah starts. The plan gives my_docs and "Doc Totals" back to
// {other}, so the rehearsal needs {other} on the dev server: the selector
// keeps Ptah from managing the role and leaves it a role of the target, which
// the dev server is given as it is given any other role the plan names.
// Without it the rehearsal fails on a role the dev server does not hold, and
// the plan is not applied.
func TestSchemaApplyRehearsesTheOwnerAnExcludeSelectorMatchesE2E(t *testing.T) {
	c := qt.New(t)
	engine := viewOwnerEngines[0]
	applier := newViewOwnerApplier(c, engine)
	target := newViewOwnerTarget(c, engine, applier.statements(slices.Concat(viewOwnerApplierGrants, excludedOwnerHeld))...)
	held := target.owners(c)
	objects := target.objectIDs(c)
	schema := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(schema, []byte(target.expand(excludedOwnerSchema)), 0o600), qt.IsNil)

	applied := runPtahIn(c, "schema", "apply", "--db-url", applier.url(c, target), "--schema-file", schema,
		"--exclude", target.expand("{other}[type=role]"), "--dev-url", excludedOwnerDockerDevURL, "--auto-approve", "--format=json")

	assertRunExited(c, applied, 0)
	var apply beforePlanDocument
	c.Assert(json.Unmarshal([]byte(applied.Stdout), &apply), qt.IsNil, qt.Commentf("%s", applied.Stdout))
	c.Assert(apply.Outcome, qt.Equals, "applied")
	c.Assert(held, qt.DeepEquals, target.ownersWant("Doc Totals={other}", "my_docs={other}"))
	rebuilt := target.objectIDs(c)
	c.Assert(rebuilt, qt.HasLen, 2)
	c.Assert(rebuilt[0], qt.Not(qt.Equals), objects[0])
	c.Assert(rebuilt[1], qt.Not(qt.Equals), objects[1])
	c.Assert(target.owners(c), qt.DeepEquals, held, qt.Commentf("%s", applied.Stdout))
}
