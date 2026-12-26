package atlasschema

// White-box testing required: the saved-plan fingerprint is computed by an
// unexported function that both `schema plan` and the verification before an
// apply call. What it must count here is held by fields no codec serializes,
// so the exported catalog fingerprint cannot show it, and the exported
// verification needs a live server.

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/engine/builtin"
)

// salariesHeld is a read of the view salaries after change.
func salariesHeld(change func(*catalog.Database)) *catalog.Database {
	database := &catalog.Database{
		Views:     []catalog.View{{Schema: "public", Name: "salaries", Body: "SELECT 1 AS amount"}},
		Functions: []catalog.Function{{Schema: "public", Name: "total", Returns: "bigint", Language: "sql", Owner: "payroll"}},
		ViewParts: []catalog.ViewParts{{
			Schema: "public", Name: "salaries",
			Columns: []catalog.ViewColumn{{Name: "amount", Default: "0"}},
		}},
	}
	change(database)
	return database
}

// heldChanges are the changes of a database between a plan and its apply that
// make the statements of a rebuild wrong.
var heldChanges = []struct {
	name   string
	change func(*catalog.Database)
}{
	{name: "the default of a view column", change: func(d *catalog.Database) { d.ViewParts[0].Columns[0].Default = "1" }},
	{name: "a trigger on the view", change: func(d *catalog.Database) {
		d.ViewParts[0].Attached = []catalog.ViewAttachment{{Kind: catalog.ViewTrigger, Name: "audit", Statement: "CREATE TRIGGER audit"}}
	}},
	{name: "a default privilege", change: func(d *catalog.Database) {
		d.CreationPrivileges = []catalog.CreationPrivilege{{ObjectType: "TABLE", Role: "reader", Privilege: "SELECT"}}
	}},
	{name: "a grant a selector leaves out", change: func(d *catalog.Database) {
		d.OutOfScope.Grants = []catalog.Grant{{Role: "auditor", Privilege: "SELECT", ObjectType: "TABLE", Schema: "public", ObjectName: "salaries"}}
	}},
	{name: "the owner of a routine", change: func(d *catalog.Database) { d.Functions[0].Owner = "admins" }},
}

// TestPlanSourceFingerprint_CountsWhatARebuildPutsBack_HappyPath binds a saved
// plan that drops a view to everything its later statements take from the
// read. Applied after one of these facts changed, the plan would put the old
// state back over the new one, so the fingerprint does not match.
func TestPlanSourceFingerprint_CountsWhatARebuildPutsBack_HappyPath(t *testing.T) {
	info := catalog.ServerInfo{Dialect: "postgres"}
	statements := []PlanStatement{{SQL: `DROP VIEW "public"."salaries"`}, {SQL: `CREATE VIEW "public"."salaries" AS SELECT 1 AS amount`}}
	for _, tc := range heldChanges {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			runtime := must.Must(builtin.New())

			planned := must.Must(planSourceFingerprint(c.Context(), salariesHeld(func(*catalog.Database) {}), info, statements, runtime))
			same := must.Must(planSourceFingerprint(c.Context(), salariesHeld(func(*catalog.Database) {}), info, statements, runtime))
			changed := must.Must(planSourceFingerprint(c.Context(), salariesHeld(tc.change), info, statements, runtime))

			c.Assert(same, qt.Equals, planned)
			c.Assert(changed, qt.Not(qt.Equals), planned)
		})
	}
}

// TestPlanSourceFingerprint_LeavesOutWhatThePlanDoesNotTouch_HappyPath keeps a
// plan that drops no view and no routine valid over the same changes.
func TestPlanSourceFingerprint_LeavesOutWhatThePlanDoesNotTouch_HappyPath(t *testing.T) {
	info := catalog.ServerInfo{Dialect: "postgres"}
	statements := []PlanStatement{{SQL: `ALTER TABLE "public"."payments" DROP COLUMN "note"`}}
	for _, tc := range heldChanges {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			runtime := must.Must(builtin.New())

			planned := must.Must(planSourceFingerprint(c.Context(), salariesHeld(func(*catalog.Database) {}), info, statements, runtime))
			changed := must.Must(planSourceFingerprint(c.Context(), salariesHeld(tc.change), info, statements, runtime))

			c.Assert(changed, qt.Equals, planned)
		})
	}
}
