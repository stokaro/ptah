package atlasschema

// White-box testing required: the saved-plan fingerprint is computed by an
// unexported function that both `schema plan` and the verification before an
// apply call. The owner it must count is one no serialized field carries, so
// the exported catalog fingerprint cannot show it, and the exported
// verification needs a live server.

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/internal/builtintest"
)

// heldBy is a read of the view recent, owned by owner, whose role an exclude
// selector took out of the description.
func heldBy(owner string) *catalog.Database {
	return &catalog.Database{
		Views:                  []catalog.View{{Schema: "public", Name: "recent", Body: "SELECT 1"}},
		ObjectOwnersOutOfScope: []catalog.ObjectOwner{{Kind: "view", Schema: "public", Name: "recent", Owner: owner}},
	}
}

// TestPlanSourceFingerprint_CountsTheOwnerOfAnExcludedRole_HappyPath binds a
// saved plan to the owner of a view whose role an exclude selector took out of
// the description. A plan that drops the view and creates it again gives it
// back to that owner, so a read where another role owns the view does not
// match the plan, and a read where the same role owns it does.
func TestPlanSourceFingerprint_CountsTheOwnerOfAnExcludedRole_HappyPath(t *testing.T) {
	c := qt.New(t)
	runtime := builtintest.Runtime()
	info := catalog.ServerInfo{Dialect: "postgres"}
	statements := []PlanStatement{{SQL: `ALTER VIEW "public"."recent" OWNER TO "reporting"`}}

	planned := must.Must(planSourceFingerprint(c.Context(), heldBy("reporting"), info, statements, runtime))
	same := must.Must(planSourceFingerprint(c.Context(), heldBy("reporting"), info, statements, runtime))
	moved := must.Must(planSourceFingerprint(c.Context(), heldBy("auditors"), info, statements, runtime))

	c.Assert(same, qt.Equals, planned)
	c.Assert(moved, qt.Not(qt.Equals), planned)
}
