package providerhost

// White-box testing required: the part of the host's sequence a membership
// change takes is private plan state, decided before a step crosses the wire,
// and the ordering of the parts is what keeps a member's old membership when
// a grant fails on an engine that commits each statement.

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
)

// TestPlanCommonObjects_GrantsMembershipsBeforeRevokes adds the memberships a
// diff adds, then removes the ones it removes, then adds the ones that wait
// for the removals, all once the tables are created, so a grant that fails
// leaves the member with what it held (stokaro/ptah#7063). Nothing about a
// membership runs before the tables.
func TestPlanCommonObjects_GrantsMembershipsBeforeRevokes(t *testing.T) {
	c := qt.New(t)
	diff := &difftypes.SchemaDiff{
		RoleMembershipsAdded: []difftypes.RoleMembershipRef{
			{Role: "a", Member: "b", AfterRevokes: true},
			{Role: "writers", Member: "app"},
		},
		RoleMembershipsRemoved: []difftypes.RoleMembershipRef{{Role: "b", Member: "a"}, {Role: "readers", Member: "app"}},
	}

	plan, err := (commonPlanner{target: "fixture", commonObjects: true}).planCommonObjects(diff)

	c.Assert(err, qt.IsNil)
	c.Assert(plan.before, qt.HasLen, 0)
	c.Assert(plan.after, qt.CmpEquals(), []ast.Node{
		ast.NewGrantRoleMembership("writers", "app"),
		ast.NewRevokeRoleMembership("b", "a"),
		ast.NewRevokeRoleMembership("readers", "app"),
		ast.NewGrantRoleMembership("a", "b"),
	})
}
