package compare_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/migration/schemadiff/internal/compare"
)

// TestRoleMemberships_MarksGrantsThatWaitForRevokes sets AfterRevokes on an
// added membership whose grant closes a loop through a removed one, and on a
// removed membership whose grant closes a loop in the rollback, which starts
// from the state the diff leaves. Keys match the names the server stores, so
// on Oracle, which folds a name written without quotes to upper case, a
// declared a meets a held A.
func TestRoleMemberships_MarksGrantsThatWaitForRevokes(t *testing.T) {
	tests := []struct {
		name        string
		semantics   identifier.Semantics
		roles       []schemamodel.Role
		held        []catalog.RoleMembership
		wantAdded   []difftypes.RoleMembershipRef
		wantRemoved []difftypes.RoleMembershipRef
	}{
		{
			name:      "a replaced membership waits for nothing either way",
			semantics: postgresSemantics(),
			roles: []schemamodel.Role{
				{Name: "readers"}, {Name: "writers"}, {Name: "app", MemberOf: []string{"writers"}},
			},
			held:        []catalog.RoleMembership{{Role: "readers", Member: "app"}},
			wantAdded:   []difftypes.RoleMembershipRef{{Role: "writers", Member: "app"}},
			wantRemoved: []difftypes.RoleMembershipRef{{Role: "readers", Member: "app"}},
		},
		{
			name:        "a reversed membership waits both ways",
			semantics:   postgresSemantics(),
			roles:       []schemamodel.Role{{Name: "a", MemberOfStated: true}, {Name: "b", MemberOf: []string{"a"}}},
			held:        []catalog.RoleMembership{{Role: "b", Member: "a"}},
			wantAdded:   []difftypes.RoleMembershipRef{{Role: "a", Member: "b", AfterRevokes: true}},
			wantRemoved: []difftypes.RoleMembershipRef{{Role: "b", Member: "a", AfterRevokes: true}},
		},
		{
			name:      "a loop through a kept membership waits",
			semantics: postgresSemantics(),
			roles: []schemamodel.Role{
				{Name: "a", MemberOfStated: true}, {Name: "b", MemberOf: []string{"c"}}, {Name: "c", MemberOf: []string{"a"}},
			},
			held:        []catalog.RoleMembership{{Role: "b", Member: "a"}, {Role: "c", Member: "b"}},
			wantAdded:   []difftypes.RoleMembershipRef{{Role: "a", Member: "c", AfterRevokes: true}},
			wantRemoved: []difftypes.RoleMembershipRef{{Role: "b", Member: "a", AfterRevokes: true}},
		},
		{
			name:        "a declared name meets the name the server stores",
			semantics:   identifier.ForDialect(platform.Oracle),
			roles:       []schemamodel.Role{{Name: "a", MemberOfStated: true}, {Name: "B", MemberOf: []string{"a"}}},
			held:        []catalog.RoleMembership{{Role: "B", Member: "A"}},
			wantAdded:   []difftypes.RoleMembershipRef{{Role: "a", Member: "B", AfterRevokes: true}},
			wantRemoved: []difftypes.RoleMembershipRef{{Role: "B", Member: "A", AfterRevokes: true}},
		},
		{
			name:      "a loop through a membership the declaration leaves to the server waits",
			semantics: postgresSemantics(),
			roles: []schemamodel.Role{
				{Name: "a", MemberOfStated: true}, {Name: "b"}, {Name: "c", MemberOf: []string{"a"}},
			},
			held:        []catalog.RoleMembership{{Role: "b", Member: "a"}, {Role: "c", Member: "b"}},
			wantAdded:   []difftypes.RoleMembershipRef{{Role: "a", Member: "c", AfterRevokes: true}},
			wantRemoved: []difftypes.RoleMembershipRef{{Role: "b", Member: "a", AfterRevokes: true}},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			var diff difftypes.SchemaDiff
			compare.RoleMemberships(&schemamodel.Database{Roles: test.roles}, &catalog.Database{RoleMemberships: test.held}, &diff,
				test.semantics, capability.Of(map[capability.Capability]bool{capability.RoleMembership: true}))
			c.Assert(diff.RoleMembershipsAdded, qt.DeepEquals, test.wantAdded)
			c.Assert(diff.RoleMembershipsRemoved, qt.DeepEquals, test.wantRemoved)
		})
	}
}
