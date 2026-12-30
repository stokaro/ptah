package atlasschema_test

import (
	"bytes"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/difftypes"
	"ptah.run/internal/schemacompare"
)

// TestReportUnmanagedRoleMemberships_HappyPath pins the line written for each
// membership the plan keeps because its member states no membership. The
// comparison does not know which source declared the role, so the line names
// member_of and a SQL schema file's GRANT, and says that a SQL schema file
// cannot state that a role belongs to no role.
func TestReportUnmanagedRoleMemberships_HappyPath(t *testing.T) {
	memberships := []difftypes.RoleMembershipRef{
		{Role: "readers", Member: "app"},
		{Role: "writers", Member: "batch"},
	}
	t.Run("lines", func(t *testing.T) {
		c := qt.New(t)
		var out bytes.Buffer

		schemacompare.ReportUnmanagedRoleMemberships(&out, memberships)

		c.Assert(out.String(), qt.Equals,
			`UNMANAGED: role "app" is a member of the declared role "readers", and its declaration states no membership, `+
				`so the plan keeps the membership; to manage its memberships, state member_of on "app", `+
				"or in a SQL schema file GRANT readers TO app; an empty member_of list revokes them all, "+
				"which a SQL schema file cannot state\n"+
				`UNMANAGED: role "batch" is a member of the declared role "writers", and its declaration states no membership, `+
				`so the plan keeps the membership; to manage its memberships, state member_of on "batch", `+
				"or in a SQL schema file GRANT writers TO batch; an empty member_of list revokes them all, "+
				"which a SQL schema file cannot state\n")
	})
	t.Run("no writer", func(t *testing.T) {
		c := qt.New(t)
		c.Assert(func() { schemacompare.ReportUnmanagedRoleMemberships(nil, memberships) }, qt.Not(qt.PanicMatches), ".*")
	})
}
