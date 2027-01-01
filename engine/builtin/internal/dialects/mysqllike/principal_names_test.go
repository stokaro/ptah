package mysqllike_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/core/ptaherr"
	"ptah.run/engine/builtin/internal/dialects/mysqllike"
)

// MySQL removes the white space around a role name, and MariaDB removes the
// trailing spaces, so a padded name reaches another principal than the one it
// spells.
func TestRenderer_RefusesPaddedPrincipals(t *testing.T) {
	const surrounding = `.*principal .* has surrounding white space, which Ptah does not support for MySQL; .*`
	const trailing = `.*principal .* has trailing ASCII spaces, which CREATE ROLE removes; .*`
	engines := []struct {
		dialect        string
		reader, member string
		wantErr        string
	}{
		{dialect: "mysql", reader: " reader", member: " member", wantErr: surrounding},
		{dialect: "mariadb", reader: "reader ", member: "member ", wantErr: trailing},
	}
	for _, engine := range engines {
		for _, test := range []struct {
			name string
			node ast.Node
		}{
			{name: "create role", node: &ast.CreateRoleNode{Name: engine.reader}},
			{name: "drop role", node: &ast.DropRoleNode{Name: engine.reader}},
			{name: "grant", node: ast.NewGrantPrivilege(engine.reader, "TABLE", "t", []string{"SELECT"})},
			{name: "revoke", node: ast.NewRevokePrivilege(engine.reader, "TABLE", "t", []string{"SELECT"})},
			{name: "grant membership", node: &ast.GrantRoleMembershipNode{Role: "reader", Member: engine.member}},
			{name: "revoke membership", node: &ast.RevokeRoleMembershipNode{Role: engine.reader, Member: "member"}},
		} {
			t.Run(engine.dialect+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)

				sql, err := mysqllike.New(engine.dialect).Render(test.node)

				c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
				c.Assert(err, qt.ErrorMatches, engine.wantErr)
				c.Assert(sql, qt.Equals, "")
			})
		}
	}
}
