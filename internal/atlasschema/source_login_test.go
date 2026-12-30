package atlasschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/atlasschema"
	"ptah.run/internal/atlassource"
)

func TestPlaceInCurrentScope_LeavesTheSourceLoginInItsDatabase(t *testing.T) {
	c := qt.New(t)
	roles := []schemamodel.Role{{Name: "svc", DatabaseUser: true, LoginName: "service"}, {Name: "reader"}, {Name: "local", DatabaseUser: true}}
	state := atlassource.State{Kind: atlassource.KindDatabase, DefaultSchema: "app", DB: &catalog.Database{ConnectedRole: "svc"}, Schema: &schemamodel.Database{Roles: roles}}
	target := catalog.ServerInfo{Dialect: platform.SQLServer, Schema: "app"}
	placed, err := atlasschema.PlaceInCurrentScope(target, state)
	c.Assert(err, qt.IsNil)
	c.Assert(placed.Schema.Roles, qt.DeepEquals, roles[1:])
	c.Assert(state.Schema.Roles, qt.HasLen, 3)
	c.Assert(state.Schema.Roles[0].Name, qt.Equals, "svc")

	state.RealmScoped = true
	whole, err := atlasschema.PlaceInCurrentScope(target, state)
	c.Assert(err, qt.IsNil)
	c.Assert(whole.Schema.Roles, qt.DeepEquals, roles)

	state.RealmScoped = false
	state.DB.RoleMemberships = []catalog.RoleMembership{{Role: "reader", Member: "svc"}}
	member, err := atlasschema.PlaceInCurrentScope(target, state)
	c.Assert(err, qt.IsNil)
	c.Assert(member.Schema.Roles, qt.DeepEquals, roles)
}
