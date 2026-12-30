package atlasschema

// White-box testing required: only seedBaseline accepts a recording executor.
// A refused principal must prevent even the first baseline statement.

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/internal/devclean"
	"ptah.run/internal/devseed"
)

func TestRehearsalPrincipals_OnlyLeavesOutUnrelatedUsers(t *testing.T) {
	c := qt.New(t)
	roles := []catalog.Role{
		{Name: "readers"},
		{Name: "connected", DatabaseUser: true, LoginName: "service"},
		{Name: "recipient", DatabaseUser: true},
		{Name: "grantor", DatabaseUser: true},
		{Name: "writer", DatabaseUser: true},
		{Name: "owner", DatabaseUser: true},
		{Name: "principal", DatabaseUser: true},
	}
	current := &catalog.Database{
		Roles:           roles,
		RoleMemberships: []catalog.RoleMembership{{Role: "readers", Member: "writer"}},
		ObjectOwners:    []catalog.ObjectOwner{{Name: "t", Kind: "table", Owner: "owner"}},
		Grants:          []catalog.Grant{{ObjectType: "TABLE", ObjectName: "t", Privilege: "SELECT", Role: "recipient", GrantedBy: "grantor"}},
	}
	got := rehearsalPrincipals(current, []string{"GRANT SELECT ON dbo.t TO [principal]"}, devseed.Options{Dialect: platform.SQLServer})

	c.Assert(got.Roles, qt.DeepEquals, append([]catalog.Role{roles[0]}, roles[2:]...))
	c.Assert(current.Roles[1], qt.DeepEquals, catalog.Role{Name: "connected", DatabaseUser: true, LoginName: "service"})
	c.Assert(current.Roles, qt.HasLen, 7)
}

func TestSeedBaseline_RefusesARequiredSQLServerUserBeforeWriting(t *testing.T) {
	c := qt.New(t)
	current := &catalog.Database{Roles: []catalog.Role{{Name: "app", DatabaseUser: true, LoginName: "service"}}}
	executor := &recordingExecutor{}
	info := catalog.ServerInfo{Dialect: platform.SQLServer}
	dev := baselineDev{info: info, guard: devclean.NewBaselineGuard(info), executor: executor}
	outside := rehearsalOutside{executed: []string{"ALTER ROLE [readers] ADD MEMBER [app]"}}
	render := func(state *catalog.Database) ([]string, error) {
		c.Assert(state.Roles, qt.DeepEquals, current.Roles)
		return []string{"CREATE TABLE dbo.t (id int)", "CREATE USER [app] FOR LOGIN [service]"}, nil
	}

	_, err := seedBaseline(c.Context(), dev, current, nil, outside, render)

	c.Assert(err, qt.ErrorMatches, `(?s)baseline statement 2 .*sqlserver rehearsal baseline refuses CREATE DATABASE PRINCIPAL .*`)
	c.Assert(executor.executed, qt.IsNil)
}
