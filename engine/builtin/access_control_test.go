package builtin_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/ptaherr"
	"ptah.run/engine/builtin"
)

// TestRenderSQL_AccessNodes_FailurePath refuses, on every target without the
// key, a node built by hand that declares what the key holds: a group, a
// membership of one role in another, and a grant or revoke on the database or
// on a scheme object such as a topic.
// The declaration gate refuses the same in a schema; these never reach one.
func TestRenderSQL_AccessNodes_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		caps    capability.Capabilities
		node    ast.Node
		wantKey capability.Capability
	}{
		{name: "a group on PostgreSQL", dialect: platform.Postgres, caps: capability.Postgres18(),
			node: ast.NewCreateRole("readers").SetGroup(true), wantKey: capability.GroupPrincipals},
		{name: "a dropped group on ClickHouse", dialect: platform.ClickHouse, caps: capability.ClickHouse24(),
			node: ast.NewDropRole("readers").SetGroup(true), wantKey: capability.GroupPrincipals},
		{name: "a member added on MariaDB", dialect: platform.MariaDB, caps: capability.MariaDB1011(),
			node: ast.NewGrantRoleMembership("readers", "app"), wantKey: capability.RoleMembership},
		{name: "a member dropped with SQL Server membership disabled", dialect: platform.SQLServer, caps: capability.SQLServer2022().With(capability.RoleMembership, false),
			node: ast.NewRevokeRoleMembership("readers", "app"), wantKey: capability.RoleMembership},
		{name: "a member added with Oracle membership disabled", dialect: platform.Oracle, caps: capability.Oracle23().With(capability.RoleMembershipAdmin, false).With(capability.RoleMembership, false),
			node: ast.NewGrantRoleMembership("readers", "app"), wantKey: capability.RoleMembership},
		{name: "a member added on SQLite", dialect: platform.SQLite, caps: capability.SQLite3(),
			node: ast.NewGrantRoleMembership("readers", "app"), wantKey: capability.RoleMembership},
		{name: "a member added on CockroachDB", dialect: platform.CockroachDB, caps: capability.CockroachDB26(),
			node: ast.NewGrantRoleMembership("readers", "app"), wantKey: capability.RoleMembership},
		{name: "an admin option on a target without it", dialect: platform.Postgres,
			caps: capability.Postgres18().With(capability.RoleMembershipAdmin, false),
			node: ast.NewGrantRoleMembership("readers", "app").SetOptions(new(true), nil, nil), wantKey: capability.RoleMembershipAdmin},
		{name: "a set option on MySQL", dialect: platform.MySQL, caps: capability.MySQL84(),
			node: ast.NewGrantRoleMembership("readers", "app").SetOptions(nil, nil, new(false)), wantKey: capability.RoleMembershipInheritSet},
		{name: "an inherit option on ClickHouse", dialect: platform.ClickHouse, caps: capability.ClickHouse24(),
			node: ast.NewGrantRoleMembership("readers", "app").SetOptions(nil, new(true), nil), wantKey: capability.RoleMembershipInheritSet},
		{name: "an inherit option before PostgreSQL 16", dialect: platform.Postgres, caps: capability.Postgres14(),
			node: ast.NewGrantRoleMembership("readers", "app").SetOptions(nil, new(false), nil), wantKey: capability.RoleMembershipInheritSet},
		{name: "a set option before PostgreSQL 16", dialect: platform.Postgres, caps: capability.Postgres14(),
			node: ast.NewGrantRoleMembership("readers", "app").SetOptions(nil, nil, new(true)), wantKey: capability.RoleMembershipInheritSet},
		{name: "a grant on the database on SQL Server", dialect: platform.SQLServer, caps: capability.SQLServer2022(),
			node: ast.NewGrantPrivilege("app", "DATABASE", "", []string{"SELECT"}), wantKey: capability.DatabaseGrants},
		{name: "a revoke on the database on PostgreSQL", dialect: platform.Postgres, caps: capability.Postgres18(),
			node: ast.NewRevokePrivilege("app", "database", "app", []string{"CONNECT"}), wantKey: capability.DatabaseGrants},
		{name: "a grant on a topic on PostgreSQL", dialect: platform.Postgres, caps: capability.Postgres18(),
			node: ast.NewGrantPrivilege("app", "TOPIC", "app.events", []string{"SELECT"}), wantKey: capability.Topics},
		{name: "a revoke on a coordination node on ClickHouse", dialect: platform.ClickHouse, caps: capability.ClickHouse24(),
			node: ast.NewRevokePrivilege("app", "coordination node", "app.locks", []string{"SELECT"}), wantKey: capability.CoordinationNodes},
		{name: "a grant on a secret on MySQL", dialect: platform.MySQL, caps: capability.MySQL84(),
			node: ast.NewGrantPrivilege("app", "SECRET", "ext.pw", []string{"SELECT ROW"}), wantKey: capability.Secrets},
		{name: "a grant on an external data source on SQL Server", dialect: platform.SQLServer, caps: capability.ForDialect(platform.SQLServer),
			node: ast.NewGrantPrivilege("app", "EXTERNAL DATA SOURCE", "ext.bucket", []string{"SELECT ROW"}), wantKey: capability.ExternalDataSources},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got, err := builtin.RenderSQLWithCapabilities(test.dialect, test.caps, test.node)
			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			var capabilityErr *ptaherr.CapabilityError
			c.Assert(err, qt.ErrorAs, &capabilityErr)
			c.Assert(capabilityErr.Feature, qt.Equals, string(test.wantKey))
			c.Assert(got, qt.Equals, "")
		})
	}
}

// TestRenderSQL_AccessNodes_HappyPath pins that a role and a grant of the
// kinds every target has still render where the keys are absent.
func TestRenderSQL_AccessNodes_HappyPath(t *testing.T) {
	c := qt.New(t)
	got, err := builtin.RenderSQLWithCapabilities(platform.Postgres, capability.Postgres18(),
		ast.NewCreateRole("readers"), ast.NewGrantPrivilege("readers", "SCHEMA", "app", []string{"USAGE"}))
	c.Assert(err, qt.IsNil)
	c.Assert(got, qt.Contains, `CREATE ROLE "readers"`)
	c.Assert(got, qt.Contains, `GRANT USAGE ON SCHEMA "app" TO "readers"`)
}

// TestRenderSQL_MembershipAdminFalseBeforePostgreSQL16 renders an admin option
// stated false as no clause: the line has only WITH ADMIN OPTION, and writing
// it for false would grant the option the declaration withheld.
func TestRenderSQL_MembershipAdminFalseBeforePostgreSQL16(t *testing.T) {
	c := qt.New(t)

	got, err := builtin.RenderSQLWithCapabilities(platform.Postgres, capability.Postgres14(),
		ast.NewGrantRoleMembership("readers", "app").SetOptions(new(false), nil, nil))

	c.Assert(err, qt.IsNil)
	c.Assert(got, qt.Equals, "GRANT \"readers\" TO \"app\";\n")
}
