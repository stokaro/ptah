package rolemembership_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/schemamodel"
)

// replacedMembership declares app in writers where the database holds app in
// readers: the plan grants one membership and revokes the other.
func replacedMembership() ([]schemamodel.Role, []catalog.RoleMembership) {
	return []schemamodel.Role{
			{Name: "readers", Inherit: true},
			{Name: "writers", Inherit: true},
			{Name: "app", Inherit: true, MemberOf: []string{"writers"}},
		},
		[]catalog.RoleMembership{{Role: "readers", Member: "app"}}
}

// reversedMembership declares b in a where the database holds a in b. Granted
// before the revoke, `GRANT a TO b` would close a loop the server refuses.
func reversedMembership() ([]schemamodel.Role, []catalog.RoleMembership) {
	return []schemamodel.Role{
			{Name: "a", Inherit: true, MemberOfStated: true},
			{Name: "b", Inherit: true, MemberOf: []string{"a"}},
		},
		[]catalog.RoleMembership{{Role: "b", Member: "a"}}
}

// loopThroughAKeptMembership declares c in a where the database holds a in b
// and b in c, and keeps b in c: `GRANT a TO c` closes the loop a, b, c through
// the revoked a in b and the kept b in c.
func loopThroughAKeptMembership() ([]schemamodel.Role, []catalog.RoleMembership) {
	return []schemamodel.Role{
			{Name: "a", Inherit: true, MemberOfStated: true},
			{Name: "b", Inherit: true, MemberOf: []string{"c"}},
			{Name: "c", Inherit: true, MemberOf: []string{"a"}},
		},
		[]catalog.RoleMembership{{Role: "b", Member: "a"}, {Role: "c", Member: "b"}}
}

// optionsAndReplacement declares app in readers without the admin option and
// in writers, where the database holds app in readers with the admin option
// and in others.
func optionsAndReplacement() ([]schemamodel.Role, []catalog.RoleMembership) {
	return []schemamodel.Role{
			{Name: "readers", Inherit: true},
			{Name: "writers", Inherit: true},
			{Name: "others", Inherit: true},
			{Name: "app", Inherit: true, MemberOf: []string{"readers", "writers"}},
		},
		[]catalog.RoleMembership{{Role: "readers", Member: "app", AdminOption: true}, {Role: "others", Member: "app"}}
}

// TestPlan_GrantsBeforeRevokes_HappyPath orders every membership change so a
// statement that fails leaves the member with at least what it held: the
// grants first, the revokes after them, and a grant that would close a loop
// through a revoked membership after the revokes (stokaro/ptah#7063).
func TestPlan_GrantsBeforeRevokes_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		caps    capability.Capabilities
		state   func() ([]schemamodel.Role, []catalog.RoleMembership)
		want    []string
	}{
		{
			name: "postgresql grants the new membership before it revokes the old one", dialect: platform.Postgres,
			caps: capability.Postgres16(), state: replacedMembership,
			want: []string{`GRANT "writers" TO "app";`, `REVOKE "readers" FROM "app";`},
		},
		{
			name: "mysql grants the new membership before it revokes the old one", dialect: platform.MySQL,
			caps: capability.MySQL84(), state: replacedMembership,
			want: []string{"GRANT `writers` TO `app`;", "REVOKE `readers` FROM `app`;"},
		},
		{
			name: "clickhouse grants the new membership before it revokes the old one", dialect: platform.ClickHouse,
			caps: capability.ClickHouse24(), state: replacedMembership,
			want: []string{"GRANT `writers` TO `app`;", "REVOKE `readers` FROM `app`;"},
		},
		{
			name: "postgresql grants a reversed membership after the revoke it needs", dialect: platform.Postgres,
			caps: capability.Postgres16(), state: reversedMembership,
			want: []string{`REVOKE "b" FROM "a";`, `GRANT "a" TO "b";`},
		},
		{
			name: "mysql grants a reversed membership after the revoke it needs", dialect: platform.MySQL,
			caps: capability.MySQL84(), state: reversedMembership,
			want: []string{"REVOKE `b` FROM `a`;", "GRANT `a` TO `b`;"},
		},
		{
			name: "a loop through a kept membership waits for the revoke too", dialect: platform.Postgres,
			caps: capability.Postgres16(), state: loopThroughAKeptMembership,
			want: []string{`REVOKE "b" FROM "a";`, `GRANT "a" TO "c";`},
		},
		{
			name: "mysql revokes and grants again to withdraw the admin option after every other change", dialect: platform.MySQL,
			caps: capability.MySQL84(), state: optionsAndReplacement,
			want: []string{"GRANT `writers` TO `app`;", "REVOKE `others` FROM `app`;", "REVOKE `readers` FROM `app`;", "GRANT `readers` TO `app`;"},
		},
		{
			name: "postgresql 14 withdraws the admin option after the grants and before the revokes", dialect: platform.Postgres,
			caps: capability.Postgres14(), state: optionsAndReplacement,
			want: []string{`GRANT "writers" TO "app";`, `REVOKE ADMIN OPTION FOR "readers" FROM "app";`, `REVOKE "others" FROM "app";`},
		},
		{
			name: "postgresql 16 changes the option in place among the grants", dialect: platform.Postgres,
			caps: capability.Postgres16(), state: optionsAndReplacement,
			want: []string{`GRANT "writers" TO "app";`, `GRANT "readers" TO "app" WITH ADMIN FALSE;`, `REVOKE "others" FROM "app";`},
		},
		{
			name: "clickhouse withdraws the admin option after the grants and before the revokes", dialect: platform.ClickHouse,
			caps: capability.ClickHouse24(), state: optionsAndReplacement,
			want: []string{"GRANT `writers` TO `app`;", "REVOKE ADMIN OPTION FOR `readers` FROM `app`;", "REVOKE `others` FROM `app`;"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			roles, live := test.state()
			got, err := planMemberships(t, test.dialect, test.caps, roles, live)
			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}

// TestPlan_AGrantThatWaitsSaysWhy keeps the reason a grant runs after the
// revokes in the plan, with the risk it carries where each statement commits.
func TestPlan_AGrantThatWaitsSaysWhy(t *testing.T) {
	c := qt.New(t)
	roles, live := reversedMembership()
	raw, err := renderMembershipPlan(t, platform.MySQL, capability.MySQL84(), roles, live)
	c.Assert(err, qt.IsNil)
	c.Assert(raw, qt.Matches, "(?s).*REVOKE `b` FROM `a`;\n"+
		"-- WARNING: b joins a after the revokes above, because granted before them it would close a loop of role "+
		"memberships, which the server refuses. Where the server commits each statement as it runs, a failure here "+
		"leaves b without the memberships they took away\n"+
		"GRANT `a` TO `b`;\n.*")
}
