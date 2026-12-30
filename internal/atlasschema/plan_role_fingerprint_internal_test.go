package atlasschema

// White-box testing required: this test exercises the saved-plan fingerprint after role graph selection.
// A helper-only test cannot show whether the selected rows change the plan's
// digest or whether a plan that names the role still binds to it.

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/platform/capability"
	"ptah.run/engine/builtin"
)

func TestPlanSourceFingerprintIgnoresUnrelatedCreatedRoles(t *testing.T) {
	no := false
	for _, test := range []struct {
		name, dialect string
		membership    []catalog.RoleMembership
	}{
		{name: "MySQL", dialect: "mysql"},
		{name: "MariaDB membership between unrelated roles", dialect: "mariadb", membership: []catalog.RoleMembership{{Role: "created", Member: "other"}}},
		{name: "PostgreSQL creator", dialect: "postgres", membership: []catalog.RoleMembership{{
			Role: "created", Member: "runner", AdminOption: true, InheritOption: &no, SetOption: &no,
		}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			runtime := must.Must(builtin.New())
			before := &catalog.Database{ConnectedRole: "runner", Roles: []catalog.Role{{Name: "runner"}}}
			after := &catalog.Database{ConnectedRole: "runner", Roles: []catalog.Role{{Name: "runner"}, {Name: "created"}},
				RoleMemberships: test.membership}
			info := catalog.ServerInfo{Dialect: test.dialect}

			prior := must.Must(planSourceFingerprint(t.Context(), before, info, nil, runtime))
			current := must.Must(planSourceFingerprint(t.Context(), after, info, nil, runtime))
			c.Assert(current, qt.Equals, prior)

			statements := []PlanStatement{{SQL: "GRANT SELECT ON t TO created"}}
			prior = must.Must(planSourceFingerprint(t.Context(), before, info, statements, runtime))
			current = must.Must(planSourceFingerprint(t.Context(), after, info, statements, runtime))
			c.Assert(current, qt.Not(qt.Equals), prior)
		})
	}
}

func TestPlanSourceFingerprintScopesSQLServerMemberships(t *testing.T) {
	c := qt.New(t)
	runtime := must.Must(builtin.New())
	info := catalog.ServerInfo{Dialect: "sqlserver", Capabilities: capability.SQLServer2022()}
	fingerprint := func(db *catalog.Database, sql string) string {
		return must.Must(planSourceFingerprint(t.Context(), db, info, []PlanStatement{{SQL: sql}}, runtime))
	}

	before := &catalog.Database{
		ConnectedRole:   "dbo",
		Roles:           []catalog.Role{{Name: "readers"}, {Name: "batch"}, {Name: "writers"}},
		RoleMemberships: []catalog.RoleMembership{{Role: "readers", Member: "batch"}},
	}
	const grant = "GRANT SELECT ON t TO [readers]"
	prior := fingerprint(before, grant)
	rotated := *before
	rotated.Roles = append(rotated.Roles, catalog.Role{Name: "new_user", DatabaseUser: true})
	rotated.RoleMemberships = append(rotated.RoleMemberships, catalog.RoleMembership{Role: "writers", Member: "new_user"})
	c.Assert(fingerprint(&rotated, grant), qt.Equals, prior)

	const alter = "ALTER ROLE [writers] ADD MEMBER [new_user]"
	c.Assert(fingerprint(&rotated, alter), qt.Not(qt.Equals), fingerprint(before, alter))
	const escaped = "GRANT SELECT ON t TO [read]]ers]"
	quoted := &catalog.Database{
		ConnectedRole: "dbo",
		Roles:         []catalog.Role{{Name: "read]ers"}, {Name: "batch"}},
	}
	withoutMember := fingerprint(quoted, escaped)
	quoted.RoleMemberships = []catalog.RoleMembership{{Role: "read]ers", Member: "batch"}}
	c.Assert(fingerprint(quoted, escaped), qt.Not(qt.Equals), withoutMember)

	rotated.RoleMemberships[1].Role = "batch"
	c.Assert(fingerprint(&rotated, grant), qt.Not(qt.Equals), prior)
}
