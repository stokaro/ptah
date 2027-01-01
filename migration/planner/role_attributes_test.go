package planner_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/migration/planner"
	"ptah.run/migration/schemadiff"
)

// TestRoleAttributeChange_PlansItsAlterRole compares a role the database holds
// with one that differs in one attribute, and reads the one statement of the
// plan. Each attribute has a row per direction, so an attribute planned the
// wrong way round, as another one or not at all fails its own row.
func TestRoleAttributeChange_PlansItsAlterRole(t *testing.T) {
	for _, test := range []struct {
		name    string
		desired schemamodel.Role
		held    catalog.Role
		want    string
	}{
		{name: "login on", desired: schemamodel.Role{Login: true}, want: "LOGIN"},
		{name: "login off", held: catalog.Role{Login: true}, want: "NOLOGIN"},
		{name: "superuser on", desired: schemamodel.Role{Superuser: true}, want: "SUPERUSER"},
		{name: "superuser off", held: catalog.Role{Superuser: true}, want: "NOSUPERUSER"},
		{name: "createdb on", desired: schemamodel.Role{CreateDB: true}, want: "CREATEDB"},
		{name: "createdb off", held: catalog.Role{CreateDB: true}, want: "NOCREATEDB"},
		{name: "createrole on", desired: schemamodel.Role{CreateRole: true}, want: "CREATEROLE"},
		{name: "createrole off", held: catalog.Role{CreateRole: true}, want: "NOCREATEROLE"},
		{name: "inherit on", desired: schemamodel.Role{Inherit: true}, want: "INHERIT"},
		{name: "inherit off", held: catalog.Role{Inherit: true}, want: "NOINHERIT"},
		{name: "replication on", desired: schemamodel.Role{Replication: true}, want: "REPLICATION"},
		{name: "replication off", held: catalog.Role{Replication: true}, want: "NOREPLICATION"},
		{name: "bypass rls on", desired: schemamodel.Role{BypassRLS: true}, want: "BYPASSRLS"},
		{name: "bypass rls off", desired: schemamodel.Role{BypassRLSStated: true}, held: catalog.Role{BypassRLS: true}, want: "NOBYPASSRLS"},
		{name: "a connection limit", desired: schemamodel.Role{ConnectionLimit: new(int64(5))}, want: "CONNECTION LIMIT 5"},
		{name: "no connection limit", desired: schemamodel.Role{ConnectionLimit: new(int64(-1))}, held: catalog.Role{ConnectionLimit: new(int64(5))}, want: "CONNECTION LIMIT -1"},
		{name: "an expiry", desired: schemamodel.Role{ValidUntil: "2030-01-01T00:00:00Z"}, want: "VALID UNTIL '2030-01-01T00:00:00Z'"},
		{name: "no expiry", desired: schemamodel.Role{ValidUntil: "infinity"}, held: catalog.Role{ValidUntil: "2030-01-01T00:00:00Z"}, want: "VALID UNTIL 'infinity'"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			test.desired.Name, test.held.Name = "app", "app"
			runtime := must.Must(builtin.New())
			diff, err := schemadiff.CompareWithDialect(c.Context(),
				&schemamodel.Database{Roles: []schemamodel.Role{test.desired}},
				&catalog.Database{Roles: []catalog.Role{test.held}}, platform.Postgres, runtime)
			c.Assert(err, qt.IsNil)

			statements, err := planner.GenerateSchemaDiffSQLStatements(c.Context(), runtime, diff, platform.Postgres)

			c.Assert(err, qt.IsNil)
			c.Assert(statements, qt.DeepEquals, []string{"-- Modify role app attributes\nALTER ROLE \"app\" " + test.want})
		})
	}
}

// TestRoleAttributeChange_RefusesAChangeItCannotPlan hands the planner a change
// it has no statement for. A plan that left it out would read as complete while
// the role keeps its old attribute.
func TestRoleAttributeChange_RefusesAChangeItCannotPlan(t *testing.T) {
	for _, test := range []struct {
		name    string
		changes map[string]string
		want    string
	}{
		{
			name: "an attribute PostgreSQL has no statement for", changes: map[string]string{"login": "false -> true", "group": "false -> true"},
			want: `.*postgres cannot change group of role "app" \(false -> true\).*`,
		},
		{
			name: "a value that is neither on nor off", changes: map[string]string{"superuser": "false -> "},
			want: `.*postgres cannot change superuser of role "app" \(false -> \).*`,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			diff := &difftypes.SchemaDiff{RolesModified: []difftypes.RoleDiff{{
				RoleName: "app", Changes: test.changes, Desired: schemamodel.Role{Name: "app", Login: true},
			}}}

			statements, err := planner.GenerateSchemaDiffSQLStatements(c.Context(), must.Must(builtin.New()), diff, platform.Postgres)

			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(statements, qt.IsNil)
		})
	}
}
