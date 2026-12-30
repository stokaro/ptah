package atlashcl_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/atlashcl"
	"ptah.run/internal/atlashclrender"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/convert/dbschematogo"
	"ptah.run/internal/convert/goschematodb"
	"ptah.run/internal/sqlschema"
	"ptah.run/migration/planner"
	"ptah.run/migration/schemadiff"
)

func TestRoleBypassOptionPresence(t *testing.T) {
	runtime := builtintest.Runtime()
	opts := atlashcl.Options{Dialect: "postgres", HCL: runtime.HCL()}
	for _, tc := range []struct {
		name, sql, hcl string
		current        bool
		want           string
	}{
		{"omitted", "CREATE ROLE reader LOGIN;", `role "reader" { login = true }`, true, ""},
		{"user", "CREATE ROLE reader LOGIN;", `user "reader" {}`, true, ""},
		{"disable", "CREATE ROLE reader LOGIN NOBYPASSRLS;", `user "reader" { bypass_rls = false }`, true, `ALTER ROLE "reader" NOBYPASSRLS;`},
		{"enable", "CREATE ROLE reader LOGIN BYPASSRLS;", `user "reader" { bypass_rls = true }`, false, `ALTER ROLE "reader" BYPASSRLS;`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			sql, _, err := sqlschema.ReadWith(t.Context(), []byte(tc.sql), "postgres", nil, sqlschema.Options{Owners: runtime.SQL()})
			c.Assert(err, qt.IsNil)
			desired, err := atlashcl.ParseWithOptions(c.Context(), []byte(tc.hcl), "schema.hcl", opts)
			c.Assert(err, qt.IsNil)
			c.Assert(desired.Roles, qt.DeepEquals, sql.Roles)
			rendered, err := atlashclrender.Render(&sql, atlashclrender.Options{HCL: runtime.HCL(), Dialect: "postgres"})
			c.Assert(err, qt.IsNil)
			parsed, err := atlashcl.ParseWithOptions(c.Context(), rendered.Data, "rendered.hcl", opts)
			c.Assert(err, qt.IsNil)
			c.Assert(parsed.Roles, qt.DeepEquals, sql.Roles)
			db := &catalog.Database{Roles: []catalog.Role{{Name: "reader", Login: true, Inherit: true, BypassRLS: tc.current}}}
			stored, err := goschematodb.ToDBSchema(c.Context(), &sql, "postgres", runtime)
			c.Assert(err, qt.IsNil)
			c.Assert(stored.Roles, qt.HasLen, 1)
			c.Assert(stored.Roles[0].BypassRLSStated, qt.Equals, sql.Roles[0].BypassRLSStated)
			returned, err := dbschematogo.ConvertDBSchemaToGoSchema(c.Context(), stored, "postgres", runtime)
			c.Assert(err, qt.IsNil)
			c.Assert(returned.Roles, qt.HasLen, 1)
			c.Assert(returned.Roles[0].BypassRLSStated, qt.Equals, sql.Roles[0].BypassRLSStated)
			diff, err := schemadiff.CompareWithDialect(t.Context(), returned, db, "postgres", runtime)
			c.Assert(err, qt.IsNil)
			plan, err := planner.GenerateSchemaDiffSQL(t.Context(), runtime, diff, "postgres")
			c.Assert(err, qt.IsNil)
			c.Assert(strings.TrimSpace(strings.TrimPrefix(plan, "-- Modify role reader attributes")), qt.Equals, tc.want)
			creation, err := schemadiff.CompareWithDialect(t.Context(), &sql, &catalog.Database{}, "postgres", runtime)
			c.Assert(err, qt.IsNil)
			create, err := planner.GenerateSchemaDiffSQL(t.Context(), runtime, creation, "postgres")
			c.Assert(err, qt.IsNil)
			c.Assert(strings.Contains(create, "BYPASSRLS"), qt.Equals, strings.Contains(tc.sql, "BYPASSRLS"))
			c.Assert(strings.Contains(create, "NOBYPASSRLS"), qt.Equals, strings.Contains(tc.sql, "NOBYPASSRLS"))
		})
	}
}

func TestGoRoleLeavesUndeclaredAccessAlone(t *testing.T) {
	c := qt.New(t)
	runtime := builtintest.Runtime()
	desired := &schemamodel.Database{Roles: []schemamodel.Role{{Name: "owner", Login: true, Inherit: true, Superuser: true}}}
	observed := &catalog.Database{Roles: []catalog.Role{{
		Name: "owner", Login: true, Inherit: true, Superuser: true,
		BypassRLS: true, ConnectionLimit: new(int64(5)), ValidUntil: "2030-01-01T00:00:00Z",
	}}}
	diff, err := schemadiff.CompareWithDialect(c.Context(), desired, observed, "postgres", runtime)
	c.Assert(err, qt.IsNil)
	c.Assert(diff.HasChanges(), qt.IsFalse)
}
