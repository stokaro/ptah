//go:build integration

package postgres_test

import (
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/dbschema"
	"ptah.run/engine/builtin"
	"ptah.run/internal/convert/dbschematogo"
	"ptah.run/internal/schemasecurity"
	"ptah.run/internal/sqlschema"
)

func TestPostgresRoleAccessLive(t *testing.T) {
	c := qt.New(t)
	ctx := c.Context()
	f := prepareRoutineGrantFixture(c, ctx)
	table := f.schema + ".items"
	f.exec(c, ctx, "CREATE TABLE "+table+"(id int)", "GRANT SELECT ON "+table+" TO "+f.role)
	desired, _, err := sqlschema.Read([]byte("CREATE ROLE "+f.role+" LOGIN BYPASSRLS CONNECTION LIMIT 3 VALID UNTIL '2030-01-01'; CREATE TABLE "+table+"(id int); GRANT SELECT ON "+table+" TO "+f.role+";"), "postgres")
	c.Assert(err, qt.IsNil)
	f.apply(c, ctx, &desired)
	c.Assert(f.compare(c, ctx, &desired).RolesModified, qt.HasLen, 0)
	f.exec(c, ctx, "ALTER TABLE "+table+" ENABLE ROW LEVEL SECURITY")
	state, err := dbschema.ReadSchemaWithSchemasContext(ctx, f.conn, []string{f.schema})
	c.Assert(err, qt.IsNil)
	c.Assert(slices.ContainsFunc(state.Roles, func(r catalog.Role) bool {
		return r.Name == f.role && r.BypassRLS && r.ConnectionLimit != nil && *r.ConnectionLimit == 3 && r.ValidUntil == "2030-01-01T00:00:00Z"
	}), qt.IsTrue)
	db, err := dbschematogo.ConvertDBSchemaToGoSchema(ctx, state, "postgres", must.Must(builtin.New()))
	c.Assert(err, qt.IsNil)
	report := schemasecurity.Analyze(db, schemasecurity.Options{Reach: schemasecurity.ReachFromCatalog(state, "public", 50, 100), DefaultSchema: "public", Capabilities: f.conn.Info().Capabilities})
	c.Assert(slices.ContainsFunc(report.Findings, func(finding schemasecurity.Finding) bool {
		return finding.Code == "RLS01" && slices.Contains(finding.Detail.Roles, f.role)
	}), qt.IsTrue, qt.Commentf("%#v", report.Findings))
}
