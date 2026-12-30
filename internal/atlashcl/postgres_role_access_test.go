package atlashcl_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/config"
	"ptah.run/core/platform/capability"
	"ptah.run/internal/atlashcl"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/schemasecurity"
	"ptah.run/internal/sqlschema"
	"ptah.run/migration/planner"
	"ptah.run/migration/schemadiff"
)

func TestPostgresRoleAccess(t *testing.T) {
	c := qt.New(t)
	runtime := builtintest.Runtime()
	opts := atlashcl.Options{Dialect: "postgres", HCL: runtime.HCL()}
	hcl, err := atlashcl.ParseWithOptions(c.Context(), []byte(`role "reader" {
 login = true
 bypass_rls = true
 conn_limit = 3
 valid_until = "2030-01-01"
 }`), "schema.hcl", opts)
	c.Assert(err, qt.IsNil)
	desired, _, err := sqlschema.ReadWith(t.Context(), []byte(`CREATE ROLE reader LOGIN BYPASSRLS CONNECTION LIMIT 3 VALID UNTIL '2030-01-01';
 CREATE TABLE t(id int);
 ALTER TABLE t ENABLE ROW LEVEL SECURITY;
 GRANT SELECT ON t TO reader;`), "postgres", nil, sqlschema.Options{Owners: runtime.SQL()})
	c.Assert(err, qt.IsNil)
	c.Assert(hcl.Roles, qt.DeepEquals, desired.Roles)
	report := schemasecurity.Analyze(&desired, schemasecurity.Options{Capabilities: capability.Postgres18()})
	messages := make(map[string][]string)
	for _, finding := range report.Findings {
		messages[finding.Code] = append(messages[finding.Code], finding.Message)
	}
	c.Assert(messages["RLS01"], qt.HasLen, 1)
	c.Assert(messages["RLS01"][0], qt.Contains, "BYPASSRLS")
	db := &catalog.Database{Roles: []catalog.Role{{Name: "reader", Login: true, Inherit: true}}}
	cfg := config.DefaultCompareOptions()
	cfg.Dialect = "postgres"
	diff, err := schemadiff.CompareWithOptions(t.Context(), &desired, db, cfg, runtime)
	c.Assert(err, qt.IsNil)
	planned, err := planner.GenerateSchemaDiffSQL(t.Context(), runtime, diff, "postgres")
	c.Assert(err, qt.IsNil)
	for _, attr := range []string{"BYPASSRLS", "CONNECTION LIMIT 3", "VALID UNTIL '2030-01-01T00:00:00Z'"} {
		c.Assert(planned, qt.Contains, `ALTER ROLE "reader" `+attr)
	}
}

func TestPostgresRoleAccessInvalid(t *testing.T) {
	c := qt.New(t)
	for _, option := range []string{"VALID UNTIL 'bad date'", "CONNECTION LIMIT -2", "CONNECTION LIMIT 2147483648"} {
		_, _, err := sqlschema.Read([]byte("CREATE ROLE reader "+option+";"), "postgres")
		c.Assert(err, qt.IsNotNil)
	}
}
