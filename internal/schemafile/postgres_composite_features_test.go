package schemafile_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/config"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/internal/convert/goschematodb"
	"ptah.run/internal/schemafile"
	"ptah.run/migration/planner"
	"ptah.run/migration/schemadiff"
)

func TestCompositeSQLRetainsExplicitPostgresSettings(t *testing.T) {
	const side = `CREATE TABLE side_table (id int PRIMARY KEY); `
	const pair = `CREATE TABLE parent (x int, y int, PRIMARY KEY (x, y)); `
	const child = `CREATE TABLE child (x int, y int, CONSTRAINT fk FOREIGN KEY (x, y) REFERENCES parent(x, y) ON DELETE SET NULL`
	const routine = `CREATE FUNCTION f(x int) RETURNS int LANGUAGE sql IMMUTABLE`
	const roles = `CREATE ROLE app_owner; CREATE ROLE app_reader; `
	const privilege = `ALTER DEFAULT PRIVILEGES FOR ROLE app_owner GRANT SELECT ON TABLES TO app_reader; `
	for _, test := range []struct{ name, before, after, required string }{
		{"table state with a policy", `CREATE TABLE t(id int PRIMARY KEY);`,
			`CREATE TABLE t(id int PRIMARY KEY); ALTER TABLE t ENABLE ROW LEVEL SECURITY; ALTER TABLE t FORCE ROW LEVEL SECURITY; CREATE POLICY own ON t USING (id > 0);`,
			"ENABLE ROW LEVEL SECURITY"},
		{"table persistence", `CREATE TABLE t(id int PRIMARY KEY);`, `CREATE UNLOGGED TABLE t(id int PRIMARY KEY);`, "SET UNLOGGED"},
		{"foreign key delete column list", pair + child + `);`, pair + child + ` (y));`, `SET NULL ("y")`},
		{"routine property", routine + ` AS 'SELECT x';`, routine + ` LEAKPROOF AS 'SELECT x';`, "LEAKPROOF"},
		{"role setting", roles, roles + `ALTER ROLE app_reader SET work_mem = '32MB';`, "ALTER ROLE"},
		{"default privileges", roles, roles + privilege, "ALTER DEFAULT PRIVILEGES"},
		{"default privileges with an explicit namespace limit", roles, "-- ptah:not-described default_privilege\n" + roles + privilege, "ALTER DEFAULT PRIVILEGES"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			runtime := must.Must(builtin.New())
			dir := t.TempDir()
			write := func(name, contents string) schemafile.Source {
				c.Helper()
				path := filepath.Join(dir, name)
				c.Assert(os.WriteFile(path, []byte(contents), 0o600), qt.IsNil)
				return schemafile.Source{URL: path}
			}
			options := schemafile.Options{Dialect: "postgres", SQL: runtime.SQL(), CoverageVocabulary: runtime.CoverageVocabulary()}
			before := write("before.sql", side+test.before)
			after := write("after.sql", test.after)
			current, err := schemafile.LoadSources(c.Context(), []schemafile.Source{before}, options)
			c.Assert(err, qt.IsNil)
			observed, err := goschematodb.ToDBSchema(c.Context(), current, "postgres", runtime)
			c.Assert(err, qt.IsNil)
			plan := func(target *schemamodel.Database) []string {
				c.Helper()
				diff, _, err := schemadiff.CompareReportingUndecidedAdditions(c.Context(), target, observed,
					&config.CompareOptions{Dialect: "postgres"}, runtime)
				c.Assert(err, qt.IsNil)
				statements, err := planner.GenerateSchemaDiffSQLStatements(c.Context(), runtime, diff, "postgres")
				c.Assert(err, qt.IsNil)
				return statements
			}
			plain, err := schemafile.LoadSources(c.Context(), []schemafile.Source{after, write("side.sql", side)}, options)
			c.Assert(err, qt.IsNil)
			composite, err := schemafile.LoadSources(c.Context(), []schemafile.Source{after, write("side.dbml", `Table side_table { id int [pk] }`)}, options)
			c.Assert(err, qt.IsNil)
			statements := plan(composite)
			c.Assert(statements, qt.DeepEquals, plan(plain))
			c.Assert(strings.Join(statements, "\n"), qt.Contains, test.required)
		})
	}
}
