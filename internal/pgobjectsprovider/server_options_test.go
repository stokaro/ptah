package pgobjectsprovider_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/config"
	"ptah.run/core/planext"
	"ptah.run/core/schemaext"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/pgobjects"
	"ptah.run/internal/sqlschema"
	"ptah.run/migration/planner"
	"ptah.run/migration/schemadiff"
)

func TestPostgresServerOptionsOnly(t *testing.T) {
	c := qt.New(t)
	rt := builtintest.Runtime()
	const children = `CREATE USER MAPPING FOR PUBLIC SERVER files;
CREATE FOREIGN TABLE ft (a int, b varchar(20)) SERVER files;`
	const before = "CREATE SERVER files FOREIGN DATA WRAPPER postgres_fdw OPTIONS (host 'first', port '5432');"
	const after = "CREATE SERVER files FOREIGN DATA WRAPPER postgres_fdw OPTIONS (host 'second', dbname 'demo');"
	const alter = `ALTER SERVER "files" OPTIONS (SET "host" 'second', DROP "port", ADD "dbname" 'demo');`
	read := sqlschema.Options{Owners: rt.SQL()}
	existing, _, err := sqlschema.ReadWith(t.Context(), []byte(before+children), "postgres", nil, read)
	c.Assert(err, qt.IsNil)
	wanted, _, err := sqlschema.ReadWith(t.Context(), []byte(after+children), "postgres", nil, read)
	c.Assert(err, qt.IsNil)
	cfg := config.DefaultCompareOptions()
	cfg.Dialect = "postgres"
	covered, err := pgobjects.Coverage(schemaext.Observed)
	c.Assert(err, qt.IsNil)
	current := &catalog.Database{FeatureCoverage: covered, FeatureObjects: existing.FeatureObjects}
	diff, err := schemadiff.CompareWithOptions(t.Context(), &wanted, current, cfg, rt)
	c.Assert(err, qt.IsNil)
	ddl, err := planner.GenerateSchemaDiffSQLWithOptions(t.Context(), rt, diff, "postgres", planext.Options{Statements: planext.StatementStyleExact})
	c.Assert(err, qt.IsNil)
	c.Assert(ddl, qt.Contains, alter)
	for _, unwanted := range []string{"DROP SERVER", "CREATE SERVER", "FOREIGN TABLE", "USER MAPPING"} {
		c.Assert(ddl, qt.Not(qt.Contains), unwanted)
	}
	preview := pgobjects.NewPreview(catalog.ServerInfo{Dialect: "postgres"})
	c.Assert(preview.Rewrite(before), qt.Equals, "SELECT 1")
	c.Assert(preview.Inspect(alter), qt.Equals, "SELECT 1")
	c.Assert(preview.Rewrite(alter), qt.Equals, "SELECT 1")
	const extraStatement = "ALTER SERVER files OPTIONS (SET host 'bad'); DROP TABLE t"
	c.Assert(preview.Rewrite(extraStatement), qt.Equals, extraStatement)
	c.Assert(preview.Rewrite("CREATE CAST (paint AS int) WITH INOUT"), qt.Equals, "SELECT 1")
	c.Assert(preview.Rewrite("DROP CAST (paint AS integer)"), qt.Equals, "SELECT 1")
	db := new(catalog.Database)
	c.Assert(preview.Restore(db), qt.IsNil)
	objects, err := db.FeatureObjects.All()
	c.Assert(err, qt.IsNil)
	next, err := pgobjects.ParseCreate(after)
	c.Assert(err, qt.IsNil)
	c.Assert(objects, qt.HasLen, 1)
	c.Assert(objects[0].Value, qt.DeepEquals, next)
}

func TestPostgresObjectTypeAliases(t *testing.T) {
	c := qt.New(t)
	for _, pair := range [][2]string{
		{"CREATE FOREIGN TABLE ft(a int,b varchar(20)) SERVER s", "CREATE FOREIGN TABLE ft(a integer,b character varying(20)) SERVER s"},
		{"CREATE CAST (paint AS int) WITH INOUT", "CREATE CAST (paint AS integer) WITH INOUT"},
		{"CREATE CAST (varchar AS bool) WITH INOUT", "CREATE CAST (character varying AS boolean) WITH INOUT"},
	} {
		declared, err := pgobjects.ParseCreate(pair[0])
		c.Assert(err, qt.IsNil)
		observed, err := pgobjects.ParseCreate(pair[1])
		c.Assert(err, qt.IsNil)
		c.Assert(declared.Ref(), qt.Equals, observed.Ref())
		c.Assert(declared.Equal(observed), qt.IsTrue)
	}
	_, err := pgobjects.ParseCreate("CREATE COLLATION ci (provider=icu,locale='und',version='unknown')")
	c.Assert(err, qt.ErrorMatches, ".*explicit collation version is unsupported.*")
}
