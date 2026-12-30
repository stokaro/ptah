package pgobjectsprovider_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/config"
	"ptah.run/core/planext"
	"ptah.run/core/schemaext"
	"ptah.run/feature/pgextension"
	"ptah.run/internal/atlashcl"
	"ptah.run/internal/atlashclrender"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/pgobjects"
	"ptah.run/internal/sqlschema"
	"ptah.run/migration/planner"
	"ptah.run/migration/schemadiff"
)

const pgObjectDDL = `CREATE COLLATION ci (provider=icu, locale='und-u-ks-level2', deterministic=false);
 CREATE SERVER files FOREIGN DATA WRAPPER file_fdw;
 CREATE FOREIGN TABLE ft (a text) SERVER files OPTIONS (filename '/dev/null');
 CREATE USER MAPPING FOR PUBLIC SERVER files;
 CREATE EVENT TRIGGER audit ON ddl_command_start WHEN TAG IN ('CREATE TABLE') EXECUTE FUNCTION audit_ddl();
 CREATE CAST (text AS integer) WITH INOUT AS ASSIGNMENT;`

const pgObjectHCL = `collation "ci" {
 provider = icu
 locale = "und-u-ks-level2"
 deterministic = false
}
server "files" { fdw = extension.file_fdw }
foreign_table "ft" {
 server = server.files
 column "a" { type = text }
 options = { filename = "/dev/null" }
}
user_mapping "public" { server = server.files }
event_trigger "audit" {
 on = ddl_command_start
 tags = ["CREATE TABLE"]
 execute = function.audit_ddl
}
cast "text" {
 target = integer
 method = INOUT
 context = ASSIGNMENT
}
`

func TestDatabaseObjectDeclarations(t *testing.T) {
	c := qt.New(t)
	rt := builtintest.Runtime()
	sql, _, err := sqlschema.ReadWith(t.Context(), []byte(pgObjectDDL), "postgres", nil, sqlschema.Options{Owners: rt.SQL()})
	c.Assert(err, qt.IsNil)
	hcl, err := atlashcl.ParseWithOptions(t.Context(), []byte(pgObjectHCL), "schema.hcl", atlashcl.Options{Dialect: "postgres", HCL: rt.HCL()})
	c.Assert(err, qt.IsNil)
	objects, err := sql.FeatureObjects.All()
	c.Assert(err, qt.IsNil)
	c.Assert(objects, qt.HasLen, 6)
	declared, err := hcl.FeatureObjects.All()
	c.Assert(err, qt.IsNil)
	c.Assert(declared, qt.DeepEquals, objects)
	output, err := atlashclrender.RenderInspected(&sql, "public", atlashclrender.Options{Dialect: "postgres", HCL: rt.HCL()})
	c.Assert(err, qt.IsNil)
	again, err := atlashcl.ParseWithOptions(t.Context(), output.Data, "read.hcl", atlashcl.Options{Dialect: "postgres", HCL: rt.HCL()})
	c.Assert(err, qt.IsNil, qt.Commentf("%s", output.Data))
	roundTrip, err := again.FeatureObjects.All()
	c.Assert(err, qt.IsNil)
	c.Assert(roundTrip, qt.HasLen, 6, qt.Commentf("%s", output.Data))
}

func TestDatabaseObjectPlan(t *testing.T) {
	c := qt.New(t)
	rt := builtintest.Runtime()
	desired, _, err := sqlschema.ReadWith(t.Context(), []byte(pgObjectDDL+`
 CREATE EXTENSION file_fdw;
 CREATE FUNCTION audit_ddl() RETURNS event_trigger LANGUAGE plpgsql AS $$ BEGIN END $$;
 CREATE TABLE t(a text COLLATE ci);
 CREATE VIEW v AS SELECT a FROM ft;`), "postgres", nil, sqlschema.Options{Owners: rt.SQL()})
	c.Assert(err, qt.IsNil)
	opts := config.DefaultCompareOptions()
	opts.Dialect = "postgres"
	covered, err := pgobjects.Coverage(schemaext.Observed)
	c.Assert(err, qt.IsNil)
	ext, err := pgextension.CompleteCoverage(schemaext.Observed)
	c.Assert(err, qt.IsNil)
	covered, err = covered.Combine(ext)
	c.Assert(err, qt.IsNil)
	diff, err := schemadiff.CompareWithOptions(t.Context(), &desired, &catalog.Database{FeatureCoverage: covered}, opts, rt)
	c.Assert(err, qt.IsNil)
	sql, err := planner.GenerateSchemaDiffSQLWithOptions(t.Context(), rt, diff, "postgres", planext.Options{Statements: planext.StatementStyleExact})
	c.Assert(err, qt.IsNil)
	for _, pair := range [][2]string{{"CREATE EXTENSION", "CREATE SERVER"}, {"CREATE FUNCTION", "CREATE EVENT TRIGGER"}, {"CREATE COLLATION", "CREATE TABLE"}, {"CREATE SERVER", "CREATE FOREIGN TABLE"}, {"CREATE SERVER", "CREATE USER MAPPING"}, {"CREATE FOREIGN TABLE", "CREATE VIEW"}} {
		first, last := strings.Index(sql, pair[0]), strings.Index(sql, pair[1])
		c.Assert(first >= 0 && first < last, qt.IsTrue, qt.Commentf("%s must precede %s in %s", pair[0], pair[1], sql))
	}
	c.Assert(sql, qt.Contains, "CREATE CAST")
}

func TestDatabaseObjectInvalid(t *testing.T) {
	c := qt.New(t)
	for _, stmt := range []string{"CREATE USER MAPPING FOR PUBLIC SERVER s OPTIONS(password 'redacted-value')", "CREATE CAST (x AS y) WITH INOUT; DELETE FROM t", "CREATE COLLATION ci (provider = wrong, locale = 'DE')", "CREATE EVENT TRIGGER t ON invalid EXECUTE FUNCTION f()", "CREATE FOREIGN TABLE t (a text DEFAULT 'bad') SERVER s"} {
		_, err := pgobjects.ParseCreate(stmt)
		c.Assert(err, qt.IsNotNil)
		c.Assert(err.Error(), qt.Not(qt.Contains), "redacted-value")
	}
}

func TestPostgresPreviewConfinesDeclarations(t *testing.T) {
	c := qt.New(t)
	p := pgobjects.NewPreview(catalog.ServerInfo{Dialect: "postgres"})
	create := "CREATE FOREIGN TABLE logs(a text NOT NULL) SERVER files OPTIONS(filename '/dev/null')"
	c.Assert(p.Inspect(create), qt.Equals, `CREATE TABLE "logs" ("a" text NOT NULL)`)
	db := &catalog.Database{Tables: []catalog.Table{{Name: "logs"}, {Name: "logs", Schema: "other"}}}
	c.Assert(p.Restore(db), qt.IsNil)
	c.Assert(db.Tables, qt.HasLen, 2)
	for _, other := range []string{"CREATE SERVER bad FOREIGN DATA WRAPPER w; DROP TABLE logs", create + "; DROP TABLE logs", "CREATE EVENT TRIGGER broken", "IMPORT FOREIGN SCHEMA public FROM SERVER files INTO public"} {
		c.Assert(p.Rewrite(other), qt.Equals, other)
	}
	c.Assert(p.Rewrite(create), qt.Equals, p.Inspect(create))
	c.Assert(p.Rewrite("CREATE EVENT TRIGGER e ON ddl_command_start EXECUTE FUNCTION f()"), qt.Equals, "SELECT 1")
	c.Assert(p.Rewrite("ALTER EVENT TRIGGER e DISABLE"), qt.Equals, "SELECT 1")
	c.Assert(p.Rewrite("DROP EVENT TRIGGER e"), qt.Equals, "SELECT 1")
	c.Assert(p.Restore(db), qt.IsNil)
	c.Assert(db.Tables, qt.DeepEquals, []catalog.Table{{Name: "logs", Schema: "other"}})
	objects, err := db.FeatureObjects.All()
	c.Assert(err, qt.IsNil)
	c.Assert(objects, qt.HasLen, 1)
	c.Assert(p.Rewrite("DROP FOREIGN TABLE logs"), qt.Equals, `DROP TABLE "logs"`)
	empty := new(catalog.Database)
	c.Assert(p.Restore(empty), qt.IsNil)
	c.Assert(empty.FeatureObjects.IsZero(), qt.IsTrue)
}

func TestPostgresPreviewRestoresOnlyReadForeignTables(t *testing.T) {
	c := qt.New(t)
	p := pgobjects.NewPreview(catalog.ServerInfo{Dialect: "postgres"})
	c.Assert(p.Rewrite("CREATE SERVER files FOREIGN DATA WRAPPER file_fdw"), qt.Equals, "SELECT 1")
	c.Assert(p.Rewrite("CREATE USER MAPPING FOR PUBLIC SERVER files"), qt.Equals, "SELECT 1")
	c.Assert(p.Rewrite("CREATE FOREIGN TABLE logs(a int) SERVER files"), qt.Equals, `CREATE TABLE "logs" ("a" integer)`)
	c.Assert(p.Rewrite("CREATE FOREIGN TABLE other.logs(a text) SERVER files"), qt.Equals, `CREATE TABLE "other"."logs" ("a" text)`)
	for _, test := range []struct {
		wantForeign string
		tables      []catalog.Table
	}{
		{"public.logs", []catalog.Table{{Name: "logs"}}},
		{"other.logs", []catalog.Table{{Name: "logs", Schema: "other"}}},
		{"", nil},
	} {
		db := &catalog.Database{Tables: test.tables}
		c.Assert(p.Restore(db), qt.IsNil)
		c.Assert(db.Tables, qt.HasLen, 0)
		objects, err := db.FeatureObjects.All()
		c.Assert(err, qt.IsNil)
		seen := make(map[string]string)
		for _, object := range objects {
			value, ok := object.Value.(*pgobjects.Definition)
			c.Assert(ok, qt.IsTrue)
			c.Assert(seen[value.Class], qt.Equals, "")
			seen[value.Class] = value.Schema + "." + value.Name
		}
		c.Assert(seen[pgobjects.Server], qt.Equals, ".files")
		c.Assert(seen[pgobjects.Mapping], qt.Equals, ".PUBLIC")
		c.Assert(seen[pgobjects.Foreign], qt.Equals, test.wantForeign)
	}
}

func TestPostgresPreviewScopesCastTypesAndFunctions(t *testing.T) {
	c := qt.New(t)
	p := pgobjects.NewPreview(catalog.ServerInfo{Dialect: "postgres"})
	for _, sql := range []string{
		"CREATE CAST (paint AS text) WITH INOUT",
		"CREATE CAST (int AS other.stage) WITH INOUT",
		"CREATE CAST (other.score AS text) WITH INOUT",
		"CREATE CAST (paint AS integer) WITH FUNCTION other.decode(paint)",
		"CREATE CAST (other.score AS integer) WITH FUNCTION pg_catalog.decode(other.score)",
		"CREATE CAST (text AS \"Case.Name\".stage) WITH INOUT",
		"CREATE EVENT TRIGGER captured ON ddl_command_start EXECUTE FUNCTION other.watch()",
		"CREATE EVENT TRIGGER local_watch ON ddl_command_start EXECUTE FUNCTION watch()",
	} {
		c.Assert(p.Rewrite(sql), qt.Equals, "SELECT 1", qt.Commentf("%s", sql))
	}
	for _, tc := range []struct {
		schemas []catalog.Schema
		want    map[string]bool
	}{
		{[]catalog.Schema{{Name: "public"}}, map[string]bool{"paint AS text": true, "local_watch": true}},
		{[]catalog.Schema{{Name: "other"}}, map[string]bool{"integer AS other.stage": true, "other.score AS text": true, "other.score AS integer": true, "captured": true}},
		{[]catalog.Schema{{Name: "Case.Name"}}, map[string]bool{"text AS \"Case.Name\".stage": true}},
		{[]catalog.Schema{{Name: "public"}, {Name: "other"}}, map[string]bool{"paint AS text": true, "local_watch": true, "integer AS other.stage": true, "other.score AS text": true, "other.score AS integer": true, "captured": true, "paint AS integer": true}},
	} {
		db := &catalog.Database{Schemas: tc.schemas}
		c.Assert(p.Restore(db), qt.IsNil)
		c.Assert(restoredCastAndTriggerNames(c, db), qt.DeepEquals, tc.want)
	}
}

func restoredCastAndTriggerNames(c *qt.C, db *catalog.Database) map[string]bool {
	c.Helper()
	objects, err := db.FeatureObjects.All()
	c.Assert(err, qt.IsNil)
	seen := make(map[string]bool)
	for _, o := range objects {
		d, ok := o.Value.(*pgobjects.Definition)
		c.Assert(ok, qt.IsTrue)
		name := d.Name
		if d.Class == pgobjects.Cast {
			name += " AS " + d.Target
		}
		seen[name] = true
	}
	return seen
}
