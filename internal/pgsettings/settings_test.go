package pgsettings_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/config"
	"ptah.run/core/planext"
	"ptah.run/core/schemaext"
	"ptah.run/internal/atlashcl"
	"ptah.run/internal/atlashclrender"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/convert/goschematodb"
	"ptah.run/internal/pgsettings"
	"ptah.run/internal/sqlschema"
	"ptah.run/migration/planner"
	"ptah.run/migration/schemadiff"
)

const declaration = `CREATE TABLE t(id integer) USING heap WITH (fillfactor=70,autovacuum_enabled=false);
ALTER TABLE ONLY t REPLICA IDENTITY FULL;`

func TestPostgresSettings(t *testing.T) {
	c := qt.New(t)
	rt := builtintest.Runtime()
	sql, _, err := sqlschema.ReadWith(t.Context(), []byte(declaration), "postgres", nil, sqlschema.Options{Owners: rt.SQL()})
	c.Assert(err, qt.IsNil)
	hcl, err := atlashcl.ParseWithOptions(t.Context(), []byte(`table "t" {
 access_method = heap
 replica_identity = FULL
 storage_params {
  fillfactor = 70
  autovacuum_enabled = false
 }
 column "id" {
  type = integer
  null = true
 }
}`), "table.hcl", atlashcl.Options{Dialect: "postgres", HCL: rt.HCL()})
	c.Assert(err, qt.IsNil)
	export, err := atlashclrender.RenderInspected(&sql, "public", atlashclrender.Options{Dialect: "postgres", HCL: rt.HCL()})
	c.Assert(err, qt.IsNil)
	readback, err := atlashcl.ParseWithOptions(t.Context(), export.Data, "read.hcl", atlashcl.Options{Dialect: "postgres", HCL: rt.HCL()})
	c.Assert(err, qt.IsNil, qt.Commentf("%s", export.Data))
	for _, class := range pgsettings.Classes() {
		want, found, err := schemaext.FacetAs[*pgsettings.Setting](sql.Tables[0].Facets, pgsettings.Kind(class))
		c.Assert(err, qt.IsNil)
		c.Assert(found, qt.IsTrue, qt.Commentf("SQL missing %s", class))
		for _, facets := range []schemaext.Facets{hcl.Tables[0].Facets, readback.Tables[0].Facets} {
			actual, found, err := schemaext.FacetAs[*pgsettings.Setting](facets, pgsettings.Kind(class))
			c.Assert(err, qt.IsNil)
			c.Assert(found, qt.IsTrue, qt.Commentf("HCL missing %s: %s", class, export.Data))
			c.Assert(actual, qt.DeepEquals, want)
		}
	}
	opts := config.DefaultCompareOptions()
	opts.Dialect = "postgres"
	diff, err := schemadiff.CompareWithOptions(t.Context(), &sql, &catalog.Database{}, opts, rt)
	c.Assert(err, qt.IsNil)
	ddl, err := planner.GenerateSchemaDiffSQLWithOptions(t.Context(), rt, diff, "postgres", planext.Options{Statements: planext.StatementStyleExact})
	c.Assert(err, qt.IsNil)
	c.Assert(ddl, qt.Contains, `USING "heap" WITH (autovacuum_enabled=false, fillfactor=70)`)
	c.Assert(ddl, qt.Contains, `ALTER TABLE "t" REPLICA IDENTITY FULL`)
}

func TestPostgresSettingsRefuseMalformed(t *testing.T) {
	c := qt.New(t)
	rt := builtintest.Runtime()
	for _, option := range []string{"fillfactor = 5 0", "fillfactor = 70,", "fillfactor = 90, fillfactor = 80", "fillfactor = 101"} {
		_, _, err := sqlschema.ReadWith(t.Context(), []byte("CREATE TABLE t(id integer) WITH ("+option+");"), "postgres", nil, sqlschema.Options{Owners: rt.SQL()})
		c.Assert(err, qt.IsNotNil, qt.Commentf("%s", option))
	}
	c.Assert((&pgsettings.Setting{Class: pgsettings.Access}).Validate(), qt.IsNotNil)
}

func TestPostgresSettingsPreserveExplicitReset(t *testing.T) {
	c := qt.New(t)
	rt := builtintest.Runtime()
	db, err := atlashcl.ParseWithOptions(t.Context(), []byte("table \"t\" {\n"+
		"  storage_params {}\n"+
		"  replica_identity = \"USING INDEX events_idx\"\n"+
		"  column \"id\" { type = integer }\n}"), "table.hcl", atlashcl.Options{Dialect: "postgres", HCL: rt.HCL()})
	c.Assert(err, qt.IsNil)
	facets := db.Tables[0].Facets
	storage, found, err := schemaext.FacetAs[*pgsettings.Setting](facets, pgsettings.Kind(pgsettings.Storage))
	c.Assert(err, qt.IsNil)
	c.Assert(found, qt.IsTrue)
	c.Assert(storage.Parameters, qt.HasLen, 0)
	replica, found, err := schemaext.FacetAs[*pgsettings.Setting](facets, pgsettings.Kind(pgsettings.Replica))
	c.Assert(err, qt.IsNil)
	c.Assert(found, qt.IsTrue)
	c.Assert(replica.Index, qt.Equals, "events_idx")
}

func TestPostgresSettingsReadOnlyAccess(t *testing.T) {
	c := qt.New(t)
	current := pgsettings.Setting{Class: pgsettings.Access, Value: "heap", ReadOnly: true}
	desired := pgsettings.Setting{Class: pgsettings.Access, Value: "heap"}
	c.Assert(current.Equal(&desired), qt.IsTrue)
	desired.Value = "custom"
	change := pgsettings.Change{Before: current, After: desired}
	c.Assert(change.Validate(), qt.ErrorMatches, "SET ACCESS METHOD requires PostgreSQL 15 or later")
}

func TestPostgresSettingsAlter(t *testing.T) {
	c := qt.New(t)
	rt := builtintest.Runtime()
	desired, _, err := sqlschema.ReadWith(t.Context(), []byte(declaration), "postgres", nil, sqlschema.Options{Owners: rt.SQL()})
	c.Assert(err, qt.IsNil)
	opts := config.DefaultCompareOptions()
	opts.Dialect = "postgres"
	original, _, err := sqlschema.ReadWith(t.Context(), []byte("CREATE TABLE t(id integer) USING other WITH(fillfactor=50,parallel_workers=2); ALTER TABLE t REPLICA IDENTITY NOTHING;"), "postgres", nil, sqlschema.Options{Owners: rt.SQL()})
	c.Assert(err, qt.IsNil)
	db, err := goschematodb.ToDBSchema(t.Context(), &original, "postgres", rt)
	c.Assert(err, qt.IsNil)
	diff, err := schemadiff.CompareWithOptions(t.Context(), &desired, db, opts, rt)
	c.Assert(err, qt.IsNil)
	ddl, err := planner.GenerateSchemaDiffSQLWithOptions(t.Context(), rt, diff, "postgres", planext.Options{Statements: planext.StatementStyleExact})
	c.Assert(err, qt.IsNil)
	for _, part := range []string{"SET (autovacuum_enabled=false, fillfactor=70)", "RESET (parallel_workers)", "REPLICA IDENTITY FULL", `SET ACCESS METHOD "heap"`} {
		c.Assert(ddl, qt.Contains, part)
	}
}
