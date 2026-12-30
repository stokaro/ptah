package pgobjectsprovider_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/annotation"
	"ptah.run/core/goschema"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/atlashcl"
	"ptah.run/internal/atlashclrender"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/convert/goschematogo"
	"ptah.run/internal/pgobjects"
	"ptah.run/internal/sqlschema"
)

func TestPostgresCollationSourceRoundTrip(t *testing.T) {
	for _, tc := range []struct{ name, sql string }{
		{"range", `CREATE SCHEMA app;
 CREATE COLLATION app." Custom " (provider=libc,locale='C');
 CREATE TYPE app.span AS RANGE(SUBTYPE=text,COLLATION=app." Custom ");`},
		{"ICU", `CREATE COLLATION ci (provider=icu, locale='und-u-ks-level2', deterministic=false, rules='&a=b');`},
		{"quoted schema", `CREATE SCHEMA "app.ns"; CREATE COLLATION "app.ns"."Case" (provider=libc, lc_collate='C', lc_ctype='POSIX');`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			runtime := builtintest.Runtime()
			db, _, err := sqlschema.ReadWith(c.Context(), []byte(tc.sql), "postgres", nil, sqlschema.Options{Owners: runtime.SQL()})
			c.Assert(err, qt.IsNil)
			opts := goschematogo.Options{Annotations: runtime.Annotations(), SingleFile: true}
			files, err := goschematogo.Render(c.Context(), &db, opts)
			c.Assert(err, qt.IsNil)
			c.Assert(files, qt.HasLen, 1)
			c.Assert(string(files[0].Data), qt.Contains, "//ptah:schema:collation")
			parsed, err := goschema.ParseSource(runtime.Annotations(), files[0].Name, files[0].Data)
			c.Assert(err, qt.IsNil, qt.Commentf("%s", files[0].Data))
			again, err := goschematogo.Render(c.Context(), &parsed, opts)
			c.Assert(err, qt.IsNil)
			c.Assert(again, qt.DeepEquals, files)
			hcl, err := atlashclrender.Render(&db, atlashclrender.Options{HCL: runtime.HCL(), Dialect: "postgres"})
			c.Assert(err, qt.IsNil)
			fromHCL, err := atlashcl.ParseWithOptions(c.Context(), hcl.Data, "schema.hcl", atlashcl.Options{HCL: runtime.HCL(), Dialect: "postgres"})
			c.Assert(err, qt.IsNil, qt.Commentf("%s", hcl.Data))
			want := singleCollation(c, &db)
			c.Assert(singleCollation(c, &parsed), qt.DeepEquals, want)
			c.Assert(singleCollation(c, fromHCL), qt.DeepEquals, want)
		})
	}
}

func singleCollation(c *qt.C, db *schemamodel.Database) *pgobjects.Definition {
	c.Helper()
	objects, err := db.FeatureObjects.All()
	c.Assert(err, qt.IsNil)
	var defs []*pgobjects.Definition
	for _, o := range objects {
		if d, ok := o.Value.(*pgobjects.Definition); ok && d.Class == pgobjects.Collation {
			defs = append(defs, d)
		}
	}
	c.Assert(defs, qt.HasLen, 1)
	return defs[0]
}

func TestPostgresGoAnnotationsRefuseUnsupportedDatabaseObjects(t *testing.T) {
	c := qt.New(t)
	runtime := builtintest.Runtime()
	db, _, err := sqlschema.ReadWith(c.Context(), []byte(`CREATE COLLATION ci (locale='C'); CREATE CAST (paint AS text) WITH INOUT;`), "postgres", nil, sqlschema.Options{Owners: runtime.SQL()})
	c.Assert(err, qt.IsNil)
	_, err = goschematogo.Render(c.Context(), &db, goschematogo.Options{Annotations: runtime.Annotations(), SingleFile: true})
	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	c.Assert(err.Error(), qt.Contains, "cast")
}

func TestPostgresCollationAnnotationScopeAndRetention(t *testing.T) {
	c := qt.New(t)
	owners := builtintest.Runtime().Annotations()
	const src = `package model
//ptah:schema:collation name="ci" schema="app" locale="C" dialects="postgres"
type Collation struct{}
`
	parsed, err := goschema.ParseSource(owners, "schema.go", []byte(src))
	c.Assert(err, qt.IsNil)
	files, err := goschematogo.Render(c.Context(), &parsed, goschematogo.Options{Annotations: owners, SingleFile: true})
	c.Assert(err, qt.IsNil)
	c.Assert(files, qt.HasLen, 1)
	c.Assert(string(files[0].Data), qt.Contains, `dialects="postgres"`)
	declaration := func(locale string, targets ...string) annotation.Declaration {
		return annotation.Declaration{Directive: "ptah:schema:collation", Attributes: map[string]string{"name": "ci", "schema": "app", "locale": locale}, Targets: targets}
	}
	got, err := owners.Retained(c.Context(), annotation.RetentionRequest{
		Objects: parsed.FeatureObjects, Declarations: []annotation.Declaration{declaration("C", "postgres"), declaration("POSIX", "postgres"), declaration("C")},
	})
	c.Assert(err, qt.IsNil)
	c.Assert(got, qt.DeepEquals, []bool{true, false, false})
}

func TestPostgresCollationAnnotationInvalid(t *testing.T) {
	owners := builtintest.Runtime().Annotations()
	for _, attrs := range []string{
		`provider="icu"`,
		`locale="C" provider="unknown"`,
		`locale="C" deterministic="maybe"`,
		`locale="C" dialects="mysql"`,
		`locale="C" version="1"`,
	} {
		t.Run(attrs, func(t *testing.T) {
			c := qt.New(t)
			src := "package model\n//ptah:schema:collation name=\"ci\" " + attrs + "\ntype Collation struct{}\n"
			_, err := goschema.ParseSource(owners, "schema.go", []byte(src))
			c.Assert(err, qt.IsNotNil)
		})
	}
}
