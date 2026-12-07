package pgtypesource_test

import (
	"cmp"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/goschema"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/feature/pgtype"
	"ptah.run/internal/atlashcl"
	"ptah.run/internal/atlashclrender"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/convert/goschematogo"
	"ptah.run/internal/sqlschema"
)

func TestDomainCompositeSourcesKeepDefinitions(t *testing.T) {
	for _, test := range []struct {
		name, sql, schema, typeName string
		want                        schemaext.Value
	}{
		{name: "domain options", sql: `CREATE DOMAIN app.amount AS numeric(10,2) DEFAULT (round(4.5, 1)) NOT NULL CHECK (VALUE > 0); COMMENT ON DOMAIN app.amount IS 'positive amount';`, schema: "app", typeName: "amount",
			want: &pgtype.DesiredDomain{BaseType: "numeric(10,2)", DefaultExpr: "(round(4.5, 1))", NotNull: true, Check: "VALUE > 0", Comment: "positive amount"}},
		{name: "optional AS and null default", sql: `CREATE DOMAIN amount integer DEFAULT NULL; COMMENT ON DOMAIN amount IS 'old'; COMMENT ON DOMAIN public.amount IS NULL;`, typeName: "amount", want: &pgtype.DesiredDomain{BaseType: "integer", DefaultExpr: "NULL"}},
		{name: "case expression", sql: `CREATE DOMAIN flag boolean DEFAULT CASE WHEN 1 IS NOT NULL THEN TRUE ELSE FALSE END NOT NULL;`, typeName: "flag", want: &pgtype.DesiredDomain{BaseType: "boolean", DefaultExpr: "CASE WHEN 1 IS NOT NULL THEN TRUE ELSE FALSE END", NotNull: true}},
		{name: "nullable default", sql: `CREATE DOMAIN d integer DEFAULT 7 NULL;`, typeName: "d", want: &pgtype.DesiredDomain{BaseType: "integer", DefaultExpr: "7"}},
		{name: "null operand", sql: `CREATE DOMAIN d integer DEFAULT 7 + NULL NULL;`, typeName: "d", want: &pgtype.DesiredDomain{BaseType: "integer", DefaultExpr: "7 + NULL"}},
		{name: "null predicate", sql: `CREATE DOMAIN d boolean DEFAULT 1 IS NOT NULL NULL;`, typeName: "d", want: &pgtype.DesiredDomain{BaseType: "boolean", DefaultExpr: "1 IS NOT NULL"}},
		{name: "quoted collation identifier", sql: `CREATE TYPE t AS (value "COLLATE");`, typeName: "t", want: &pgtype.DesiredComposite{Attributes: []pgtype.Attribute{{Name: "value", Type: `"COLLATE"`}}}},
		{name: "composite quoted fields", sql: `CREATE TYPE " App "." Record " AS ("x,y:z" numeric(10,2), " spaced " timestamp with time zone, vals "App"."Entry"[]); COMMENT ON TYPE " App "." Record " IS 'record';`, schema: " App ", typeName: " Record ",
			want: &pgtype.DesiredComposite{Attributes: []pgtype.Attribute{{Name: "x,y:z", Type: "numeric(10,2)"}, {Name: " spaced ", Type: "timestamp with time zone"}, {Name: "vals", Type: `"App"."Entry"[]`}}, Comment: "record"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			runtime := builtintest.Runtime()
			original, _, err := sqlschema.ReadWith(c.Context(), []byte(test.sql), "postgres", nil, sqlschema.Options{Owners: runtime.SQL()})
			c.Assert(err, qt.IsNil)
			objects := must.Must(original.FeatureObjects.All())
			c.Assert(objects, qt.HasLen, 1)
			ref := pgtype.Ref(test.want.Kind(), test.schema, test.typeName)
			c.Assert(objects[0].Ref, qt.DeepEquals, ref)
			c.Assert(objects[0].Value, qt.DeepEquals, test.want)
			files, err := goschematogo.Render(c.Context(), &original, goschematogo.Options{Annotations: runtime.Annotations(), SingleFile: true})
			c.Assert(err, qt.IsNil)
			c.Assert(files, qt.HasLen, 1)
			fromGo, err := goschema.ParseSource(runtime.Annotations(), files[0].Name, files[0].Data)
			c.Assert(err, qt.IsNil)
			hcl, err := atlashclrender.Render(&original, atlashclrender.Options{HCL: runtime.HCL()})
			c.Assert(err, qt.IsNil)
			fromHCL, err := atlashcl.ParseWithOptions(t.Context(), hcl.Data, "type.hcl", atlashcl.Options{HCL: runtime.HCL()})
			c.Assert(err, qt.IsNil)
			composer, ok := test.want.(schemaext.ComposableDeclaration)
			c.Assert(ok, qt.IsTrue)
			for _, read := range []*schemamodel.Database{&fromGo, fromHCL} {
				actual, found, err := read.FeatureObjects.Get(ref)
				c.Assert(err, qt.IsNil)
				c.Assert(found, qt.IsTrue)
				combined, err := composer.ComposeDeclaration(actual.Value)
				c.Assert(err, qt.IsNil)
				c.Assert(combined, qt.DeepEquals, test.want)
				c.Assert(read.FeatureCoverage.Lookup(test.want.Kind(), ref).State, qt.Equals, schemaext.Complete)
			}
		})
	}
}

func TestDomainSQLRefusesUnrepresentedClauses(t *testing.T) {
	for _, test := range []struct{ sql, want string }{
		{sql: `CREATE DOMAIN d text COLLATE "C";`, want: `.*unsupported domain clause "COLLATE".*`},
		{sql: `CREATE DOMAIN d integer CONSTRAINT nn NOT NULL;`, want: `.*domain d: the NOT NULL constraint name "nn" is not represented; only "d_not_null", the name the server assigns, is read.*`},
		{sql: `CREATE DOMAIN d integer CONSTRAINT c DEFAULT 1;`, want: `.*expected CHECK or NOT NULL after domain constraint name "c".*`},
		{sql: `CREATE DOMAIN d integer CONSTRAINT a CHECK (VALUE > 0) CONSTRAINT b CHECK (VALUE < 10);`, want: `.*declares CHECK more than once.*`},
		{sql: `CREATE DOMAIN d integer CHECK (VALUE > 0) CHECK (VALUE < 10);`, want: `.*declares CHECK more than once.*`},
		{sql: `CREATE DOMAIN d integer NOT NULL NULL;`, want: `.*declares NULL more than once.*`},
		{sql: `CREATE DOMAIN d numeric(4,2;`, want: `.*expected a complete domain type or default.*`},
		{sql: `CREATE TYPE t AS (value text COLLATE "C");`, want: `.*composite attribute "value": COLLATE is not represented.*`},
		{sql: `CREATE TYPE t AS (n numeric(4,2),);`, want: `.*expected a composite attribute after comma.*`},
	} {
		t.Run(test.sql, func(t *testing.T) {
			c := qt.New(t)
			got, _, err := sqlschema.ReadWith(c.Context(), []byte(test.sql), "postgres", nil, sqlschema.Options{Owners: builtintest.Runtime().SQL()})
			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(got, qt.DeepEquals, schemamodel.Database{})
		})
	}
}

// TestDomainSQLKeepsCheckName_HappyPath reads the forms pg_dump writes for a
// domain's constraints. A CHECK keeps a name the declaration gives; the name
// the server assigns, <domain>_check or <domain>_not_null, reads as none, so
// a dump compares equal to the unnamed declaration it came from.
func TestDomainSQLKeepsCheckName_HappyPath(t *testing.T) {
	for _, test := range []struct {
		name, sql, domain string
		want              *pgtype.DesiredDomain
	}{
		{name: "a named CHECK as pg_dump writes it", sql: "CREATE DOMAIN app.d AS integer\n\tCONSTRAINT positive CHECK ((VALUE > 0));",
			want: &pgtype.DesiredDomain{BaseType: "integer", Check: "(VALUE > 0)", CheckName: "positive"}},
		{name: "a quoted CHECK name", sql: `CREATE DOMAIN app.d AS integer CONSTRAINT "Positive" CHECK (VALUE > 0);`,
			want: &pgtype.DesiredDomain{BaseType: "integer", Check: "VALUE > 0", CheckName: "Positive"}},
		{name: "the CHECK name the server assigns", sql: `CREATE DOMAIN app.d AS integer CONSTRAINT d_check CHECK ((VALUE > 0));`,
			want: &pgtype.DesiredDomain{BaseType: "integer", Check: "(VALUE > 0)"}},
		{name: "the CHECK name the server assigns a long domain", domain: "a_domain_name_that_is_rather_long_and_goes_past_the_limit_x",
			sql:  `CREATE DOMAIN app.a_domain_name_that_is_rather_long_and_goes_past_the_limit_x AS integer CONSTRAINT a_domain_name_that_is_rather_long_and_goes_past_the_limit_check CHECK (VALUE > 0);`,
			want: &pgtype.DesiredDomain{BaseType: "integer", Check: "VALUE > 0"}},
		{name: "the NOT NULL name the server assigns", sql: `CREATE DOMAIN app.d AS integer CONSTRAINT d_not_null NOT NULL CONSTRAINT positive CHECK (VALUE > 0);`,
			want: &pgtype.DesiredDomain{BaseType: "integer", NotNull: true, Check: "VALUE > 0", CheckName: "positive"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got, _, err := sqlschema.ReadWith(c.Context(), []byte("CREATE SCHEMA app; "+test.sql), "postgres", nil,
				sqlschema.Options{Owners: builtintest.Runtime().SQL()})
			c.Assert(err, qt.IsNil)
			object, found, err := got.FeatureObjects.Get(pgtype.Ref(pgtype.DomainKind, "app", cmp.Or(test.domain, "d")))
			c.Assert(err, qt.IsNil)
			c.Assert(found, qt.IsTrue)
			c.Assert(object.Value, qt.DeepEquals, test.want)
		})
	}
}

// TestDomainCheckName_ServerNameIsLeftOut writes a domain whose CHECK carries
// the name the server gives an unnamed one, as a read of the catalog returns
// it, in the formats that cannot spell a CHECK name. Each writes the domain
// without the name, which the server gives again, rather than refuse it.
func TestDomainCheckName_ServerNameIsLeftOut(t *testing.T) {
	runtime := builtintest.Runtime()
	object := must.Must(pgtype.DesiredObject(pgtype.Ref(pgtype.DomainKind, "", "grade"),
		&pgtype.DesiredDomain{BaseType: "integer", Check: "(VALUE > 0)", CheckName: "grade_check"}))
	read := schemamodel.Database{FeatureObjects: must.Must(schemaext.NewObjects(object))}

	t.Run("HCL", func(t *testing.T) {
		c := qt.New(t)
		got, err := atlashclrender.Render(&read, atlashclrender.Options{HCL: runtime.HCL()})
		c.Assert(err, qt.IsNil)
		c.Assert(string(got.Data), qt.Contains, `domain "grade"`)
		c.Assert(string(got.Data), qt.Not(qt.Contains), "grade_check")
	})
	t.Run("Go annotations", func(t *testing.T) {
		c := qt.New(t)
		files, err := goschematogo.Render(c.Context(), &read, goschematogo.Options{Annotations: runtime.Annotations(), SingleFile: true})
		c.Assert(err, qt.IsNil)
		c.Assert(files, qt.HasLen, 1)
		c.Assert(string(files[0].Data), qt.Contains, `name="grade"`)
		c.Assert(string(files[0].Data), qt.Not(qt.Contains), "grade_check")
	})
}

// TestDomainCheckName_RoundTrip writes a domain whose CHECK carries a name the
// declaration gives to Go annotations and to HCL, and reads each back with the
// name. A format that dropped the name would read back a declaration that
// renames the constraint the database holds.
func TestDomainCheckName_RoundTrip(t *testing.T) {
	runtime := builtintest.Runtime()
	read, _, err := sqlschema.ReadWith(t.Context(), []byte(`CREATE DOMAIN d AS integer CONSTRAINT "Positive" CHECK (VALUE > 0);`), "postgres", nil,
		sqlschema.Options{Owners: runtime.SQL()})
	qt.New(t).Assert(err, qt.IsNil)
	ref := pgtype.Ref(pgtype.DomainKind, "", "d")
	want := &pgtype.DesiredDomain{BaseType: "integer", Check: "VALUE > 0", CheckName: "Positive"}

	t.Run("HCL", func(t *testing.T) {
		c := qt.New(t)
		hcl, err := atlashclrender.Render(&read, atlashclrender.Options{HCL: runtime.HCL()})
		c.Assert(err, qt.IsNil)
		c.Assert(string(hcl.Data), qt.Contains, `check_name = "Positive"`)
		fromHCL, err := atlashcl.ParseWithOptions(t.Context(), hcl.Data, "type.hcl", atlashcl.Options{HCL: runtime.HCL()})
		c.Assert(err, qt.IsNil)
		object, found, err := fromHCL.FeatureObjects.Get(ref)
		c.Assert(err, qt.IsNil)
		c.Assert(found, qt.IsTrue)
		c.Assert(object.Value, qt.DeepEquals, want)
	})
	t.Run("Go annotations", func(t *testing.T) {
		c := qt.New(t)
		files, err := goschematogo.Render(c.Context(), &read, goschematogo.Options{Annotations: runtime.Annotations(), SingleFile: true})
		c.Assert(err, qt.IsNil)
		c.Assert(files, qt.HasLen, 1)
		c.Assert(string(files[0].Data), qt.Contains, `check_name="Positive"`)
		fromGo, err := goschema.ParseSource(runtime.Annotations(), files[0].Name, files[0].Data)
		c.Assert(err, qt.IsNil)
		object, found, err := fromGo.FeatureObjects.Get(ref)
		c.Assert(err, qt.IsNil)
		c.Assert(found, qt.IsTrue)
		combined, err := want.Copy().ComposeDeclaration(object.Value)
		c.Assert(err, qt.IsNil)
		c.Assert(combined, qt.DeepEquals, want)
	})
}

// TestDomainCheckName_ServerNameReadsAsNone reads <domain>_check, the name the
// server gives an unnamed CHECK, from each format that spells a CHECK name. It
// reads as no name, as a SQL file's does, so a file that states it compares
// equal to the declaration that leaves it out.
func TestDomainCheckName_ServerNameReadsAsNone(t *testing.T) {
	runtime := builtintest.Runtime()
	ref := pgtype.Ref(pgtype.DomainKind, "", "grade")
	want := &pgtype.DesiredDomain{BaseType: "integer", Check: "VALUE > 0"}

	t.Run("HCL", func(t *testing.T) {
		c := qt.New(t)
		read, err := atlashcl.ParseWithOptions(t.Context(), []byte("domain \"grade\" {\n  type = integer\n  check = \"VALUE > 0\"\n  check_name = \"grade_check\"\n}\n"),
			"type.hcl", atlashcl.Options{HCL: runtime.HCL()})
		c.Assert(err, qt.IsNil)
		object, found, err := read.FeatureObjects.Get(ref)
		c.Assert(err, qt.IsNil)
		c.Assert(found, qt.IsTrue)
		c.Assert(object.Value, qt.DeepEquals, want)
	})
	t.Run("Go annotations", func(t *testing.T) {
		c := qt.New(t)
		read, err := goschema.ParseSource(runtime.Annotations(), "fixture.go",
			"package fixture\n\n//ptah:schema:domain name=\"grade\" type=\"integer\" check=\"VALUE > 0\" check_name=\"grade_check\"\ntype Grade struct{}\n")
		c.Assert(err, qt.IsNil)
		object, found, err := read.FeatureObjects.Get(ref)
		c.Assert(err, qt.IsNil)
		c.Assert(found, qt.IsTrue)
		domain, ok := object.Value.(*pgtype.DesiredDomain)
		c.Assert(ok, qt.IsTrue)
		c.Assert(domain.CheckName, qt.Equals, "")
		c.Assert(domain.Check, qt.Equals, want.Check)
	})
}

// TestDomainCheckName_FailurePath pins that a CHECK name without a CHECK is
// refused in each format that spells one, rather than read as a declaration
// that names a constraint it does not declare.
func TestDomainCheckName_FailurePath(t *testing.T) {
	runtime := builtintest.Runtime()

	t.Run("HCL", func(t *testing.T) {
		c := qt.New(t)
		read, err := atlashcl.ParseWithOptions(t.Context(), []byte("domain \"d\" {\n  type = integer\n  check_name = \"positive\"\n}\n"),
			"type.hcl", atlashcl.Options{HCL: runtime.HCL()})
		c.Assert(err, qt.ErrorIs, schemaext.ErrInvalidValue)
		c.Assert(err, qt.ErrorMatches, `(?s).*a domain CHECK name requires a CHECK.*`)
		c.Assert(read, qt.IsNil)
	})
	t.Run("Go annotations", func(t *testing.T) {
		c := qt.New(t)
		read, err := goschema.ParseSource(runtime.Annotations(), "fixture.go",
			"package fixture\n\n//ptah:schema:domain name=\"d\" type=\"integer\" check_name=\"positive\"\ntype D struct{}\n")
		c.Assert(err, qt.ErrorIs, schemaext.ErrInvalidValue)
		c.Assert(err, qt.ErrorMatches, `(?s).*a domain CHECK name requires a CHECK on //ptah:schema:domain at D.*`)
		c.Assert(read.FeatureObjects.Refs(), qt.HasLen, 0)
	})
}
