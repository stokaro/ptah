package pgtypesource_test

import (
	"cmp"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/goschema"
	"ptah.run/core/objectidentity"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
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
		{name: "array domain", sql: "CREATE DOMAIN d AS text ARRAY;", typeName: "d", want: &pgtype.DesiredDomain{BaseType: "text[]"}},
		{name: "array attribute", sql: "CREATE TYPE ct AS (x integer array[4]);", typeName: "ct", want: &pgtype.DesiredComposite{Attributes: []pgtype.Attribute{{Name: "x", Type: "integer[4]"}}}},
		{name: "domain options", sql: `CREATE DOMAIN app.amount AS numeric(10,2) DEFAULT (round(4.5, 1)) NOT NULL CHECK (VALUE > 0); COMMENT ON DOMAIN app.amount IS 'positive amount';`, schema: "app", typeName: "amount",
			want: &pgtype.DesiredDomain{BaseType: "numeric(10,2)", DefaultExpr: "(round(4.5, 1))", NotNull: true, Checks: []pgtype.DomainCheck{{Expression: "VALUE > 0"}}, Comment: "positive amount"}},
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
		{sql: `CREATE DOMAIN d text COLLATE "C" COLLATE "de";`, want: `.*declares COLLATE more than once.*`},
		{sql: `CREATE DOMAIN d text COLLATE a.b.c;`, want: `.*names 3 parts, and a collation is a name or a schema and a name.*`},
		{sql: `CREATE DOMAIN d text NOT NULL USING x;`, want: `.*unsupported domain clause "USING".*`},
		{sql: `CREATE DOMAIN d integer CONSTRAINT nn NOT NULL;`, want: `.*domain d: the NOT NULL constraint name "nn" is not represented; only "d_not_null", the name the server assigns, is read.*`},
		{sql: `CREATE DOMAIN d integer CONSTRAINT c DEFAULT 1;`, want: `.*expected CHECK or NOT NULL after domain constraint name "c".*`},
		{sql: `CREATE DOMAIN d integer CONSTRAINT a CHECK (VALUE > 0) CONSTRAINT a CHECK (VALUE < 10);`, want: `.*two CHECK constraints of a domain are named "a".*`},
		{sql: `CREATE DOMAIN d integer NOT NULL NULL;`, want: `.*declares NULL more than once.*`},
		{sql: `CREATE DOMAIN d numeric(4,2;`, want: `.*expected a complete domain type or default.*`},
		{sql: `CREATE TYPE t AS (value text COLLATE);`, want: `.*expected collation.*`},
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
			want: &pgtype.DesiredDomain{BaseType: "integer", Checks: []pgtype.DomainCheck{{Name: "positive", Expression: "(VALUE > 0)"}}}},
		{name: "a quoted CHECK name", sql: `CREATE DOMAIN app.d AS integer CONSTRAINT "Positive" CHECK (VALUE > 0);`,
			want: &pgtype.DesiredDomain{BaseType: "integer", Checks: []pgtype.DomainCheck{{Name: "Positive", Expression: "VALUE > 0"}}}},
		{name: "the CHECK name the server assigns", sql: `CREATE DOMAIN app.d AS integer CONSTRAINT d_check CHECK ((VALUE > 0));`,
			want: &pgtype.DesiredDomain{BaseType: "integer", Checks: []pgtype.DomainCheck{{Expression: "(VALUE > 0)"}}}},
		{name: "the CHECK name the server assigns a long domain", domain: "a_domain_name_that_is_rather_long_and_goes_past_the_limit_x",
			sql:  `CREATE DOMAIN app.a_domain_name_that_is_rather_long_and_goes_past_the_limit_x AS integer CONSTRAINT a_domain_name_that_is_rather_long_and_goes_past_the_limit_check CHECK (VALUE > 0);`,
			want: &pgtype.DesiredDomain{BaseType: "integer", Checks: []pgtype.DomainCheck{{Expression: "VALUE > 0"}}}},
		{name: "the NOT NULL name the server assigns", sql: `CREATE DOMAIN app.d AS integer CONSTRAINT d_not_null NOT NULL CONSTRAINT positive CHECK (VALUE > 0);`,
			want: &pgtype.DesiredDomain{BaseType: "integer", NotNull: true, Checks: []pgtype.DomainCheck{{Name: "positive", Expression: "VALUE > 0"}}}},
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
		&pgtype.DesiredDomain{BaseType: "integer", Checks: []pgtype.DomainCheck{{Name: "grade_check", Expression: "(VALUE > 0)"}}}))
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
	want := &pgtype.DesiredDomain{BaseType: "integer", Checks: []pgtype.DomainCheck{{Name: "Positive", Expression: "VALUE > 0"}}}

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

// TestUserTypeClauses_RoundTrip reads a type with clauses that change what it
// accepts or how it sorts, writes it in each format and reads it back. A format
// that drops one describes another type.
func TestUserTypeClauses_RoundTrip(t *testing.T) {
	runtime := builtintest.Runtime()
	check := func(name, expression string) pgtype.DomainCheck {
		return pgtype.DomainCheck{Name: name, Expression: expression}
	}
	tests := []struct {
		name string
		sql  string
		ref  objectidentity.ID
		want schemaext.Value
		// back is what HCL and Go read, where a format that labels every CHECK
		// gives an unnamed one the name the server would.
		back schemaext.Value
	}{
		{name: "a domain with two named checks", ref: pgtype.Ref(pgtype.DomainKind, "", "em"),
			sql: `CREATE DOMAIN em AS varchar(100) COLLATE "C" DEFAULT lower('X') NOT NULL CONSTRAINT has_at CHECK (value LIKE '%@%, (x') CONSTRAINT "Len" CHECK (length(value) < 50);`,
			want: &pgtype.DesiredDomain{BaseType: "varchar(100)", Collate: "C", NotNull: true, DefaultExpr: "lower('X')",
				Checks: []pgtype.DomainCheck{check("has_at", "value LIKE '%@%, (x'"), check("Len", "length(value) < 50")}}},
		{name: "a domain with unnamed checks", ref: pgtype.Ref(pgtype.DomainKind, "", "em"),
			sql: `CREATE DOMAIN em AS text CHECK (value <> 'a') CONSTRAINT em_check1 CHECK (value <> 'b') CHECK (value <> 'c');`,
			want: &pgtype.DesiredDomain{BaseType: "text", Checks: []pgtype.DomainCheck{check("", "value <> 'a'"), check("em_check1", "value <> 'b'"),
				check("", "value <> 'c'")}},
			back: &pgtype.DesiredDomain{BaseType: "text", Checks: []pgtype.DomainCheck{check("", "value <> 'a'"), check("em_check1", "value <> 'b'"),
				check("em_check2", "value <> 'c'")}}},
		{name: "a domain with a collation of a schema", ref: pgtype.Ref(pgtype.DomainKind, "", "em"),
			sql:  `CREATE DOMAIN em AS text COLLATE App."Mixed";`,
			want: &pgtype.DesiredDomain{BaseType: "text", Collate: `"app"."Mixed"`}},
		{name: "a composite type with collations", ref: pgtype.Ref(pgtype.CompositeKind, "", "addr"),
			sql: `CREATE TYPE addr AS (street text COLLATE "C", "Zip" varchar(5) COLLATE app.de, n numeric(4,2));`,
			want: &pgtype.DesiredComposite{Attributes: []pgtype.Attribute{{Name: "street", Type: "text", Collate: "C"},
				{Name: "Zip", Type: "varchar(5)", Collate: `"app"."de"`}, {Name: "n", Type: "numeric(4,2)"}}}},
		{name: "a range type with a multirange name", ref: pgtype.Ref(pgtype.RangeKind, "", "fr"),
			sql:  `CREATE TYPE fr AS RANGE (subtype = float8, subtype_diff = float8mi, multirange_type_name = "Many");`,
			want: &pgtype.DesiredRange{Subtype: "float8", SubtypeDiff: "float8mi", MultirangeTypeName: `"Many"`}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			readSQL := func(text string) *schemamodel.Database {
				read, _, err := sqlschema.ReadWith(t.Context(), []byte(text), "postgres", nil, sqlschema.Options{Owners: runtime.SQL()})
				c.Assert(err, qt.IsNil, qt.Commentf("%s", text))
				return &read
			}
			valueOf := func(read *schemamodel.Database) schemaext.Value {
				object, found := must.Must2(read.FeatureObjects.Get(test.ref))
				c.Assert(found, qt.IsTrue)
				return object.Value
			}

			read := readSQL(test.sql)
			c.Assert(valueOf(read), qt.DeepEquals, test.want)

			rendered := strings.Join(must.Must(builtin.GetOrderedCreateStatements(read, "postgres")), "\n")
			c.Assert(valueOf(readSQL(rendered)), qt.DeepEquals, test.want)
			hcl := must.Must(atlashclrender.Render(read, atlashclrender.Options{HCL: runtime.HCL()}))
			fromHCL, err := atlashcl.ParseWithOptions(t.Context(), hcl.Data, "type.hcl", atlashcl.Options{HCL: runtime.HCL()})
			c.Assert(err, qt.IsNil, qt.Commentf("%s", hcl.Data))
			c.Assert(valueOf(fromHCL), qt.DeepEquals, cmp.Or(test.back, test.want))
			files := must.Must(goschematogo.Render(t.Context(), read, goschematogo.Options{Annotations: runtime.Annotations(), SingleFile: true}))
			fromGo, err := goschema.ParseSource(runtime.Annotations(), files[0].Name, files[0].Data)
			c.Assert(err, qt.IsNil, qt.Commentf("%s", files[0].Data))
			composed, err := cmp.Or(test.back, test.want).(schemaext.ComposableDeclaration).ComposeDeclaration(valueOf(&fromGo))
			c.Assert(err, qt.IsNil, qt.Commentf("%s", files[0].Data))
			c.Assert(composed, qt.DeepEquals, cmp.Or(test.back, test.want))
		})
	}
}

// TestDomainCheckName_ServerNameReadsAsNone reads <domain>_check, the name the
// server gives an unnamed CHECK, from each format that spells a CHECK name. It
// reads as no name, as a SQL file's does, so a file that states it compares
// equal to the declaration that leaves it out.
func TestDomainCheckName_ServerNameReadsAsNone(t *testing.T) {
	runtime := builtintest.Runtime()
	ref := pgtype.Ref(pgtype.DomainKind, "", "grade")
	want := &pgtype.DesiredDomain{BaseType: "integer", Checks: []pgtype.DomainCheck{{Expression: "VALUE > 0"}}}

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
		c.Assert(domain.Checks, qt.DeepEquals, want.Checks)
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
		c.Assert(err, qt.ErrorMatches, `(?s).*a domain CHECK has an expression.*`)
		c.Assert(read, qt.IsNil)
	})
	t.Run("Go annotations", func(t *testing.T) {
		c := qt.New(t)
		read, err := goschema.ParseSource(runtime.Annotations(), "fixture.go",
			"package fixture\n\n//ptah:schema:domain name=\"d\" type=\"integer\" check_name=\"positive\"\ntype D struct{}\n")
		c.Assert(err, qt.ErrorIs, schemaext.ErrInvalidValue)
		c.Assert(err, qt.ErrorMatches, `(?s).*a domain CHECK has an expression on //ptah:schema:domain at D.*`)
		c.Assert(read.FeatureObjects.Refs(), qt.HasLen, 0)
	})
}
