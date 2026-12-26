package pgtype_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/objectidentity"
	"ptah.run/core/schemaext"
	"ptah.run/feature/pgtype"
)

// TestRef_HappyPath pins the identity of a type: its schema and name under
// PostgreSQL's rules, a schema left to the default recorded as defaulted, and
// the spelling a statement writes, which is the schema the source wrote.
func TestRef_HappyPath(t *testing.T) {
	tests := []struct {
		name      string
		kind      schemaext.Kind
		schema    string
		typeName  string
		qualified string
		label     string
	}{
		{name: "a domain in a schema", kind: pgtype.DomainKind, schema: "app", typeName: "qty", qualified: "app.qty", label: "domain"},
		{name: "a composite type in the default schema", kind: pgtype.CompositeKind, typeName: "addr", qualified: "addr", label: "composite type"},
		{name: "a range type with a dot in its name", kind: pgtype.RangeKind, schema: "app", typeName: "a.b", qualified: `app."a.b"`,
			label: "range type"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			ref := pgtype.Ref(test.kind, test.schema, test.typeName)

			c.Assert(pgtype.ValidateRef(ref), qt.IsNil)
			c.Assert(pgtype.QualifiedName(ref), qt.Equals, test.qualified)
			c.Assert(pgtype.Label(ref), qt.Equals, test.label)
			c.Assert(pgtype.TargetOf(ref).Subject(), qt.DeepEquals, ref)
		})
	}
}

// TestRef_DefaultedSchema pins that an identity built without a schema
// names the connection's default, so it pairs with one that spells it, and
// still renders without it.
func TestRef_DefaultedSchema(t *testing.T) {
	c := qt.New(t)

	defaulted, spelled := pgtype.Ref(pgtype.DomainKind, "", "qty"), pgtype.Ref(pgtype.DomainKind, "public", "qty")

	c.Assert(defaulted.Key(), qt.Equals, spelled.Key())
	c.Assert(pgtype.AuthoredSchema(defaulted), qt.Equals, "")
	c.Assert(pgtype.AuthoredSchema(spelled), qt.Equals, "public")
}

func TestValidateRef_FailurePath(t *testing.T) {
	tests := []struct {
		name string
		ref  objectidentity.ID
		want string
	}{
		{name: "a kind of another owner", ref: objectidentity.ID{Kind: "ptah.run/pgextension/extension", Name: objectidentity.Part{Source: "x", Normalized: "x"}},
			want: `.*"ptah.run/pgextension/extension" is not a PostgreSQL user type kind`},
		{name: "a type on a table", ref: func() objectidentity.ID {
			ref := pgtype.Ref(pgtype.DomainKind, "app", "qty")
			ref.Parent = objectidentity.Part{Source: "t", Normalized: "t"}
			return ref
		}(), want: `.*a domain requires a schema-scoped identity with a name`},
		{name: "a type without a name", ref: pgtype.Ref(pgtype.RangeKind, "app", ""),
			want: `.*a range type requires a schema-scoped identity with a name`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := pgtype.ValidateRef(test.ref)

			c.Assert(err, qt.ErrorIs, schemaext.ErrInvalidValue)
			c.Assert(err, qt.ErrorMatches, test.want)
		})
	}
}

// TestObjects_DefineTheirTypes pins what a host reads off the owner's
// objects: each type under its common kind, naming the types its definition
// names.
func TestObjects_DefineTheirTypes(t *testing.T) {
	c := qt.New(t)
	domain := must.Must(pgtype.DesiredObject(pgtype.Ref(pgtype.DomainKind, "app", "qty"), &pgtype.DesiredDomain{BaseType: "integer"}))
	composite := must.Must(pgtype.ObservedObject(pgtype.Ref(pgtype.CompositeKind, "app", "addr"),
		&pgtype.ObservedComposite{Attributes: []pgtype.Attribute{{Name: "a", Type: "qty"}, {Name: "b", Type: "text"}}}))
	rangeType := must.Must(pgtype.DesiredObject(pgtype.Ref(pgtype.RangeKind, "", "fr"), &pgtype.DesiredRange{Subtype: "float8"}))

	defined := schemaext.DefinedTypes(must.Must(schemaext.NewObjects(domain, composite, rangeType)))

	subject := func(kind objectidentity.Kind, ref objectidentity.ID) objectidentity.ID {
		ref.Kind = kind
		return ref
	}
	c.Assert(defined, qt.DeepEquals, []schemaext.DefinedType{
		{ID: subject(objectidentity.KindComposite, composite.Ref), References: []string{"qty", "text"}},
		{ID: subject(objectidentity.KindDomain, domain.Ref), References: []string{"integer"}},
		{ID: subject(objectidentity.KindRange, rangeType.Ref), References: []string{"float8"}},
	})
}

func TestObject_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		build   func() (schemaext.Object, error)
		wantErr string
	}{
		{name: "an observation as a declaration", build: func() (schemaext.Object, error) {
			return pgtype.DesiredObject(pgtype.Ref(pgtype.DomainKind, "", "qty"), &pgtype.ObservedDomain{BaseType: "int"})
		}, wantErr: `.*expected the desired representation, got the observed one`},
		{name: "a declaration under another kind's identity", build: func() (schemaext.Object, error) {
			return pgtype.DesiredObject(pgtype.Ref(pgtype.RangeKind, "", "qty"), &pgtype.DesiredDomain{BaseType: "int"})
		}, wantErr: `.*a domain object is identified as a domain, not "ptah.run/pgtype/range"`},
		{name: "an invalid declaration", build: func() (schemaext.Object, error) {
			return pgtype.DesiredObject(pgtype.Ref(pgtype.CompositeKind, "", "addr"), &pgtype.DesiredComposite{})
		}, wantErr: `.*a composite type requires at least one attribute`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			object, err := test.build()

			c.Assert(err, qt.ErrorIs, schemaext.ErrInvalidValue)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(object, qt.DeepEquals, schemaext.Object{})
		})
	}
}

// TestRepresentations_RoundTrip pins the two conversions: an observation's
// declaration keeps it as it is, and a declaration predicts the observation
// of what it writes. A domain's stored default reads back as a literal where
// the server quoted it and as an expression otherwise.
func TestRepresentations_RoundTrip(t *testing.T) {
	c := qt.New(t)

	expression := (&pgtype.ObservedDomain{BaseType: "timestamptz", Default: "now()", Collate: "C"}).Desired()
	literal := (&pgtype.ObservedDomain{BaseType: "text", Default: "'x'", Comment: "label"}).Desired()
	predicted := (&pgtype.DesiredDomain{BaseType: "text", Default: "x", DefaultExpr: "upper('x')", Checks: []pgtype.DomainCheck{{Expression: "VALUE <> ''"}}}).Observed()
	rangeType := (&pgtype.ObservedRange{Subtype: "int4", Collation: "C", MultirangeTypeName: "many"}).Desired().Observed()
	composite := (&pgtype.ObservedComposite{Attributes: []pgtype.Attribute{{Name: "a", Type: "int"}}}).Desired().Observed()

	c.Assert(expression, qt.DeepEquals, &pgtype.DesiredDomain{BaseType: "timestamptz", DefaultExpr: "now()", Collate: "C"})
	c.Assert(literal, qt.DeepEquals, &pgtype.DesiredDomain{BaseType: "text", Default: "'x'", Comment: "label"})
	c.Assert(predicted, qt.DeepEquals, &pgtype.ObservedDomain{BaseType: "text", Default: "upper('x')", Check: "VALUE <> ''"})
	c.Assert(rangeType, qt.DeepEquals, &pgtype.ObservedRange{Subtype: "int4", Collation: "C", MultirangeTypeName: "many"})
	c.Assert(composite, qt.DeepEquals, &pgtype.ObservedComposite{Attributes: []pgtype.Attribute{{Name: "a", Type: "int"}}})
}

// TestObservedDomain_DesiredKeepsTheCheckName pins that the declaration a
// read converts back to names each CHECK as the catalog does, so a down
// migration that creates the domain again keeps the names. A read that could not
// enumerate them leaves one that enforces them all, without a name.
func TestObservedDomain_DesiredKeepsTheCheckName(t *testing.T) {
	for _, test := range []struct {
		name     string
		observed *pgtype.ObservedDomain
		want     []pgtype.DomainCheck
	}{
		{name: "one named CHECK", observed: &pgtype.ObservedDomain{BaseType: "integer", Check: "(VALUE > 0)",
			Checks: []pgtype.DomainCheck{{Name: "positive", Expression: "(VALUE > 0)"}}}, want: []pgtype.DomainCheck{{Name: "positive", Expression: "(VALUE > 0)"}}},
		{name: "the name the server gives", observed: &pgtype.ObservedDomain{BaseType: "integer", Check: "(VALUE > 0)",
			Checks: []pgtype.DomainCheck{{Name: "grade_check", Expression: "(VALUE > 0)"}}}, want: []pgtype.DomainCheck{{Name: "grade_check", Expression: "(VALUE > 0)"}}},
		{name: "two CHECKs", observed: &pgtype.ObservedDomain{BaseType: "integer", Check: "(VALUE > 0) AND (VALUE < 9)",
			Checks: []pgtype.DomainCheck{{Name: "low", Expression: "(VALUE > 0)"}, {Name: "high", Expression: "(VALUE < 9)"}}},
			want: []pgtype.DomainCheck{{Name: "low", Expression: "(VALUE > 0)"}, {Name: "high", Expression: "(VALUE < 9)"}}},
		{name: "CHECKs not enumerated", observed: &pgtype.ObservedDomain{BaseType: "integer", Check: "(VALUE > 0)"},
			want: []pgtype.DomainCheck{{Expression: "(VALUE > 0)"}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got := test.observed.Desired()
			c.Assert(got.Checks, qt.DeepEquals, test.want)
			c.Assert(pgtype.ValidateDesiredDomain(got), qt.IsNil)
		})
	}
}

// TestDesiredDomain_PredictsTheServersSpelling pins that a declaration a
// server spelled predicts the observation in that spelling, which is what the
// catalog reports: a declaration compared with its own prediction then agrees,
// where the written CHECK against the server's spelling would plan an ALTER
// DOMAIN on every run. A part the declaration states and the server did not
// spell keeps the declared text.
func TestDesiredDomain_PredictsTheServersSpelling(t *testing.T) {
	tests := []struct {
		name     string
		declared *pgtype.DesiredDomain
		want     *pgtype.ObservedDomain
	}{
		{name: "both spelled", declared: &pgtype.DesiredDomain{BaseType: "text", DefaultExpr: "lower('X')", Checks: []pgtype.DomainCheck{{Expression: "VALUE <> ''"}},
			Normalized: &pgtype.NormalizedDomain{Checks: []pgtype.NormalizedExpression{{SQL: "(VALUE <> ''::text)"}}, Default: pgtype.NormalizedExpression{SQL: "lower('X'::text)"}}},
			want: &pgtype.ObservedDomain{BaseType: "text", Default: "lower('X'::text)", Check: "(VALUE <> ''::text)"}},
		{name: "a literal default spelled", declared: &pgtype.DesiredDomain{BaseType: "integer", Default: "7",
			Normalized: &pgtype.NormalizedDomain{Default: pgtype.NormalizedExpression{SQL: "7"}}},
			want: &pgtype.ObservedDomain{BaseType: "integer", Default: "7"}},
		{name: "a CHECK the server did not spell", declared: &pgtype.DesiredDomain{BaseType: "text", Checks: []pgtype.DomainCheck{{Expression: "VALUE <> ''"}},
			Normalized: &pgtype.NormalizedDomain{Checks: []pgtype.NormalizedExpression{{Refused: "no such function"}}}},
			want: &pgtype.ObservedDomain{BaseType: "text", Check: "VALUE <> ''"}},
		{name: "several CHECK constraints, each named", declared: &pgtype.DesiredDomain{BaseType: "text", Collate: "C",
			Checks: []pgtype.DomainCheck{{Name: "a", Expression: "VALUE <> ''"}, {Name: "b", Expression: "VALUE <> 'x'"}}},
			want: &pgtype.ObservedDomain{BaseType: "text", Collate: "C", Check: "(VALUE <> '') AND (VALUE <> 'x')",
				Checks: []pgtype.DomainCheck{{Name: "a", Expression: "VALUE <> ''"}, {Name: "b", Expression: "VALUE <> 'x'"}}}},
		{name: "several CHECK constraints, one without a name", declared: &pgtype.DesiredDomain{BaseType: "text",
			Checks: []pgtype.DomainCheck{{Name: "a", Expression: "VALUE <> ''"}, {Expression: "VALUE <> 'x'"}}},
			want: &pgtype.ObservedDomain{BaseType: "text", Check: "(VALUE <> '') AND (VALUE <> 'x')"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(test.declared.Observed(), qt.DeepEquals, test.want)
		})
	}
}

// TestValues_CloneIndependently pins that a clone shares no list or pointer
// with its original, so an owner can hand one out.
func TestValues_CloneIndependently(t *testing.T) {
	c := qt.New(t)
	domain := &pgtype.DesiredDomain{BaseType: "int", Normalized: &pgtype.NormalizedDomain{Checks: []pgtype.NormalizedExpression{{SQL: "a"}}}}
	observed := &pgtype.ObservedDomain{BaseType: "int", Checks: []pgtype.DomainCheck{{Name: "c", Expression: "e"}}}
	composite := &pgtype.DesiredComposite{Attributes: []pgtype.Attribute{{Name: "a", Type: "int"}}}
	rangeType := &pgtype.DesiredRange{Subtype: "int4", Cleared: []string{pgtype.RangeCollation}}

	domainClone := domain.Clone().(*pgtype.DesiredDomain)
	observedClone := observed.Clone().(*pgtype.ObservedDomain)
	compositeClone := composite.Clone().(*pgtype.DesiredComposite)
	rangeClone := rangeType.Clone().(*pgtype.DesiredRange)
	domainClone.Normalized.Checks[0].SQL = "changed"
	observedClone.Checks[0].Name = "changed"
	compositeClone.Attributes[0].Name = "changed"
	rangeClone.Cleared[0] = "changed"

	c.Assert(domain.Normalized.Checks[0].SQL, qt.Equals, "a")
	c.Assert(observed.Checks[0].Name, qt.Equals, "c")
	c.Assert(composite.Attributes[0].Name, qt.Equals, "a")
	c.Assert(rangeType.Cleared[0], qt.Equals, pgtype.RangeCollation)
}

// TestWithReferences_RespellsEveryNameATypeHolds pins which parts of a type name
// other objects. A run that takes a schema off a document takes it off each, and
// a part it leaves behind names an object of the schema the document came from.
func TestWithReferences_RespellsEveryNameATypeHolds(t *testing.T) {
	c := qt.New(t)
	respell := func(name string) string {
		return strings.TrimPrefix(strings.TrimPrefix(name, "app."), `"app".`)
	}

	domain := (&pgtype.DesiredDomain{BaseType: "app.base", Collate: `"app"."De"`, Checks: []pgtype.DomainCheck{{Expression: "app.ok(VALUE)"}}}).WithReferences(respell)
	composite := (&pgtype.DesiredComposite{Attributes: []pgtype.Attribute{{Name: "a", Type: "app.base", Collate: `"app"."De"`}, {Name: "b", Type: "text", Collate: "C"}}}).WithReferences(respell)
	rangeType := (&pgtype.DesiredRange{Subtype: "app.base", Collation: "app.de", Canonical: "app.f", MultirangeTypeName: "app.many"}).WithReferences(respell)

	c.Assert(domain, qt.DeepEquals, schemaext.Value(&pgtype.DesiredDomain{BaseType: "base", Collate: "De", Checks: []pgtype.DomainCheck{{Expression: "app.ok(VALUE)"}}}))
	c.Assert(composite, qt.DeepEquals, schemaext.Value(&pgtype.DesiredComposite{Attributes: []pgtype.Attribute{{Name: "a", Type: "base", Collate: "De"}, {Name: "b", Type: "text", Collate: "C"}}}))
	c.Assert(rangeType, qt.DeepEquals, schemaext.Value(&pgtype.DesiredRange{Subtype: "base", Collation: "de", Canonical: "f", MultirangeTypeName: "many"}))
}

// TestCompleteCoverage_ClaimsEveryModel pins that a complete claim covers the
// three models, under this owner, so a type a source leaves out is absent.
func TestCompleteCoverage_ClaimsEveryModel(t *testing.T) {
	c := qt.New(t)

	complete := must.Must(pgtype.CompleteCoverage(schemaext.Desired))

	c.Assert(complete.KindRecords(), qt.HasLen, 3)
	c.Assert(complete.Lookup(pgtype.RangeKind, pgtype.Ref(pgtype.RangeKind, "app", "fr")).State, qt.Equals, schemaext.Complete)
	c.Assert(complete.KindRecords()[0].Model.Owner, qt.Equals, pgtype.Owner)
}
