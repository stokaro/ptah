package oraclelowering_test

import (
	"context"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/core/schemapreparation"
	"ptah.run/feature/oratype"
	"ptah.run/internal/oraclelowering"
)

// domain is the identity of a domain of the account APP.
func domain(name string) objectidentity.ID {
	return objectidentity.NewBuilder(accountNames()).SchemaScopedParts(objectidentity.Kind(oratype.DomainKind), "", name)
}

func accountNames() identifier.Semantics {
	semantics := identifier.ForDialect("oracle")
	semantics.DefaultSchema = "APP"
	return semantics
}

func declared(name string, value *oratype.DesiredDomain) schemaext.Objects {
	return must.Must(schemaext.Objects{}.With(must.Must(oratype.DesiredObject(domain(name), value))))
}

func held(name string, value *oratype.ObservedDomain) *catalog.Database {
	return &catalog.Database{FeatureObjects: must.Must(schemaext.Objects{}.With(must.Must(oratype.ObservedObject(domain(name), value))))}
}

// lowered is the one column after the lowering, and leaves the request as it was.
func lowered(c *qt.C, field schemamodel.Field, objects schemaext.Objects, current *catalog.Database) schemamodel.Field {
	c.Helper()
	desired := &schemamodel.Database{Fields: []schemamodel.Field{{Name: "id", Type: "NUMBER"}, field}, FeatureObjects: objects}
	result, err := oraclelowering.Service{}.LowerDesired(c.Context(), schemapreparation.LoweringRequest{
		Target: "oracle", Desired: desired, Current: current, Semantics: accountNames(),
	})
	c.Assert(err, qt.IsNil)
	c.Assert(desired.Fields[1], qt.DeepEquals, field)
	return result.Fields[1]
}

// TestLowerDesired_DomainDefault takes a default off a column whose domain has
// the same one, in each spelling the two may have.
func TestLowerDesired_DomainDefault(t *testing.T) {
	tests := []struct {
		name   string
		field  schemamodel.Field
		domain oratype.DesiredDomain
	}{
		{name: "a sequence", field: schemamodel.Field{Type: "d1", DefaultExpr: `"SQ"."NEXTVAL"`}, domain: oratype.DesiredDomain{DefaultExpr: `"APP"."SQ"."NEXTVAL"`}},
		{name: "a sequence in lower case", field: schemamodel.Field{Type: "D1", DefaultExpr: "sq.nextval"}, domain: oratype.DesiredDomain{DefaultExpr: `"SQ"."NEXTVAL"`}},
		{name: "a function", field: schemamodel.Field{Type: `"D1"`, DefaultExpr: "SYSDATE"}, domain: oratype.DesiredDomain{DefaultExpr: "sysdate"}},
		{name: "a number read as a text", field: schemamodel.Field{Type: "d1", Default: "5", DefaultSet: true}, domain: oratype.DesiredDomain{DefaultExpr: "5"}},
		{name: "a text", field: schemamodel.Field{Type: "d1", Default: "x'y", DefaultSet: true}, domain: oratype.DesiredDomain{Default: "x'y"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			test.domain.BaseType = "VARCHAR2(20)"

			got := lowered(c, test.field, declared("d1", &test.domain), nil)

			c.Assert(got, qt.DeepEquals, schemamodel.Field{Type: test.field.Type})
		})
	}
}

// TestLowerDesired_HeldDomainDefault reads the domain of the database where the
// schema declares none, and beside the declared one, whose default a comparison
// does not change.
func TestLowerDesired_HeldDomainDefault(t *testing.T) {
	current := held("D1", &oratype.ObservedDomain{BaseType: "NUMBER", Default: `"SQ"."NEXTVAL"`})
	field := schemamodel.Field{Type: "d1", DefaultExpr: "sq.NEXTVAL"}
	tests := []struct {
		name    string
		objects schemaext.Objects
	}{
		{name: "no declaration"},
		{name: "another default declared", objects: declared("d1", &oratype.DesiredDomain{BaseType: "NUMBER", Default: "7"})},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(lowered(c, field, test.objects, current), qt.DeepEquals, schemamodel.Field{Type: "d1"})
		})
	}
}

// TestLowerDesired_KeepsADefaultOfItsOwn keeps the default the domain does not
// have, which Oracle answers for.
func TestLowerDesired_KeepsADefaultOfItsOwn(t *testing.T) {
	tests := []struct {
		name  string
		field schemamodel.Field
	}{
		{name: "another default", field: schemamodel.Field{Type: "d1", Default: "6", DefaultSet: true}},
		{name: "another text", field: schemamodel.Field{Type: "d1", Default: "5'", DefaultSet: true}},
		{name: "another type", field: schemamodel.Field{Type: "NUMBER", Default: "5", DefaultSet: true}},
		{name: "a domain of another account", field: schemamodel.Field{Type: "other.d1", Default: "5", DefaultSet: true}},
		{name: "a domain in quotes", field: schemamodel.Field{Type: `"d1"`, Default: "5", DefaultSet: true}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			objects := declared("d1", &oratype.DesiredDomain{BaseType: "NUMBER", Default: "5"})
			c.Assert(lowered(c, test.field, objects, nil), qt.DeepEquals, test.field)
		})
	}
}

func TestLowerDesired_FailurePath(t *testing.T) {
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	tests := []struct {
		name    string
		ctx     context.Context
		request schemapreparation.LoweringRequest
		want    error
	}{
		{name: "no schema", ctx: t.Context(), request: schemapreparation.LoweringRequest{Target: "oracle"}, want: schemapreparation.ErrInvalid},
		{name: "canceled", ctx: canceled, request: schemapreparation.LoweringRequest{Target: "oracle", Desired: &schemamodel.Database{}}, want: context.Canceled},
		{name: "another target", ctx: t.Context(), request: schemapreparation.LoweringRequest{Target: "postgres", Desired: &schemamodel.Database{}}, want: ptaherr.ErrUnsupportedDialect},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got, err := oraclelowering.Service{}.LowerDesired(test.ctx, test.request)
			c.Assert(err, qt.ErrorIs, test.want)
			c.Assert(got, qt.IsNil)
		})
	}
}
