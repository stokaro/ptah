package typechange_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/objectidentity"
	"ptah.run/core/schemaext"
	"ptah.run/internal/typechange"
)

// postgresBuiltIns are some of the names PostgreSQL's own types begin with.
var postgresBuiltIns = []string{"numeric", "integer", "timestamp", "date"}

// schemaDomains holds public.mydec over numeric(8,1), public.stacked over
// mydec, public."Money" over numeric(12,4), a domain named numeric, and a domain
// named twin in two schemas off the search path, which names public alone.
var schemaDomains = typechange.HeldDomains([]schemaext.DefinedType{
	domainType("public", "mydec", "numeric(8,1)"),
	domainType("public", "stacked", "mydec"),
	domainType("public", `"Money"`, "numeric(12,4)"),
	domainType("public", "numeric", "integer"),
	domainType("a", "twin", "numeric(8,1)"),
	domainType("b", "twin", "numeric(8,3)"),
}, typechange.Session{DefaultSchema: "public", SearchPath: []string{"public"}, Read: []string{"public", "a", "b"}})

// domainType is the domain schema.name over base, as a read defines it.
func domainType(schema, name, base string) schemaext.DefinedType {
	return schemaext.DefinedType{
		ID: objectidentity.ID{
			Kind: objectidentity.KindDomain, Schema: objectidentity.Part{Source: schema}, Name: objectidentity.Part{Source: name},
		},
		References: []string{base},
	}
}

// compositeType is the composite type schema.name, as a read defines it.
func compositeType(schema, name string) schemaext.DefinedType {
	return schemaext.DefinedType{ID: objectidentity.ID{
		Kind: objectidentity.KindComposite, Schema: objectidentity.Part{Source: schema}, Name: objectidentity.Part{Source: name},
	}}
}

// TestDomainsResolve_HappyPath reads a domain's name as its base type,
// qualified or not, quoted or not, as an array's element, and through a
// domain over a domain; and a built-in named through pg_catalog as its bare
// name.
func TestDomainsResolve_HappyPath(t *testing.T) {
	tests := []struct {
		name, typ, want string
	}{
		{"a domain", "mydec", "numeric(8,1)"},
		{"a domain named with its schema", "public.mydec", "numeric(8,1)"},
		{"a domain named in another case", `"public"."MYDEC"`, "numeric(8,1)"},
		{"a quoted domain", `"Money"`, "numeric(12,4)"},
		{"an array of a domain", "mydec[]", "numeric(8,1)[]"},
		{"a domain over a domain", "stacked", "numeric(8,1)"},
		{"a domain of two schemas, named with one", "b.twin", "numeric(8,3)"},
		{"a built-in through pg_catalog", "pg_catalog.numeric(8,1)", "numeric(8,1)"},
		{"a quoted pg_catalog", `"pg_catalog".numeric(8,1)[]`, "numeric(8,1)[]"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(schemaDomains.Resolve(postgresBuiltIns, test.typ), qt.Equals, test.want)
		})
	}
}

// TestDomainsResolve_FailurePath leaves a type that names no domain the schema
// holds as written: a built-in, even one a domain shares a name with, which
// the search path finds in pg_catalog first; a name no domain has; and a name
// two schemas give a domain, written without either.
func TestDomainsResolve_FailurePath(t *testing.T) {
	tests := []struct {
		name, typ string
	}{
		{"a built-in", "numeric(8,3)"},
		{"a built-in a domain is named like", "numeric"},
		{"a quoted built-in a domain is named like", `"numeric"`},
		{"a name no domain has", "price"},
		{"a domain of two schemas off the search path", "twin"},
		{"a type of two words", "timestamp with time zone"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(schemaDomains.Resolve(postgresBuiltIns, test.typ), qt.Equals, test.typ)
		})
	}
}

// TestDomainsResolve_NoBuiltIns leaves every type as written for a dialect with
// no list of built-ins, which reads every name as its own.
func TestDomainsResolve_NoBuiltIns(t *testing.T) {
	c := qt.New(t)
	c.Assert(schemaDomains.Resolve(nil, "public.mydec"), qt.Equals, "public.mydec")
}

// TestDomainsOf_HappyPath reads the domains of a schema's feature objects by
// their identity and their base type, and leaves out a type of another kind.
func TestDomainsOf_HappyPath(t *testing.T) {
	c := qt.New(t)
	domains := typechange.DomainsOf([]schemaext.DefinedType{
		{
			ID: objectidentity.ID{
				Kind: objectidentity.KindDomain, Schema: objectidentity.Part{Source: "public"}, Name: objectidentity.Part{Source: "mydec"},
			},
			References: []string{"numeric(8,1)"},
		},
		{
			ID: objectidentity.ID{
				Kind: objectidentity.KindComposite, Schema: objectidentity.Part{Source: "public"}, Name: objectidentity.Part{Source: "pair"},
			},
			References: []string{"numeric(8,3)"},
		},
	})

	c.Assert(domains.Resolve(postgresBuiltIns, "public.mydec"), qt.Equals, "numeric(8,1)")
	c.Assert(domains.Resolve(postgresBuiltIns, "pair"), qt.Equals, "pair")
}

// TestDomainsMerge_HappyPath keeps the receiver's domain where both name one,
// adds the other's domains beside it, and looks a name up along the other's
// search path.
func TestDomainsMerge_HappyPath(t *testing.T) {
	c := qt.New(t)
	declared := typechange.Domains{}.Declare("public", "mydec", "numeric(8,1)")
	held := typechange.HeldDomains([]schemaext.DefinedType{
		domainType("public", "mydec", "numeric(8,3)"), domainType("public", "wide", "numeric(12,3)"),
	}, typechange.Session{DefaultSchema: "public", SearchPath: []string{"public"}, Read: []string{"public"}})

	merged := declared.Merge(held)

	c.Assert(merged.Resolve(postgresBuiltIns, "public.mydec"), qt.Equals, "numeric(8,1)")
	c.Assert(merged.Resolve(postgresBuiltIns, "wide"), qt.Equals, "numeric(12,3)")
}

// TestHeldDomainsResolve_HappyPath looks a domain named without a schema up
// as the server does: in the first schema of the search path that holds the
// name, where every schema up to it was read; a type the read names without a
// schema is in the default schema; and a domain declared without a schema,
// which the plan creates where the session looks first, is the one found.
func TestHeldDomainsResolve_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		defined []schemaext.DefinedType
		session typechange.Session
		typ     string
		want    string
	}{
		{"the first schema of the path that holds the name",
			[]schemaext.DefinedType{domainType("public", "amt", "numeric(8,1)"), domainType("billing", "amt", "numeric(12,3)")},
			typechange.Session{SearchPath: []string{"billing", "public"}, Read: []string{"billing", "public"}}, "amt", "numeric(12,3)"},
		{"a schema of the path that lacks the name",
			[]schemaext.DefinedType{domainType("public", "amt", "numeric(8,1)")},
			typechange.Session{SearchPath: []string{"billing", "public"}, Read: []string{"billing", "public"}}, "amt", "numeric(8,1)"},
		{"a type the read names without a schema",
			[]schemaext.DefinedType{domainType("", "amt", "numeric(8,1)")},
			typechange.Session{DefaultSchema: "public", SearchPath: []string{"public"}, Read: []string{"public"}}, "public.amt", "numeric(8,1)"},
		{"a domain named with a schema off the path",
			[]schemaext.DefinedType{domainType("billing", "amt", "numeric(12,3)")},
			typechange.Session{SearchPath: []string{"public"}, Read: []string{"billing"}}, "billing.amt", "numeric(12,3)"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(typechange.HeldDomains(test.defined, test.session).Resolve(postgresBuiltIns, test.typ), qt.Equals, test.want)
		})
	}
}

// TestHeldDomainsResolve_DeclaredFirst finds the domain a declaration names
// without a schema before the one the search path finds in the database.
func TestHeldDomainsResolve_DeclaredFirst(t *testing.T) {
	c := qt.New(t)
	held := typechange.HeldDomains([]schemaext.DefinedType{domainType("public", "amt", "numeric(8,1)")},
		typechange.Session{SearchPath: []string{"public"}, Read: []string{"public"}})

	declared := typechange.DomainsOf([]schemaext.DefinedType{domainType("", "amt", "numeric(12,3)")}).Merge(held)

	c.Assert(declared.Resolve(postgresBuiltIns, "amt"), qt.Equals, "numeric(12,3)")
}

// TestHeldDomainsResolve_FailurePath leaves a domain named without a schema as
// written where the search path cannot say which type the server finds: the
// one domain of that name is in a schema off the path, a schema of the path
// before it was not read, a type of another kind comes first on the path, or
// the session states no path.
func TestHeldDomainsResolve_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		defined []schemaext.DefinedType
		session typechange.Session
	}{
		{"the one domain of the name is off the path",
			[]schemaext.DefinedType{domainType("billing", "amt", "numeric(12,3)")},
			typechange.Session{SearchPath: []string{"public"}, Read: []string{"billing"}}},
		{"a schema of the path before it was not read",
			[]schemaext.DefinedType{domainType("billing", "amt", "numeric(12,3)")},
			typechange.Session{SearchPath: []string{"public", "billing"}, Read: []string{"billing"}}},
		{"a type of another kind comes first",
			[]schemaext.DefinedType{compositeType("public", "amt"), domainType("billing", "amt", "numeric(12,3)")},
			typechange.Session{SearchPath: []string{"public", "billing"}, Read: []string{"public", "billing"}}},
		{"no search path",
			[]schemaext.DefinedType{domainType("public", "amt", "numeric(8,1)")},
			typechange.Session{Read: []string{"public"}}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(typechange.HeldDomains(test.defined, test.session).Resolve(postgresBuiltIns, "amt"), qt.Equals, "amt")
		})
	}
}
