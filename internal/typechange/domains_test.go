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
// named twin in two schemas.
var schemaDomains = typechange.Domains{}.
	Declare("public", "mydec", "numeric(8,1)").
	Declare("public", "stacked", "mydec").
	Declare("public", `"Money"`, "numeric(12,4)").
	Declare("public", "numeric", "integer").
	Declare("a", "twin", "numeric(8,1)").
	Declare("b", "twin", "numeric(8,3)")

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
		{"a domain of two schemas", "twin"},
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
// and adds the other's domains beside it.
func TestDomainsMerge_HappyPath(t *testing.T) {
	c := qt.New(t)
	declared := typechange.Domains{}.Declare("public", "mydec", "numeric(8,1)")
	held := typechange.Domains{}.Declare("public", "mydec", "numeric(8,3)").Declare("public", "wide", "numeric(12,3)")

	merged := declared.Merge(held)

	c.Assert(merged.Resolve(postgresBuiltIns, "mydec"), qt.Equals, "numeric(8,1)")
	c.Assert(merged.Resolve(postgresBuiltIns, "wide"), qt.Equals, "numeric(12,3)")
}
