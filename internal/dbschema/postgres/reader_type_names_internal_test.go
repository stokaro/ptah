package postgres

// White-box testing required: the reader's exported entry reads a whole
// database, and the rows here are what one catalog query answers.

import (
	"database/sql/driver"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/platform/capability"
	"ptah.run/feature/pgtype"
	"ptah.run/internal/dbschema/dbtest"
)

// answerTypesOfTwoSchemas answers the catalog queries for types, the way a
// server does whose search path is public, ext.
func answerTypesOfTwoSchemas(query string, _ []driver.NamedValue) (dbtest.QueryResult, error) {
	switch {
	case strings.Contains(query, "contypid"):
		if strings.Contains(query, "typtype = 'd' AND n.nspname") {
			return dbtest.QueryResult{Columns: typeColumns("d"), Rows: [][]driver.Value{
				{"public", "d", "mood", "ext", "C", false, "", "", "C", ""},
				{"public", "local", "mood", "public", "", false, "", "", "", ""},
			}}, nil
		}
		return dbtest.QueryResult{Columns: []string{"domain_name", "constraint_name", "constraint_expr"}}, nil
	case strings.Contains(query, "t.typtype = 'c'"):
		return dbtest.QueryResult{Columns: typeColumns("c"), Rows: [][]driver.Value{
			{"public", "c", "many", `"Mood"[]`, "ext", "", int64(1), ""},
			{"public", "c", "n", "numeric(4,2)", "", "", int64(2), ""},
			{"public", "c", "s", "text", "", `"app"."de"`, int64(3), ""},
			{"public", "none", "", "", "", "", int64(0), ""},
		}}, nil
	default:
		return dbtest.QueryResult{Columns: typeColumns("r"), Rows: [][]driver.Value{
			{"public", "span_range", "mood", "ext", "enum_ops", "", "", "", "public", "span_multirange", ""},
			{"public", "named", "integer", "", "int4_ops", "", "", "", "public", "Many", ""},
			{"public", "placed", "integer", "", "int4_ops", "", "", "", "ext", "placed_multirange", ""},
		}}, nil
	}
}

// TestReadTypes_NamesWhatABareNameDoesNot pins how a type another type is built
// from is spelled. format_type prints it without a schema wherever the search
// path finds it, also in a schema the connection does not create in, where a
// description reads the bare name as another type. The multirange type is named
// only where its name is not the one the server gives.
func TestReadTypes_NamesWhatABareNameDoesNot(t *testing.T) {
	c := qt.New(t)
	db := dbtest.Open(c, answerTypesOfTwoSchemas)
	reader := NewPostgreSQLReaderWithCapabilities(db.SQL, "public", capability.Postgres16())
	reader.SetSchemas([]string{"public"})

	domains, err := reader.readDomainsForSchema(t.Context(), "public")
	c.Assert(err, qt.IsNil)
	composites, empty, err := reader.readCompositesForSchema(t.Context(), "public")
	c.Assert(err, qt.IsNil)
	ranges, err := reader.readRangesForSchema(t.Context(), "public")
	c.Assert(err, qt.IsNil)

	c.Assert(domains[0].Value, qt.DeepEquals, &pgtype.ObservedDomain{BaseType: "ext.mood", Collate: "C", Collation: "C"})
	c.Assert(domains[1].Value, qt.DeepEquals, &pgtype.ObservedDomain{BaseType: "mood"})
	c.Assert(composites[0].Value, qt.DeepEquals, &pgtype.ObservedComposite{Attributes: []pgtype.Attribute{
		{Name: "many", Type: `ext."Mood"[]`}, {Name: "n", Type: "numeric(4,2)"}, {Name: "s", Type: "text", Collate: `"app"."de"`},
	}})
	c.Assert(composites, qt.HasLen, 1)
	c.Assert(empty, qt.DeepEquals, []catalog.UnmodeledObject{{Kind: "composite type", Name: "none", PropertyOf: "composite",
		Reason: "the type holds no attribute, and Ptah describes a composite type that holds at least one"}})
	c.Assert(ranges[0].Value, qt.DeepEquals, &pgtype.ObservedRange{Subtype: "ext.mood", SubtypeOpClass: "enum_ops"})
	c.Assert(ranges[1].Value, qt.DeepEquals, &pgtype.ObservedRange{Subtype: "integer", SubtypeOpClass: "int4_ops", MultirangeTypeName: `"Many"`})
	c.Assert(ranges[2].Value, qt.DeepEquals, &pgtype.ObservedRange{Subtype: "integer", SubtypeOpClass: "int4_ops", MultirangeTypeName: "ext.placed_multirange"})
}

// TestUserTypeSpelling_NamesTheSchemaTheServerLeftOut pins the spelling of an
// array, of a type with a modifier and of a domain. format_type prints each
// without its schema wherever the search path finds it, and a description reads
// a bare name in the connection's schema.
func TestUserTypeSpelling_NamesTheSchemaTheServerLeftOut(t *testing.T) {
	tests := []struct {
		name   string
		column catalog.Column
		want   string
	}{
		{name: "an array", column: catalog.Column{DataType: "ARRAY", UDTName: "_mood", UDTSchema: "ext", FormattedType: "mood[]"}, want: "ext.mood[]"},
		{name: "an array the server printed with its schema",
			column: catalog.Column{DataType: "ARRAY", UDTName: "_mood", UDTSchema: "ext", FormattedType: "ext.mood[]"}, want: "ext.mood[]"},
		{name: "an array of the connection's schema",
			column: catalog.Column{DataType: "ARRAY", UDTName: "_mood", UDTSchema: "public", FormattedType: "mood[]"}, want: "mood[]"},
		{name: "an array of a built-in type",
			column: catalog.Column{DataType: "ARRAY", UDTName: "_int4", UDTSchema: "pg_catalog", FormattedType: "integer[]"}, want: "integer[]"},
		{name: "a modifier", column: catalog.Column{DataType: "USER-DEFINED", UDTName: "vector", UDTSchema: "ext", FormattedType: "vector(3)"}, want: "ext.vector(3)"},
		{name: "a domain", column: catalog.Column{DataType: "integer", UDTName: "int4", UDTSchema: "pg_catalog", DomainName: "Code",
			DomainSchema: "ext", FormattedType: `"Code"`}, want: `ext."Code"`},
		{name: "a domain of the connection's schema", column: catalog.Column{DataType: "integer", UDTName: "int4", UDTSchema: "pg_catalog", DomainName: "code",
			DomainSchema: "public", FormattedType: "code"}, want: "code"},
		{name: "the one-byte type", column: catalog.Column{DataType: `"char"`, UDTName: "char", UDTSchema: "pg_catalog"}, want: `"char"`},
		{name: "a domain over the one-byte type", column: catalog.Column{DataType: `"char"`, UDTName: "char", UDTSchema: "pg_catalog", DomainName: "flag",
			DomainSchema: "public", FormattedType: "flag"}, want: "flag"},
		{name: "a one-character string", column: catalog.Column{DataType: "character", UDTName: "bpchar", UDTSchema: "pg_catalog"}, want: ""},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(NewPostgreSQLReader(nil, "public").userTypeSpelling(test.column), qt.Equals, test.want)
		})
	}
}

// TestNameDescribedColumnTypes names the schema of a described type in a read
// that names the schema of every object, and leaves an extension's type bare.
func TestNameDescribedColumnTypes(t *testing.T) {
	c := qt.New(t)
	schema := &catalog.Database{
		Enums: []catalog.Enum{{Schema: "public", Name: "mood"}},
		Tables: []catalog.Table{{Name: "t", Columns: []catalog.Column{
			{Name: "m", DataType: "USER-DEFINED", UDTSchema: "public", UDTName: "mood"},
			{Name: "c", DataType: "USER-DEFINED", UDTSchema: "public", UDTName: "citext"},
			{Name: "d", DataType: "USER-DEFINED", UDTSchema: "public", UDTName: "mood", DomainName: "d", FormattedType: "d"},
		}}},
	}
	reader := NewPostgreSQLReader(nil, "public")

	reader.nameDescribedColumnTypes(schema)
	c.Assert(schema.Tables[0].Columns[0].FormattedType, qt.Equals, "")

	reader.qualifiedReader().nameDescribedColumnTypes(schema)
	columns := schema.Tables[0].Columns
	c.Assert([]string{columns[0].FormattedType, columns[1].FormattedType, columns[2].FormattedType}, qt.DeepEquals, []string{"public.mood", "", "d"})
}
