package postgres

// White-box testing required: readColumnsForSchema is unexported and the SQL it
// issues is the only place the declared type of a domain column enters the
// process. information_schema.columns.data_type for a column of domain
// positive_int is its base type, "integer", so the reader that trusts it hands
// the rest of the pipeline a column that never had the domain -- and no pure
// function downstream can notice, because there is nothing left to notice with.
//
// The fake server follows the same rule as the index guard next door: a
// projection is answered from the fixture catalog only when it actually reads
// the catalog column the answer comes from.

import (
	"database/sql/driver"
	"fmt"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/internal/dbschema/dbtest"
)

// pgColumnCatalog is one row of the column introspection query as PostgreSQL
// 17.10 reports it.
type pgColumnCatalog struct {
	tableName  string
	columnName string
	// dataType is information_schema.columns.data_type, which for a domain
	// column is the domain's base type rather than the domain.
	dataType string
	udtName  string
	// formattedType is format_type(a.atttypid, a.atttypmod), the server's own
	// spelling of the declared type. It is the only value in this query that
	// names the domain.
	formattedType string
	// domainName is information_schema.columns.domain_name: how the catalog
	// records that the declared type was a domain. Empty for a plain column.
	domainName string
	// domainSchema is information_schema.columns.domain_schema, the other half
	// of the domain's identity. public.status and other.status are two types,
	// and a reader that drops this hands the comparator a name both of them
	// answer to.
	domainSchema string
	// udtSchema is information_schema.columns.udt_schema, the schema holding
	// the column's type.
	udtSchema string
}

// domainColumnCatalog is CREATE DOMAIN positive_int AS integer CHECK (VALUE > 0)
// followed by a qty column of that domain, measured on PostgreSQL 17.10.
func domainColumnCatalog() pgColumnCatalog {
	return pgColumnCatalog{
		tableName:     "t",
		columnName:    "qty",
		dataType:      "integer",
		udtName:       "int4",
		formattedType: "positive_int",
		domainName:    "positive_int",
		domainSchema:  "public",
		udtSchema:     "pg_catalog",
	}
}

// offSearchPathDomainColumnCatalog is the same column for a domain that lives
// in another schema: format_type qualifies it because the search path does not
// reach it, while information_schema reports the two halves separately.
func offSearchPathDomainColumnCatalog() pgColumnCatalog {
	catalog := domainColumnCatalog()
	catalog.formattedType = "other.positive_int"
	catalog.domainSchema = "other"
	return catalog
}

// plainColumnCatalog is a plain integer column: same base type, no domain. It
// is what keeps the assertion below from passing for the wrong reason -- the
// reader must leave FormattedType empty here, or every column in every database
// would start round-tripping through format_type.
func plainColumnCatalog() pgColumnCatalog {
	catalog := domainColumnCatalog()
	catalog.columnName = "id"
	catalog.formattedType = "integer"
	catalog.domainName = ""
	catalog.domainSchema = ""
	return catalog
}

// serveColumnQuery answers the column query. formatted_type and domain_name are
// answered from the catalog only when their projections actually read
// information_schema's domain_name; a projection that does not ask cannot
// distinguish the two fixtures above on a real server either, and gets the empty
// string the CASE's ELSE branch returns.
func serveColumnQuery(catalog pgColumnCatalog, query string) (dbtest.QueryResult, error) {
	if !queryRestrictsColumnsToBaseTables(query) {
		return dbtest.QueryResult{}, fmt.Errorf("column query reads non-table relations:\n%s", query)
	}
	asksAboutDomains, err := queryAsksAboutDomains(query)
	if err != nil {
		return dbtest.QueryResult{}, err
	}
	formattedType := ""
	if asksAboutDomains && catalog.domainName != "" {
		formattedType = catalog.formattedType
	}
	readsDomainName, err := queryReadsCatalogColumn(query, "domain_name")
	if err != nil {
		return dbtest.QueryResult{}, err
	}
	domainName := ""
	if readsDomainName {
		domainName = catalog.domainName
	}
	readsDomainSchema, err := queryReadsCatalogColumn(query, "domain_schema")
	if err != nil {
		return dbtest.QueryResult{}, err
	}
	domainSchema := ""
	if readsDomainSchema {
		domainSchema = catalog.domainSchema
	}
	return dbtest.QueryResult{
		Columns: []string{
			"table_name", "column_name", "data_type", "udt_name", "formatted_type",
			"domain_name", "domain_schema", "is_nullable", "column_default", "character_maximum_length",
			"numeric_precision", "numeric_scale", "datetime_precision", "declared_collation", "collation_name", "ordinal_position",
			"generated_kind", "generated_expression", "identity_kind",
			"column_comment", "not_null_constraint_name", "owned_sequence_name", "udt_schema",
		},
		Rows: [][]driver.Value{{
			catalog.tableName, catalog.columnName, catalog.dataType, catalog.udtName, formattedType,
			domainName, domainSchema, "YES", nil, nil,
			nil, nil, nil, "", "", int64(1),
			"", "", "",
			"", "", "", catalog.udtSchema,
		}},
	}, nil
}

func queryRestrictsColumnsToBaseTables(query string) bool {
	return strings.Contains(stripSQLComments(query), "c.relkind IN ('r', 'p')")
}

// catalogColumnReadFrom opens the FROM clause of the column read on a target
// that reads pg_catalog, where the select list ends.
const catalogColumnReadFrom = "FROM (SELECT"

// queryAsksAboutDomains reports whether the formatted_type projection reads
// information_schema's domain_name.
//
// It inspects the projection with comments stripped -- see selectListItem next
// door. The reader's comment above this CASE explains the domain case in prose
// and therefore contains the words "domain_name"; a check against the raw query
// text passes on a build that no longer reads the column, which is exactly the
// revert this guard exists to catch.
func queryAsksAboutDomains(query string) (bool, error) {
	projection, ok := selectListItem(query, "formatted_type", catalogColumnReadFrom)
	if !ok {
		return false, fmt.Errorf("query has no projection aliased formatted_type:\n%s", query)
	}
	return strings.Contains(projection, "domain_name"), nil
}

// queryReadsCatalogColumn reports whether the projection aliased column reads
// the information_schema column of that name rather than answering a constant.
//
// The alias is cut off before the expression is inspected, since the alias is
// spelled like the column: a projection of an empty SQL string literal aliased
// domain_name names the column without reading it, and a comparator handed that
// empty string cannot tell a domain column from a plain one of the same base
// type -- nor, for domain_schema, one domain from another of the same name in a
// different schema.
func queryReadsCatalogColumn(query, column string) (bool, error) {
	projection, ok := selectListItem(query, column, catalogColumnReadFrom)
	if !ok {
		return false, fmt.Errorf("query has no projection aliased %s:\n%s", column, query)
	}
	expression := projection
	if alias := strings.LastIndex(strings.ToLower(projection), " as "); alias >= 0 {
		expression = projection[:alias]
	}
	return strings.Contains(expression, column), nil
}

// TestReadColumnsForSchema_KeepsTheDeclaredDomainType guards the last of the
// #1242 introspection gaps. Measured on PostgreSQL 17.10, a reader that takes
// information_schema's data_type for a domain column emits
// `"qty" integer` for a column declared positive_int: it replays at psql exit
// 0 and leaves a column without the domain's CHECK, and re-diffing the result
// against the source with the pinned binary v1.3.0 then reports
// `ALTER TABLE "t" ALTER COLUMN "qty" TYPE positive_int;`.
func TestReadColumnsForSchema_KeepsTheDeclaredDomainType(t *testing.T) {
	tests := []struct {
		name    string
		catalog func() pgColumnCatalog
		// expectedFormattedType is what the reader must carry forward.
		// dbschematogo prefers a non-empty FormattedType over data_type when
		// it builds the field type, so this is the value that decides whether
		// the emitted DDL says positive_int or integer.
		expectedFormattedType string
		// expectedDomainName is the FACT that the declared type was a domain.
		// The comparator decides a domain column by identity instead of
		// normalizing its name, and a name is all it would otherwise have: a
		// domain named "waypoint" contains "int" and one named "context"
		// contains "text", so with this empty the name decides whether a
		// column changed at all (stokaro/ptah#1138).
		expectedDomainName string
		// expectedDomainSchema is the other half of that fact. Without it a
		// column of public.status and a desired other.status compare equal,
		// the required ALTER COLUMN ... TYPE is never planned, and the
		// DROP DOMAIN ... CASCADE the plan keeps takes the column and its data
		// (stokaro/ptah#1138).
		expectedDomainSchema string
	}{
		{
			name:                  "domain column keeps the domain",
			catalog:               domainColumnCatalog,
			expectedFormattedType: "positive_int",
			expectedDomainName:    "positive_int",
			expectedDomainSchema:  "public",
		},
		{
			name:                  "a domain off the search path keeps its schema",
			catalog:               offSearchPathDomainColumnCatalog,
			expectedFormattedType: "other.positive_int",
			expectedDomainName:    "positive_int",
			expectedDomainSchema:  "other",
		},
		{
			name:                  "plain column is left alone",
			catalog:               plainColumnCatalog,
			expectedFormattedType: "",
			expectedDomainName:    "",
			expectedDomainSchema:  "",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			catalog := test.catalog()
			db := dbtest.Open(t, func(query string, _ []driver.NamedValue) (dbtest.QueryResult, error) {
				return serveColumnQuery(catalog, query)
			})

			columnsByTable, err := NewPostgreSQLReader(db.SQL, "public").readColumnsForSchema(t.Context(), "public")
			c.Assert(err, qt.IsNil)
			c.Assert(columnsByTable["t"], qt.HasLen, 1)
			c.Assert(columnsByTable["t"][0].FormattedType, qt.Equals, test.expectedFormattedType)
			c.Assert(columnsByTable["t"][0].DomainName, qt.Equals, test.expectedDomainName)
			c.Assert(columnsByTable["t"][0].DomainSchema, qt.Equals, test.expectedDomainSchema)
			// The base type stays available; the fix adds a spelling rather
			// than replacing one.
			c.Assert(columnsByTable["t"][0].DataType, qt.Equals, "integer")
		})
	}
}

// The schema holding a user-defined column's type is carried, because its
// bare name, udt_name, is all the rest of the row says about it: app.mood and
// public.mood read the same without it (stokaro/ptah#3620).
func TestReadColumnsForSchema_CarriesTheTypesSchema(t *testing.T) {
	c := qt.New(t)
	catalog := pgColumnCatalog{
		tableName: "t", columnName: "m", dataType: "USER-DEFINED", udtName: "mood", udtSchema: "app",
	}
	db := dbtest.Open(t, func(query string, _ []driver.NamedValue) (dbtest.QueryResult, error) {
		return serveColumnQuery(catalog, query)
	})

	columnsByTable, err := NewPostgreSQLReader(db.SQL, "public").readColumnsForSchema(t.Context(), "public")

	c.Assert(err, qt.IsNil)
	c.Assert(columnsByTable["t"], qt.HasLen, 1)
	c.Assert(columnsByTable["t"][0].UDTName, qt.Equals, "mood")
	c.Assert(columnsByTable["t"][0].UDTSchema, qt.Equals, "app")
}

// TestReadColumnsForSchema_SpellsACreatedType pins when udt_name alone does not
// say the type of a column: the name needs quotes, the type is in another
// schema than the one a bare name means, or pg_catalog holds a type of that
// name, which the server finds first. Otherwise the name is the spelling, and
// FormattedType stays empty.
func TestReadColumnsForSchema_SpellsACreatedType(t *testing.T) {
	tests := []struct {
		name, udtName, udtSchema, want string
	}{
		{name: "a plain name in the connection's schema", udtName: "mood", udtSchema: "public"},
		{name: "a plain name in another schema", udtName: "mood", udtSchema: "app", want: "app.mood"},
		{name: "a letter case", udtName: "Role", udtSchema: "public", want: `"Role"`},
		{name: "a reserved word", udtName: "order", udtSchema: "public", want: `"order"`},
		{name: "a space and a schema that needs quotes", udtName: "My Enum", udtSchema: "My-Schema", want: `"My-Schema"."My Enum"`},
		{name: "a statement in the name", udtName: "x); DROP TABLE canary; --", udtSchema: "public", want: `"x); DROP TABLE canary; --"`},
		{name: "a name pg_catalog holds", udtName: "money", udtSchema: "public", want: "public.money"},
		{name: "a name pg_catalog holds that needs quotes", udtName: "time", udtSchema: "public", want: `public."time"`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			column := pgColumnCatalog{tableName: "t", columnName: "m", dataType: "USER-DEFINED", udtName: test.udtName, udtSchema: test.udtSchema}
			db := dbtest.Open(t, func(query string, _ []driver.NamedValue) (dbtest.QueryResult, error) {
				return serveColumnQuery(column, query)
			})

			columnsByTable, err := NewPostgreSQLReader(db.SQL, "public").readColumnsForSchema(t.Context(), "public")

			c.Assert(err, qt.IsNil)
			c.Assert(columnsByTable["t"], qt.HasLen, 1)
			c.Assert(columnsByTable["t"][0].FormattedType, qt.Equals, test.want)
			c.Assert(columnsByTable["t"][0].UDTName, qt.Equals, test.udtName)
		})
	}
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

// TestSignedNumericScale reads the sign information_schema leaves out of a
// negative scale.
func TestSignedNumericScale(t *testing.T) {
	tests := []struct {
		name     string
		dialect  string
		reported *int
		want     *int
	}{
		{name: "a scale", dialect: platform.Postgres, reported: new(2), want: new(2)},
		{name: "a negative scale", dialect: platform.Postgres, reported: new(2046), want: new(-2)},
		{name: "the lowest scale", dialect: platform.Postgres, reported: new(1048), want: new(-1000)},
		{name: "the highest scale", dialect: platform.Postgres, reported: new(1000), want: new(1000)},
		{name: "no scale", dialect: platform.Postgres},
		{name: "an engine that takes a larger scale", dialect: platform.CockroachDB, reported: new(1500), want: new(1500)},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			reader := NewPostgreSQLWireReaderWithCapabilities(nil, "public", test.dialect, capability.Postgres16())

			c.Assert(reader.signedNumericScale(test.reported), qt.DeepEquals, test.want)
		})
	}
}
