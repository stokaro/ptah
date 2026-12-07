package chsource_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/core/yamlschema"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/internal/atlashcl"
	"ptah.run/internal/atlashclrender"
	"ptah.run/internal/builtintest"
)

// columnStorageDocument is a ClickHouse table whose body column writes
// attributes, beside an id column that writes none.
func columnStorageDocument(attributes string) []byte {
	return []byte(`table "t" {
  column "id" {
    type = UInt64
  }
  column "body" {
    type = String
    ` + attributes + `
  }
}
`)
}

// A column's codec and ttl are read into its ClickHouse column value, bound
// to the clickhouse target, from an sql() call or a string, and a column that
// writes neither has no value.
func TestHCLColumnStorage_HappyPath(t *testing.T) {
	for _, test := range []struct {
		name, attributes string
		want             chschema.ColumnStorage
	}{
		{name: "a codec", attributes: `codec = sql("ZSTD(3)")`, want: chschema.ColumnStorage{Codec: "ZSTD(3)"}},
		{name: "a codec as a string", attributes: `codec = "LZ4"`, want: chschema.ColumnStorage{Codec: "LZ4"}},
		{name: "a codec chain", attributes: `codec = sql("Delta(8), ZSTD(1)")`, want: chschema.ColumnStorage{Codec: "Delta(8), ZSTD(1)"}},
		{name: "a TTL", attributes: `ttl = sql("ts + INTERVAL 1 DAY")`, want: chschema.ColumnStorage{TTL: "ts + INTERVAL 1 DAY"}},
		{name: "a TTL the server normalized", attributes: `ttl = "ts + toIntervalDay(1)"`, want: chschema.ColumnStorage{TTL: "ts + toIntervalDay(1)"}},
		{name: "both, trimmed", attributes: "codec = sql(\" ZSTD(3) \")\n ttl = sql(\"ts + INTERVAL 1 DAY \")",
			want: chschema.ColumnStorage{Codec: "ZSTD(3)", TTL: "ts + INTERVAL 1 DAY"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			db, err := atlashcl.ParseWithOptions(t.Context(), columnStorageDocument(test.attributes), "schema.hcl", atlashcl.Options{HCL: builtintest.Runtime().HCL()})

			c.Assert(err, qt.IsNil)
			c.Assert(db.Fields, qt.HasLen, 2)
			got, err := chschema.Column(db.Fields[1].Facets)
			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.Equals, test.want)
			c.Assert(db.Fields[1].Facets.TargetScope(chschema.ColumnKind), qt.DeepEquals, []string{platform.ClickHouse})
			c.Assert(db.Fields[0].Facets.IsZero(), qt.IsTrue)
		})
	}
}

// An HCL document states every column's clauses, as a SQL document does, so a
// column it writes without one declares the clause absent, and a plan removes
// the one the server holds. A YAML document has no spelling for either clause
// and makes no such claim, so a plan keeps what the server holds.
func TestHCLColumnStorageCoverage_HappyPath(t *testing.T) {
	c := qt.New(t)
	column := objectidentity.NewBuilder(identifier.ForDialect(platform.ClickHouse)).ColumnParts("", "t", "body")

	hclDB, err := atlashcl.ParseWithOptions(t.Context(), columnStorageDocument(""), "schema.hcl", atlashcl.Options{HCL: builtintest.Runtime().HCL()})
	c.Assert(err, qt.IsNil)
	yamlDB, err := yamlschema.Parse(c.Context(), builtintest.Runtime().YAML(), []byte("tables:\n  t:\n    columns:\n      id: {type: UInt64}\n      body: {type: String}\n"))
	c.Assert(err, qt.IsNil)

	c.Assert(hclDB.Fields[1].Facets.IsZero(), qt.IsTrue)
	c.Assert(hclDB.FeatureCoverage.Lookup(chschema.ColumnKind, column).State, qt.Equals, schemaext.Complete)
	c.Assert(yamlDB.FeatureCoverage.Lookup(chschema.ColumnKind, column).State, qt.Not(qt.Equals), schemaext.Complete)
}

// observedColumnDatabase is a read of table t whose body column holds the
// clauses the server printed.
func observedColumnDatabase(c *qt.C, storage chschema.ColumnStorage) *schemamodel.Database {
	c.Helper()
	facets, err := chschema.WithObservedColumn(schemaext.Facets{}, storage)
	c.Assert(err, qt.IsNil)
	return &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "t", Name: "t"}},
		Fields: []schemamodel.Field{
			{StructName: "t", Name: "id", FieldName: "id", Type: "UInt64", Primary: true},
			{StructName: "t", Name: "body", FieldName: "body", Type: "String", Facets: facets},
		},
	}
}

// An export writes the clauses a read found as the column's codec and ttl,
// with no warning, and reading the export back declares the same clauses. A
// second export of that declaration writes the same document.
func TestHCLColumnStorageRoundTrip_HappyPath(t *testing.T) {
	for _, test := range []struct {
		name    string
		storage chschema.ColumnStorage
		written []string
	}{
		{name: "a codec chain", storage: chschema.ColumnStorage{Codec: "Delta(8), ZSTD(1)"}, written: []string{`codec = sql("Delta(8), ZSTD(1)")`}},
		{name: "a TTL", storage: chschema.ColumnStorage{TTL: "ts + toIntervalDay(1)"}, written: []string{`ttl = sql("ts + toIntervalDay(1)")`}},
		{name: "both", storage: chschema.ColumnStorage{Codec: "ZSTD(3)", TTL: "ts + toIntervalDay(1)"},
			written: []string{"    codec = sql(\"ZSTD(3)\")\n    ttl = sql(\"ts + toIntervalDay(1)\")\n  }"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			options := atlashclrender.Options{HCL: builtintest.Runtime().HCL(), Dialect: platform.ClickHouse}

			exported, err := atlashclrender.Render(observedColumnDatabase(c, test.storage), options)

			c.Assert(err, qt.IsNil)
			c.Assert(exported.Diagnostics, qt.HasLen, 0)
			for _, written := range test.written {
				c.Assert(string(exported.Data), qt.Contains, written)
			}
			again, err := atlashcl.ParseWithOptions(t.Context(), exported.Data, "export.hcl", atlashcl.Options{HCL: builtintest.Runtime().HCL()})
			c.Assert(err, qt.IsNil)
			declared, found, err := schemaext.FacetAs[*chschema.DesiredColumn](again.Fields[1].Facets, chschema.ColumnKind)
			c.Assert(err, qt.IsNil)
			c.Assert(found, qt.IsTrue)
			c.Assert(declared, qt.DeepEquals, &chschema.DesiredColumn{Codec: test.storage.Codec, TTL: test.storage.TTL})
			reexported, err := atlashclrender.Render(again, options)
			c.Assert(err, qt.IsNil)
			c.Assert(string(reexported.Data), qt.Equals, string(exported.Data))
		})
	}
}

// A value the renderer could not write into the column definition as it is
// is refused, naming the column, rather than declared.
func TestHCLColumnStorage_FailurePath(t *testing.T) {
	for _, test := range []struct{ name, attributes, wantErr string }{
		{name: "an empty codec", attributes: `codec = ""`, wantErr: `(?s).*column body: codec is empty; leave the attribute out.*`},
		{name: "an empty TTL", attributes: `ttl = sql(" ")`, wantErr: `(?s).*column body: ttl is empty; leave the attribute out.*`},
		{name: "a codec with its keyword", attributes: `codec = sql("CODEC(ZSTD(3))")`, wantErr: `(?s).*column body: write the codec list without CODEC\(\.\.\.\).*`},
		{name: "a codec that closes early", attributes: `codec = sql("ZSTD(3)) TTL ts")`, wantErr: `(?s).*column body: codec "ZSTD\(3\)\) TTL ts" ends the column definition at "\)".*`},
		{name: "a codec that does not close", attributes: `codec = sql("ZSTD(3")`, wantErr: `(?s).*column body: codec "ZSTD\(3" does not close its parentheses.*`},
		{name: "a TTL with a line comment", attributes: `ttl = sql("ts + INTERVAL 1 DAY -- note")`, wantErr: `(?s).*column body: ttl ".*" holds "-- note", which would end the column definition.*`},
		{name: "a TTL with a semicolon", attributes: `ttl = sql("ts; DROP TABLE t")`, wantErr: `(?s).*column body: ttl ".*" holds ";", which would end the column definition.*`},
		{name: "a TTL with a top-level comma", attributes: `ttl = sql("ts, x String")`, wantErr: `(?s).*column body: ttl "ts, x String" ends the column definition at ",".*`},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			db, err := atlashcl.ParseWithOptions(t.Context(), columnStorageDocument(test.attributes), "schema.hcl", atlashcl.Options{HCL: builtintest.Runtime().HCL()})

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(err, qt.ErrorIs, schemaext.ErrInvalidValue)
			c.Assert(db, qt.IsNil)
		})
	}
}

// A codec chain is a list, so its commas stay inside the value, where the
// commas of a TTL's function arguments sit inside parentheses.
func TestHCLColumnStorageCommas_HappyPath(t *testing.T) {
	c := qt.New(t)

	db, err := atlashcl.ParseWithOptions(t.Context(), columnStorageDocument(`codec = sql("T64, ZSTD(1)")
    ttl = sql("toStartOfDay(ts, 'UTC') + INTERVAL 1 DAY")`), "schema.hcl", atlashcl.Options{HCL: builtintest.Runtime().HCL()})

	c.Assert(err, qt.IsNil)
	got := must.Must(chschema.Column(db.Fields[1].Facets))
	c.Assert(got, qt.Equals, chschema.ColumnStorage{Codec: "T64, ZSTD(1)", TTL: "toStartOfDay(ts, 'UTC') + INTERVAL 1 DAY"})
}
