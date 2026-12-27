package goschematogo_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/goschema"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/convert/goschematogo"
)

// optionsSchema is a table with one index of the given type and WITH options.
func optionsSchema(indexType string, options map[string]string) *schemamodel.Database {
	return &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "Doc", Name: "docs", PrimaryKey: []string{"id"}}},
		Fields: []schemamodel.Field{
			{StructName: "Doc", FieldName: "ID", Name: "id", Type: "INTEGER", Primary: true},
			{StructName: "Doc", FieldName: "Body", Name: "body", Type: "TEXT"},
		},
		Indexes: []schemamodel.Index{{StructName: "Doc", Name: "docs_body", Fields: []string{"body"}, Type: indexType, StorageParams: options}},
	}
}

// TestRender_IndexOptions_FailurePath pins that an index's WITH options the
// index directive cannot write are refused rather than left out. Left out,
// the source applied back declares the index without them, and the
// comparator plans a rebuild that drops them, as its "storage parameter
// removed" case in the PostgreSQL index semantics tests shows.
func TestRender_IndexOptions_FailurePath(t *testing.T) {
	tests := []struct {
		name      string
		indexType string
		options   map[string]string
		wantErr   string
	}{
		{name: "a PostgreSQL fillfactor", options: map[string]string{"fillfactor": "70"},
			wantErr: `.*index "docs_body" has WITH options fillfactor, which a Go annotation cannot represent`},
		{name: "several options of a GIN index", indexType: "gin", options: map[string]string{"gin_pending_list_limit": "128", "fastupdate": "off"},
			wantErr: `.*index "docs_body" has WITH options fastupdate, gin_pending_list_limit, which a Go annotation cannot represent`},
		{name: "options of a vector index", indexType: "vector_kmeans_tree", options: map[string]string{"levels": "2"},
			wantErr: `.*index "docs_body" has WITH options levels, which a Go annotation cannot represent`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			files, err := goschematogo.Render(c.Context(), optionsSchema(test.indexType, test.options),
				goschematogo.Options{Annotations: builtintest.Annotations(), SingleFile: true})

			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(files, qt.IsNil)
		})
	}
}

// TestRender_IndexOptions_HappyPath is the control on the refusal: an index
// without options is still written, and reads back the same.
func TestRender_IndexOptions_HappyPath(t *testing.T) {
	tests := []struct {
		name      string
		indexType string
		options   map[string]string
	}{
		{name: "an index without options", indexType: "gin"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			files, err := goschematogo.Render(c.Context(), optionsSchema(test.indexType, test.options),
				goschematogo.Options{Annotations: builtintest.Annotations(), SingleFile: true})
			c.Assert(err, qt.IsNil)
			parsed, err := goschema.ParseSource(builtintest.Annotations(), "schema.go", files[0].Data)

			c.Assert(err, qt.IsNil)
			c.Assert(parsed.Indexes, qt.HasLen, 1)
			c.Assert(parsed.Indexes[0].StorageParams, qt.DeepEquals, test.options)
		})
	}
}

// TestRender_IndexKeyClauses_FailurePath refuses a key the index directive has
// no attribute for: left out, the index a new database gets orders by another
// collation, or YugabyteDB hashes a key that was to be ordered.
func TestRender_IndexKeyClauses_FailurePath(t *testing.T) {
	tests := []struct {
		name string
		part schemamodel.IndexPart
	}{
		{name: "a collation", part: schemamodel.IndexPart{Name: "body", Collation: "C"}},
		{name: "ASC on YugabyteDB", part: schemamodel.IndexPart{Name: "body", Sharding: schemamodel.IndexShardingRange}},
		{name: "HASH on YugabyteDB", part: schemamodel.IndexPart{Name: "body", Sharding: schemamodel.IndexShardingHash}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := optionsSchema("", nil)
			database.Indexes[0].Parts = []schemamodel.IndexPart{test.part}

			files, err := goschematogo.Render(c.Context(), database,
				goschematogo.Options{Annotations: builtintest.Annotations(), SingleFile: true})

			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, `.*index "docs_body" has a key 1 \("body"\) with a COLLATE, a HASH or an ASC of its own, which a Go annotation cannot represent`)
			c.Assert(files, qt.IsNil)
		})
	}
}
