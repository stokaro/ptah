package atlashclrender_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/atlashcl"
	"ptah.run/internal/atlashclrender"
	"ptah.run/internal/builtintest"
)

// TestRender_IndexKeyClauses_AreNamed writes a key whose clause the document
// has no attribute for as its column, as the pinned community binary does, and
// says what it left out. The index read back says that its source cannot state
// the clause, so it asks for no change of the index it was written from.
func TestRender_IndexKeyClauses_AreNamed(t *testing.T) {
	for _, test := range []struct {
		name string
		part schemamodel.IndexPart
		want string
	}{
		{name: "a collation", part: schemamodel.IndexPart{Name: "a", Collation: "C"}, want: "the key a orders by the collation C, .*"},
		{name: "ASC on YugabyteDB", part: schemamodel.IndexPart{Name: "a", Sharding: schemamodel.IndexShardingRange}, want: "the key a is ordered by ASC, .*"},
		{name: "HASH on YugabyteDB", part: schemamodel.IndexPart{Name: "a", Sharding: schemamodel.IndexShardingHash}, want: "the key a is a HASH key, .*"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := &schemamodel.Database{
				Tables:  []schemamodel.Table{{StructName: "T", Name: "t"}},
				Fields:  []schemamodel.Field{{StructName: "T", Name: "a", Type: "TEXT", Nullable: true}},
				Indexes: []schemamodel.Index{{StructName: "T", Name: "i", TableName: "t", Fields: []string{"a"}, Parts: []schemamodel.IndexPart{test.part}}},
			}

			rendered, err := atlashclrender.Render(database, atlashclrender.Options{HCL: builtintest.Runtime().HCL()})

			c.Assert(err, qt.IsNil)
			c.Assert(string(rendered.Data), qt.Contains, "columns = [column.a]")
			c.Assert(rendered.Diagnostics, qt.HasLen, 1)
			c.Assert(rendered.Diagnostics[0].Message, qt.Matches, test.want)
			parsed, err := atlashcl.ParseWithOptions(t.Context(), rendered.Data, "schema.hcl", atlashcl.Options{HCL: builtintest.Runtime().HCL()})
			c.Assert(err, qt.IsNil)
			c.Assert(parsed.Indexes, qt.HasLen, 1)
			c.Assert(parsed.Indexes[0].Unstated, qt.Equals, schemamodel.UnstatedIndexClauses())
		})
	}
}
