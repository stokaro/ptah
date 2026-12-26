package atlashclrender_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/atlashcl"
	"ptah.run/internal/atlashclrender"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/indexkey"
)

// TestRender_IndexKeyClauses writes a key whose clause the `on` block has no
// attribute for as the text of the key, and loses nothing: the document read
// back for the engine holds the key it was written from. What an attribute
// states stays in the attribute.
func TestRender_IndexKeyClauses(t *testing.T) {
	for _, test := range []struct {
		name, dialect, want string
		part                schemamodel.IndexPart
	}{
		{name: "a collation", dialect: "postgres", want: `expr = "\"a\" COLLATE \"C\""`, part: schemamodel.IndexPart{Name: "a", Collation: "C"}},
		{name: "a collation of an expression", dialect: "postgres", want: `expr = "(lower(a)) COLLATE \"C\""`,
			part: schemamodel.IndexPart{Expr: "lower(a)", Collation: "C"}},
		{name: "a collation beside every attribute", dialect: "postgres", want: `expr = "\"a\" COLLATE \"C\""`,
			part: schemamodel.IndexPart{Name: "a", Collation: "C", Operator: "text_pattern_ops", Desc: true, NullsOrder: "LAST"}},
		{name: "ASC on YugabyteDB", dialect: "yugabytedb", want: `expr = "\"a\" ASC"`, part: schemamodel.IndexPart{Name: "a", Sharding: "RANGE"}},
		{name: "HASH on YugabyteDB", dialect: "yugabytedb", want: `expr = "\"a\" HASH"`, part: schemamodel.IndexPart{Name: "a", Sharding: "HASH"}},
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
			c.Assert(rendered.Diagnostics, qt.HasLen, 0)
			c.Assert(string(rendered.Data), qt.Contains, test.want)
			parsed, err := atlashcl.ParseWithOptions(t.Context(), rendered.Data, "schema.hcl", atlashcl.Options{HCL: builtintest.Runtime().HCL()})
			c.Assert(err, qt.IsNil)
			c.Assert(parsed.Indexes, qt.HasLen, 1)
			c.Assert(indexkey.ReadTexts(parsed.Indexes, test.dialect)[0].Parts, qt.DeepEquals, []schemamodel.IndexPart{test.part})
			again, err := atlashclrender.Render(parsed, atlashclrender.Options{HCL: builtintest.Runtime().HCL()})
			c.Assert(err, qt.IsNil)
			c.Assert(string(again.Data), qt.Equals, string(rendered.Data))
		})
	}
}
