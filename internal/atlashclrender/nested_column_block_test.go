package atlashclrender_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/atlashclrender"
	"ptah.run/internal/builtintest"
)

// TestRender_NestedColumnBlocksCloseAtTheirOwnIndent pins the layout of the
// blocks a column holds: the closing brace of an as or identity block sits at
// the indent of the line that opened it, and the column's own brace follows
// one level out. Written at the column's indent, the document still parses,
// so only a test of the text sees it.
func TestRender_NestedColumnBlocksCloseAtTheirOwnIndent(t *testing.T) {
	tests := []struct {
		name  string
		field schemamodel.Field
		want  string
	}{
		{
			name:  "as",
			field: schemamodel.Field{StructName: "T", Name: "m", Type: "integer", GeneratedExpression: "a + 1", GeneratedKind: "STORED"},
			want:  "    as {\n      expr = \"a + 1\"\n      type = \"STORED\"\n    }\n  }\n",
		},
		{
			name:  "identity",
			field: schemamodel.Field{StructName: "T", Name: "id", Type: "bigint", IdentityGeneration: "ALWAYS", IdentityStart: "10"},
			want:  "    identity {\n      generated = \"ALWAYS\"\n      start = 10\n    }\n  }\n",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db := &schemamodel.Database{
				Tables: []schemamodel.Table{{StructName: "T", Name: "t"}},
				Fields: []schemamodel.Field{test.field},
			}
			schemamodel.Finalize(db)

			rendered, err := atlashclrender.Render(db, atlashclrender.Options{HCL: builtintest.Runtime().HCL()})

			c.Assert(err, qt.IsNil)
			c.Assert(string(rendered.Data), qt.Contains, test.want)
		})
	}
}
