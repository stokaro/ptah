package astbuilder_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/core/astbuilder"
	"ptah.run/engine/builtin"
)

func TestCompositeForeignKeyBuilders(t *testing.T) {
	columns := []string{"product_id", "variant_id"}
	key := astbuilder.NewTable("items").Column("product_id", "INTEGER").End().Column("variant_id", "INTEGER").End().
		CompositeForeignKey("item_variant", columns, "variants", columns).OnDelete("RESTRICT").End().Build()
	schema := astbuilder.NewSchema().Table("items").Column("product_id", "INTEGER").End().Column("variant_id", "INTEGER").End().
		CompositeForeignKey("item_variant", columns, "variants", columns).OnDelete("RESTRICT").End().End().Build()
	columns[0] = "changed"
	for _, tc := range []struct {
		name string
		node ast.Node
	}{{"standalone", key}, {"schema", schema.Statements[0]}} {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			renderer, err := builtin.NewRenderer("postgres")
			c.Assert(err, qt.IsNil)
			sql, err := renderer.Render(tc.node)
			c.Assert(err, qt.IsNil)
			c.Assert(sql, qt.Contains, `FOREIGN KEY ("product_id", "variant_id") REFERENCES "variants"("product_id", "variant_id") ON DELETE RESTRICT`)
		})
	}
}
