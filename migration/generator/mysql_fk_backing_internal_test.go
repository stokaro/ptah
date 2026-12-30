package generator

// White-box testing required: the public generator cannot isolate the cost
// of the unexported backing-index simulation from parsing and planning.

import (
	"fmt"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
)

func BenchmarkMySQLBackingIndexRemovals(b *testing.B) {
	current := &catalog.Database{}
	var nodes []ast.Node
	for i := range 400 {
		table := fmt.Sprintf("child_%d", i)
		for _, name := range []string{"support", "extra"} {
			current.Indexes = append(current.Indexes, catalog.Index{TableName: table, Name: name, Columns: []string{"parent_id"}})
		}
		current.Constraints = append(current.Constraints, catalog.Constraint{TableName: table, Name: "fk_" + table, Type: "FOREIGN KEY", ColumnName: "parent_id"})
		nodes = append(nodes, &ast.DropIndexNode{Table: table, Name: "extra"})
	}
	c := qt.New(b)
	for b.Loop() {
		c.Assert(addMySQLFamilyForeignKeyBackingIndexRemovals(&difftypes.SchemaDiff{}, &difftypes.SchemaDiff{}, current, "mysql", nodes), qt.IsNil)
	}
}
