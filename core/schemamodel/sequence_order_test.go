package schemamodel_test

import (
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
)

// sequenceBorrowDatabase declares t_borrow, whose id draws with nextval from
// t_owner_id_seq, ahead of t_owner, whose serial id creates that sequence.
func sequenceBorrowDatabase() *schemamodel.Database {
	return &schemamodel.Database{
		Tables: []schemamodel.Table{
			{StructName: "Borrow", Name: "t_borrow"},
			{StructName: "Owner", Name: "t_owner"},
		},
		Fields: []schemamodel.Field{
			{StructName: "Borrow", Name: "id", Type: "BIGINT", DefaultExpr: "nextval('t_owner_id_seq')"},
			{StructName: "Owner", Name: "id", Type: "SERIAL"},
		},
		Dependencies: make(map[string][]string),
	}
}

// Finalize creates the table whose column creates a sequence before a table
// that draws from it, though the drawing table is declared first.
func TestFinalize_CreatesTheSequenceCreatorFirst(t *testing.T) {
	c := qt.New(t)
	database := sequenceBorrowDatabase()

	schemamodel.Finalize(database)

	var order []string
	for _, table := range database.Tables {
		order = append(order, table.QualifiedName())
	}
	c.Assert(database.Dependencies["t_borrow"], qt.DeepEquals, []string{"t_owner"})
	c.Assert(slices.Index(order, "t_owner") < slices.Index(order, "t_borrow"), qt.IsTrue, qt.Commentf("order: %v", order))
}
