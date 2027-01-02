package deporder_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/deporder"
	"ptah.run/internal/tablelookup"
)

// TestTableGraph_OrdersASequenceCreatorFirst derives the edge
// from a nextval default, for a schema nothing finalized, as a read state is:
// t_borrow draws from the sequence t_owner's serial id creates.
func TestTableGraph_OrdersASequenceCreatorFirst(t *testing.T) {
	c := qt.New(t)
	schema := &schemamodel.Database{
		Tables: []schemamodel.Table{
			{StructName: "Borrow", Name: "t_borrow"},
			{StructName: "Owner", Schema: "app", Name: "t_owner"},
		},
		Fields: []schemamodel.Field{
			{StructName: "Borrow", Name: "id", Type: "BIGINT", DefaultExpr: "nextval('app.t_owner_id_seq'::regclass)"},
			{StructName: "Owner", Name: "id", Type: "SERIAL"},
		},
	}

	got := deporder.TableGraph(schema, tablelookup.Scope{}).Dependencies

	c.Assert(got["t_borrow"], qt.DeepEquals, []string{"app.t_owner"})
	c.Assert(got["app.t_owner"], qt.HasLen, 0)
}
