package schemaprep_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/schemaprep"
)

func TestTableMembers_MixedOwnersPreserveOrder(t *testing.T) {
	c := qt.New(t)
	a := schemamodel.Table{StructName: "A", Schema: "app", Name: "users"}
	b := schemamodel.Table{StructName: "B", Schema: "audit", Name: "users"}
	fields := []schemamodel.Field{{StructName: "A"}, {StructName: "B"}, {StructName: "A"}}
	constraints := []schemamodel.Constraint{
		{StructName: "A"},
		{StructName: "B", Table: "app.users"},
		{StructName: "A", Table: "audit.users"},
		{StructName: "A"},
	}
	members := schemaprep.IndexTableMembers(fields, constraints)
	c.Assert(members.Fields(a), qt.DeepEquals, []int{0, 2})
	c.Assert(members.Fields(b), qt.DeepEquals, []int{1})
	c.Assert(members.Constraints(a), qt.DeepEquals, []int{0, 1, 3})
	c.Assert(members.Constraints(b), qt.DeepEquals, []int{2})
}
