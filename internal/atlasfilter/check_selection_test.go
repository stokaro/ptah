package atlasfilter_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/atlasfilter"
)

func TestScopeGenerated_ExcludedCheckColumns(t *testing.T) {
	c := qt.New(t)
	schema := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "T", Name: "t"}},
		Fields: []schemamodel.Field{
			{StructName: "T", Name: "a", Type: "int", Check: "a < \"B\"", CheckName: "chk_ab"},
			{StructName: "T", Name: "B", Type: "int"},
			{StructName: "T", Name: "b", Type: "int", Check: "b > 0"},
		},
		Constraints: []schemamodel.Constraint{
			{StructName: "T", Table: "t", Type: "CHECK", Name: "both", CheckExpression: "\"B\" < b"},
			{StructName: "T", Table: "t", Type: "CHECK", Name: "keep", CheckExpression: "b > 0 AND 'B' <> 'a'"},
		},
	}
	scope := atlasfilter.Scope{Dialect: "postgres", Selections: ownerSelections(), DefaultSchema: "public", Exclude: []string{"t.B"}}
	got, err := atlasfilter.ScopeGenerated(schema, scope)
	c.Assert(err, qt.IsNil)
	c.Assert(got.Fields, qt.HasLen, 2)
	c.Assert(got.Fields[0].Check, qt.Equals, "")
	c.Assert(got.Fields[0].CheckName, qt.Equals, "")
	c.Assert(got.Fields[1].Check, qt.Equals, "b > 0")
	c.Assert(got.Constraints, qt.DeepEquals, schema.Constraints[1:])
	c.Assert(schema.Fields[0].Check, qt.Equals, "a < \"B\"")
}
