package atlashclrender_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/atlashcl"
	"ptah.run/internal/atlashclrender"
	"ptah.run/internal/builtintest"
)

// commentedDisabledConstraints is a SQL Server table whose CHECK and foreign
// key are disabled and carry a comment, which their Atlas blocks have no room
// for, so each is written as a constraint block.
func commentedDisabledConstraints() *schemamodel.Database {
	return &schemamodel.Database{
		Tables: []schemamodel.Table{
			{StructName: "Parent", Name: "parent", Schema: "dbo", PrimaryKey: []string{"id"}},
			{StructName: "Child", Name: "child", Schema: "dbo", PrimaryKey: []string{"id"}},
		},
		Fields: []schemamodel.Field{
			{StructName: "Parent", Name: "id", Type: "INT", Primary: true},
			{StructName: "Child", Name: "id", Type: "INT", Primary: true},
			{StructName: "Child", Name: "n", Type: "INT", Nullable: true},
			{StructName: "Child", Name: "parent_id", Type: "INT", Nullable: true},
		},
		Constraints: []schemamodel.Constraint{
			{
				StructName: "Child", Table: "dbo.child", Name: "ck_n", Type: "CHECK", CheckExpression: "n > 0",
				Comment: "positive", Disabled: true,
			},
			{
				StructName: "Child", Table: "dbo.child", Name: "fk_parent", Type: "FOREIGN KEY", Columns: []string{"parent_id"},
				ForeignTable: "dbo.parent", ForeignColumns: []string{"id"}, Comment: "owner", Disabled: true,
			},
		},
	}
}

// TestRender_DisabledConstraintBlock_HappyPath writes `disabled` in a
// constraint block and reads it back, with no diagnostic. Read back enabled,
// a plan from the export to the database it came from enables each one,
// which fails with error 547 on a row the constraint refuses.
func TestRender_DisabledConstraintBlock_HappyPath(t *testing.T) {
	c := qt.New(t)

	result, err := atlashclrender.RenderInspected(commentedDisabledConstraints(), "dbo",
		atlashclrender.Options{HCL: builtintest.Runtime().HCL(), Dialect: "sqlserver"})

	c.Assert(err, qt.IsNil)
	c.Assert(result.Diagnostics, qt.HasLen, 0)
	c.Assert(string(result.Data), qt.Contains, "  constraint \"ck_n\" {\n    type = \"CHECK\"\n    check = \"n > 0\"\n    comment = \"positive\"\n    disabled = true\n  }")
	read, err := atlashcl.Parse(c.Context(), result.Data, "schema.hcl")
	c.Assert(err, qt.IsNil)
	states := make(map[string]bool, len(read.Constraints))
	for _, constraint := range read.Constraints {
		states[constraint.Name] = constraint.Disabled
	}
	c.Assert(states, qt.DeepEquals, map[string]bool{"ck_n": true, "fk_parent": true})
}
