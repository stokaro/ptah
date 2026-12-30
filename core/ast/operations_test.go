package ast_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
)

var (
	_ ast.AlterOperation = (*ast.AddColumnOperation)(nil)
	_ ast.AlterOperation = (*ast.DropColumnOperation)(nil)
	_ ast.AlterOperation = (*ast.ModifyColumnOperation)(nil)
	_ ast.AlterOperation = (*ast.AddConstraintOperation)(nil)
	_ ast.AlterOperation = (*ast.DropConstraintOperation)(nil)
	_ ast.AlterOperation = (*ast.RenameColumnOperation)(nil)
	_ ast.AlterOperation = (*ast.RenameTableOperation)(nil)
)

func TestColumnProperties_Any(t *testing.T) {
	c := qt.New(t)
	c.Assert(ast.ColumnProperties{}.Any(), qt.IsFalse)
	c.Assert(ast.ColumnProperties{Default: true}.Any(), qt.IsTrue)
	c.Assert(ast.ColumnProperties{Nullability: true}.Any(), qt.IsTrue)
	c.Assert(ast.ColumnProperties{Type: true}.Any(), qt.IsTrue)
}

// Test AddConstraintOperation with foreign key constraint
func TestAddConstraintOperation_ForeignKey(t *testing.T) {
	c := qt.New(t)

	fkRef := &ast.ForeignKeyRef{
		Table:  "users",
		Column: "id",
		Name:   "fk_posts_user",
	}
	constraint := ast.NewForeignKeyConstraint("fk_posts_user", []string{"user_id"}, fkRef)
	op := &ast.AddConstraintOperation{Constraint: constraint}

	call := singleCall(c, op)

	c.Assert(call.node, qt.Equals, any(op))
	c.Assert(call.node, qt.Not(qt.Equals), any(constraint))

	// Verify the constraint properties are preserved
	c.Assert(op.Constraint.Name, qt.Equals, "fk_posts_user")
	c.Assert(op.Constraint.Type, qt.Equals, ast.ForeignKeyConstraint)
	c.Assert(op.Constraint.Columns, qt.DeepEquals, []string{"user_id"})
	c.Assert(op.Constraint.Reference, qt.Equals, fkRef)
}

// Test AddColumnOperation with complex column
func TestAddColumnOperation_ComplexColumn(t *testing.T) {
	c := qt.New(t)

	column := ast.NewColumn("user_id", "INTEGER").
		SetNotNull().
		SetForeignKey("users", "id", "fk_user").
		SetComment("Foreign key to users table")

	op := &ast.AddColumnOperation{Column: column}

	call := singleCall(c, op)

	c.Assert(call.node, qt.Equals, any(op))

	// Verify the column properties are preserved
	c.Assert(op.Column.Name, qt.Equals, "user_id")
	c.Assert(op.Column.Type, qt.Equals, "INTEGER")
	c.Assert(op.Column.Nullable, qt.IsFalse)
	c.Assert(op.Column.ForeignKey, qt.IsNotNil)
	c.Assert(op.Column.Comment, qt.Equals, "Foreign key to users table")
}

// Test ModifyColumnOperation with complex column
func TestModifyColumnOperation_ComplexColumn(t *testing.T) {
	c := qt.New(t)

	column := ast.NewColumn("status", "VARCHAR(20)").
		SetNotNull().
		SetDefault("'active'").
		SetCheck("status IN ('active', 'inactive', 'pending')").
		SetComment("User status")

	op := &ast.ModifyColumnOperation{Column: column}

	call := singleCall(c, op)

	c.Assert(call.node, qt.Equals, any(op))

	// Verify the column properties are preserved
	c.Assert(op.Column.Name, qt.Equals, "status")
	c.Assert(op.Column.Type, qt.Equals, "VARCHAR(20)")
	c.Assert(op.Column.Nullable, qt.IsFalse)
	c.Assert(op.Column.Default, qt.IsNotNil)
	c.Assert(op.Column.Default.Value, qt.Equals, "'active'")
	c.Assert(op.Column.Check, qt.Equals, "status IN ('active', 'inactive', 'pending')")
	c.Assert(op.Column.Comment, qt.Equals, "User status")
}

// TestAlterOperations_NilColumn pins that Accept reads nothing off the
// operation it hands over. An operation carrying no column reaches the visitor
// intact, and what a missing column means is the visitor's answer to give.
func TestAlterOperations_NilColumn(t *testing.T) {
	c := qt.New(t)

	addOp := &ast.AddColumnOperation{Column: nil}
	modifyOp := &ast.ModifyColumnOperation{Column: nil}

	c.Assert(singleCall(c, addOp).node, qt.Equals, any(addOp))
	c.Assert(singleCall(c, modifyOp).node, qt.Equals, any(modifyOp))
}
