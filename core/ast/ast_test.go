package ast_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
)

// TestVisitorInterface_HappyPath tests that the visitor interface works correctly
func TestVisitorInterface_HappyPath(t *testing.T) {
	tests := []struct {
		name         string
		node         ast.Node
		expectedCall string
	}{
		{
			name:         "CreateTableNode",
			node:         &ast.CreateTableNode{Name: "users"},
			expectedCall: "CreateTable:users",
		},
		{
			name:         "AlterTableNode",
			node:         &ast.AlterTableNode{Name: "users"},
			expectedCall: "AlterTable:users",
		},
		{
			name:         "ColumnNode",
			node:         &ast.ColumnNode{Name: "id"},
			expectedCall: "Column:id",
		},
		{
			name:         "ConstraintNode",
			node:         &ast.ConstraintNode{Name: "pk_users"},
			expectedCall: "Constraint:pk_users",
		},
		{
			name:         "IndexNode",
			node:         &ast.IndexNode{Name: "idx_users_email"},
			expectedCall: "Index:idx_users_email",
		},
		{
			name:         "DropIndexNode",
			node:         &ast.DropIndexNode{Name: "idx_users_email"},
			expectedCall: "DropIndex:idx_users_email",
		},
		{
			name:         "EnumNode",
			node:         &ast.EnumNode{Name: "status"},
			expectedCall: "Enum:status",
		},
		{
			name:         "CreateTypeNode",
			node:         &ast.CreateTypeNode{Name: "status"},
			expectedCall: "CreateType:status",
		},
		{
			name:         "AlterTypeNode",
			node:         &ast.AlterTypeNode{Name: "status"},
			expectedCall: "AlterType:status",
		},
		{
			name:         "CommentNode",
			node:         &ast.CommentNode{Text: "This is a comment"},
			expectedCall: "Comment:This is a comment",
		},
		{
			name:         "UpsertNode",
			node:         &ast.UpsertNode{Table: "users"},
			expectedCall: "Upsert:users",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			visitor := &MockVisitor{}
			err := tt.node.Accept(visitor)

			c.Assert(err, qt.IsNil)
			c.Assert(visitor.VisitedNodes, qt.DeepEquals, []string{tt.expectedCall})
		})
	}
}

// TestVisitorInterface_ErrorPath tests error propagation in visitor pattern
func TestVisitorInterface_ErrorPath(t *testing.T) {
	tests := []struct {
		name string
		node ast.Node
	}{
		{
			name: "CreateTableNode",
			node: &ast.CreateTableNode{Name: "users"},
		},
		{
			name: "AlterTableNode",
			node: &ast.AlterTableNode{Name: "users"},
		},
		{
			name: "ColumnNode",
			node: &ast.ColumnNode{Name: "id"},
		},
		{
			name: "ConstraintNode",
			node: &ast.ConstraintNode{Name: "pk_users"},
		},
		{
			name: "IndexNode",
			node: &ast.IndexNode{Name: "idx_users_email"},
		},
		{
			name: "DropIndexNode",
			node: &ast.DropIndexNode{Name: "idx_users_email"},
		},
		{
			name: "EnumNode",
			node: &ast.EnumNode{Name: "status"},
		},
		{
			name: "CreateTypeNode",
			node: &ast.CreateTypeNode{Name: "status"},
		},
		{
			name: "AlterTypeNode",
			node: &ast.AlterTypeNode{Name: "status"},
		},
		{
			name: "CommentNode",
			node: &ast.CommentNode{Text: "This is a comment"},
		},
		{
			name: "UpsertNode",
			node: &ast.UpsertNode{Table: "users"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			visitor := &MockVisitor{ReturnError: true}
			err := tt.node.Accept(visitor)

			c.Assert(err, qt.IsNotNil)
			c.Assert(err.Error(), qt.Equals, "mock error")
		})
	}
}

func TestStatementList_Accept_HappyPath(t *testing.T) {
	c := qt.New(t)

	visitor := &MockVisitor{}
	statements := []ast.Node{
		&ast.CreateTableNode{Name: "users"},
		&ast.IndexNode{Name: "idx_users"},
		&ast.CommentNode{Text: "test comment"},
	}

	sl := &ast.StatementList{Statements: statements}
	err := sl.Accept(visitor)

	c.Assert(err, qt.IsNil)
	c.Assert(visitor.VisitedNodes, qt.DeepEquals, []string{
		"CreateTable:users",
		"Index:idx_users",
		"Comment:test comment",
	})
}

func TestStatementList_Accept_ErrorPath(t *testing.T) {
	c := qt.New(t)

	visitor := &MockVisitor{ReturnError: true}
	statements := []ast.Node{
		&ast.CreateTableNode{Name: "users"},
		&ast.IndexNode{Name: "idx_users"},
	}

	sl := &ast.StatementList{Statements: statements}
	err := sl.Accept(visitor)

	c.Assert(err, qt.IsNotNil)
	c.Assert(err.Error(), qt.Contains, "error visiting statement")
	c.Assert(visitor.VisitedNodes, qt.DeepEquals, []string{"CreateTable:users"})
}

func TestStatementList_Accept_EmptyList(t *testing.T) {
	c := qt.New(t)

	visitor := &MockVisitor{}
	sl := &ast.StatementList{Statements: make([]ast.Node, 0)}

	err := sl.Accept(visitor)

	c.Assert(err, qt.IsNil)
	c.Assert(visitor.VisitedNodes, qt.HasLen, 0)
}

func TestConstraintType_String(t *testing.T) {
	tests := []struct {
		name     string
		ct       ast.ConstraintType
		expected string
	}{
		{
			name:     "PrimaryKeyConstraint",
			ct:       ast.PrimaryKeyConstraint,
			expected: "PRIMARY KEY",
		},
		{
			name:     "UniqueConstraint",
			ct:       ast.UniqueConstraint,
			expected: "UNIQUE",
		},
		{
			name:     "ForeignKeyConstraint",
			ct:       ast.ForeignKeyConstraint,
			expected: "FOREIGN KEY",
		},
		{
			name:     "CheckConstraint",
			ct:       ast.CheckConstraint,
			expected: "CHECK",
		},
		{
			name:     "UnknownConstraint",
			ct:       ast.ConstraintType(999),
			expected: "UNKNOWN",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			result := tt.ct.String()
			c.Assert(result, qt.Equals, tt.expected)
		})
	}
}

func TestHasLiteral(t *testing.T) {
	for _, row := range []struct {
		name  string
		value *ast.DefaultValue
		want  bool
	}{
		{"absent", nil, false}, {"empty", &ast.DefaultValue{}, false},
		{"explicit empty string", &ast.DefaultValue{ValueSet: true}, true},
		{"literal", &ast.DefaultValue{Value: "0"}, true},
		{"expression", &ast.DefaultValue{Expression: "NOW()"}, false},
	} {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(row.value.HasLiteral(), qt.Equals, row.want)
		})
	}
}

func TestForeignKeyRef_ReferencedColumns(t *testing.T) {
	c := qt.New(t)

	single := &ast.ForeignKeyRef{Column: "id"}
	c.Assert(single.ReferencedColumns(), qt.DeepEquals, []string{"id"})

	composite := &ast.ForeignKeyRef{
		Column:  "tenant_id",
		Columns: []string{"tenant_id", "id"},
	}
	c.Assert(composite.ReferencedColumns(), qt.DeepEquals, []string{"tenant_id", "id"})

	var nilRef *ast.ForeignKeyRef
	c.Assert(nilRef.ReferencedColumns(), qt.IsNil)
}

// Test that constraint types are distinct
func TestConstraintType_Distinct(t *testing.T) {
	c := qt.New(t)

	types := map[ast.ConstraintType]bool{
		ast.PrimaryKeyConstraint: true,
		ast.UniqueConstraint:     true,
		ast.ForeignKeyConstraint: true,
		ast.CheckConstraint:      true,
	}

	c.Assert(types, qt.HasLen, 4)
}
