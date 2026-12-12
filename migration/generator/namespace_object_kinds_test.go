package generator_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/ast"
	"ptah.run/core/platform"
)

// objectStatements is [holderAndViewStatements] with each sequence and
// function created or dropped as `<action> sequence <schema>.<name>` or
// `<action> function <name>`, and each column added or dropped as `add column
// <name>` or `drop column <name>`, in plan order.
func objectStatements(nodes []ast.Node) []string {
	var statements []string
	for _, node := range nodes {
		statements = append(statements, holderAndViewStatements([]ast.Node{node})...)
		switch node := node.(type) {
		case *ast.CreateSequenceNode:
			statements = append(statements, "create sequence "+node.Schema+"."+node.Name)
		case *ast.DropSequenceNode:
			statements = append(statements, "drop sequence "+node.Schema+"."+node.Name)
		case *ast.CreateFunctionNode:
			statements = append(statements, "create function "+node.Name)
		case *ast.DropFunctionNode:
			statements = append(statements, "drop function "+node.Name)
		case *ast.AlterTableNode:
			for _, operation := range node.Operations {
				switch operation := operation.(type) {
				case *ast.AddColumnOperation:
					statements = append(statements, "add column "+operation.Column.Name)
				case *ast.DropColumnOperation:
					statements = append(statements, "drop column "+operation.ColumnName)
				}
			}
		}
	}
	return statements
}

// heldBesideU is the catalog of the table u, with a key id and a column n,
// and of views, sequences and functions.
func heldBesideU(views []catalog.View, sequences []catalog.Sequence, functions []catalog.Function) *catalog.Database {
	held := keyedTables("u")
	held.Views, held.Sequences, held.Functions = views, sequences, functions
	return held
}

// TestSQLServerSynonymReplacingAnObjectOfItsName_HappyPath replaces a view, a
// sequence or a function s with a synonym s, which SQL Server keeps in one
// namespace of the schema with them (k1, k3, k5), and the rollback replaces
// the synonym with the object (k2, k4, k6). Each direction drops the object
// that holds the name before it creates the one that takes it. Measured on
// SQL Server 2025, each create placed ahead of the drop fails with error
// 2714, and CREATE OR ALTER FUNCTION beside the synonym fails too.
func TestSQLServerSynonymReplacingAnObjectOfItsName_HappyPath(t *testing.T) {
	tests := []struct {
		name      string
		views     []catalog.View
		sequences []catalog.Sequence
		functions []catalog.Function
		forward   []string
		rollback  []string
	}{
		{
			name:     "k1, k2: a view",
			views:    []catalog.View{{Schema: "dbo", Name: "s", Body: "SELECT id FROM dbo.u"}},
			forward:  []string{"drop view dbo.s", "create synonym .s"},
			rollback: []string{"drop synonym .s", "create view dbo.s"},
		},
		{
			name:      "k3, k4: a sequence",
			sequences: []catalog.Sequence{{Schema: "dbo", Name: "s", DataType: "bigint", Start: new(int64(1))}},
			forward:   []string{"drop sequence dbo.s", "create synonym .s"},
			rollback:  []string{"drop synonym .s", "create sequence dbo.s"},
		},
		{
			name:      "k5, k6: a function",
			functions: []catalog.Function{{Schema: "dbo", Name: "s", Returns: "int", Language: "sql", Body: "BEGIN RETURN 1 END"}},
			forward:   []string{"drop function dbo.s", "create synonym .s"},
			rollback:  []string{"drop synonym .s", "create function dbo.s"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			plan := planBothWays(c, platform.SQLServer, synonymsOf(keyedDeclaration("u"), "s"), heldBesideU(test.views, test.sequences, test.functions))

			c.Assert(objectStatements(plan.Forward.Nodes), qt.DeepEquals, test.forward)
			c.Assert(objectStatements(plan.Reverse.Nodes), qt.DeepEquals, test.rollback)
		})
	}
}
