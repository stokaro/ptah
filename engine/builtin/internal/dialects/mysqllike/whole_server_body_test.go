package mysqllike_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
)

// TestVisitNode_QualifiesWhatABodyReadsInItsObjectsDatabase pins the
// statements of a plan over a whole server, whose session selects no
// database: a view named with its database reads its bare relations in that
// database, and a default of a table named with its database reads its bare
// sequence there. Without the qualifier each statement is refused with Error
// 1046 (No database selected) on MySQL 26.10 and MariaDB 12.3.
func TestVisitNode_QualifiesWhatABodyReadsInItsObjectsDatabase(t *testing.T) {
	column := ast.NewColumn("a", "BIGINT")
	column.SetDefaultExpression("NEXTVAL(s)")
	tests := []struct {
		name string
		node ast.Node
		want string
	}{
		{
			name: "a view", node: &ast.CreateViewNode{Name: "app.v", Body: "SELECT id FROM t JOIN u USING (id)"},
			want: "CREATE VIEW `app`.`v` AS\nSELECT id FROM `app`.t JOIN `app`.u USING (id)\n;\n",
		},
		{
			name: "a new table", node: &ast.CreateTableNode{Name: "app.t", Columns: []*ast.ColumnNode{column}},
			want: "CREATE TABLE `app`.`t` (\n  `a` BIGINT DEFAULT (NEXTVAL(`app`.s))\n);\n\n",
		},
		{
			name: "an added column",
			node: &ast.AlterTableNode{Name: "app.t", Operations: []ast.AlterOperation{&ast.AddColumnOperation{Column: column}}},
			want: "ALTER TABLE `app`.`t` ADD COLUMN `a` BIGINT DEFAULT (NEXTVAL(`app`.s));\n\n",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(renderNode(c, test.node), qt.Equals, test.want)
		})
	}
}

// TestVisitNode_KeepsABodyOfOneDatabaseAsDeclared pins the control: a
// statement that names no database runs in a session that selects the
// database, and its body is written as declared.
func TestVisitNode_KeepsABodyOfOneDatabaseAsDeclared(t *testing.T) {
	column := ast.NewColumn("a", "BIGINT")
	column.SetDefaultExpression("NEXTVAL(s)")
	tests := []struct {
		name string
		node ast.Node
		want string
	}{
		{name: "a view", node: &ast.CreateViewNode{Name: "v", Body: "SELECT id FROM t"}, want: "CREATE VIEW `v` AS\nSELECT id FROM t\n;\n"},
		{
			name: "a new table", node: &ast.CreateTableNode{Name: "t", Columns: []*ast.ColumnNode{column}},
			want: "CREATE TABLE `t` (\n  `a` BIGINT DEFAULT (NEXTVAL(s))\n);\n\n",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(renderNode(c, test.node), qt.Equals, test.want)
		})
	}
}
