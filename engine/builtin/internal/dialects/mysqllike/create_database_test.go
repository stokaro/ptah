package mysqllike_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
)

// TestVisitNode_CreateDatabaseAttributes renders the default character set
// and collation a CREATE DATABASE node carries, as CREATE SCHEMA writes them:
// the SQL reader reads them into the node from a MySQL-family schema file, and
// MySQL and MariaDB take CREATE DATABASE and CREATE SCHEMA as synonyms.
func TestVisitNode_CreateDatabaseAttributes(t *testing.T) {
	tests := []struct {
		name string
		node *ast.CreateDatabaseNode
		want string
	}{
		{name: "neither", node: &ast.CreateDatabaseNode{Name: "app"}, want: "CREATE DATABASE `app`;\n"},
		{
			name: "both",
			node: &ast.CreateDatabaseNode{Name: "app", IfNotExists: true, Charset: "latin1", Collate: "latin1_bin"},
			want: "CREATE DATABASE IF NOT EXISTS `app` DEFAULT CHARACTER SET latin1 COLLATE latin1_bin;\n",
		},
		{
			name: "a collation alone",
			node: &ast.CreateDatabaseNode{Name: "app", Collate: "utf8mb4_bin"},
			want: "CREATE DATABASE `app` COLLATE utf8mb4_bin;\n",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			r := newRenderer("mariadb")

			c.Assert(r.VisitNode(test.node), qt.IsNil)
			c.Assert(r.Output(), qt.Equals, test.want)
		})
	}
}
