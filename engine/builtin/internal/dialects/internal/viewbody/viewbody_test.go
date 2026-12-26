package viewbody_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/engine/builtin/internal/dialects/internal/viewbody"
)

func TestText(t *testing.T) {
	const checked = "SELECT id FROM t\nWITH CHECK OPTION"
	tests := []struct {
		name    string
		dialect string
		body    string
		plain   bool
		local   bool
		want    string
	}{
		{name: "no semicolon", dialect: "oracle", body: " SELECT id FROM t\n", want: checked},
		{name: "a semicolon", dialect: "oracle", body: "SELECT id FROM t;", want: checked},
		{name: "blanks around a semicolon", dialect: "sqlserver", body: "SELECT id FROM t ;\n", want: checked},
		{name: "two semicolons", dialect: "sqlserver", body: "SELECT id FROM t;;", want: checked},
		{name: "a comment after the semicolon", dialect: "oracle", body: "SELECT id FROM t; -- all; rows", want: "SELECT id FROM t -- all; rows\nWITH CHECK OPTION"},
		{name: "a semicolon in a string", dialect: "mysql", body: "SELECT id FROM t WHERE a = ';'", want: "SELECT id FROM t WHERE a = ';'\nWITH CHECK OPTION"},
		{name: "a semicolon in a quoted literal", dialect: "oracle", body: "SELECT id FROM t WHERE a = q'[;]'", want: "SELECT id FROM t WHERE a = q'[;]'\nWITH CHECK OPTION"},
		{name: "a local check", dialect: "postgres", body: "SELECT id FROM t;", local: true, want: "SELECT id FROM t\nWITH LOCAL CHECK OPTION"},
		{name: "no check option", dialect: "oracle", body: "SELECT id FROM t;", plain: true, want: "SELECT id FROM t;"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			node := &ast.CreateViewNode{Name: "v", WithCheck: !test.plain, LocalCheck: test.local}
			c.Assert(viewbody.Text(test.body, node, test.dialect), qt.Equals, test.want)
		})
	}
}
