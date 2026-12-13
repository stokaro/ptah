package parser_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/internal/parser"
)

// TestParser_SQLServerTypeSynonyms reads the SQL-standard spellings SQL
// Server takes for its character and binary types. Each is a type of several
// words, and a parser that knows only character varying stopped at the second
// word and refused the column (stokaro/ptah#7491).
func TestParser_SQLServerTypeSynonyms(t *testing.T) {
	tests := []struct {
		declared string
		want     string
	}{
		{declared: "char varying(20)", want: "char varying(20)"},
		{declared: "CHAR VARYING(max)", want: "CHAR VARYING(max)"},
		{declared: "nchar varying(20)", want: "nchar varying(20)"},
		{declared: "national character varying(20)", want: "national character varying(20)"},
		{declared: "national char varying(20)", want: "national char varying(20)"},
		{declared: "national character(5)", want: "national character(5)"},
		{declared: "national char(5)", want: "national char(5)"},
		{declared: "national text", want: "national text"},
		{declared: "binary varying(8)", want: "binary varying(8)"},
	}
	for _, test := range tests {
		t.Run(test.declared, func(t *testing.T) {
			c := qt.New(t)
			statements, err := parser.NewParser(
				"CREATE TABLE t (id int NOT NULL PRIMARY KEY, n "+test.declared+" NULL);", parser.WithDialect(platform.SQLServer)).Parse()
			c.Assert(err, qt.IsNil)
			c.Assert(statements.Statements, qt.HasLen, 1)
			table := statements.Statements[0].(*ast.CreateTableNode)
			c.Assert(table.Columns, qt.HasLen, 2)
			c.Assert(table.Columns[1].Type, qt.Equals, test.want)
			c.Assert(table.Columns[1].Nullable, qt.IsTrue)
		})
	}
}
