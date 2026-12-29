package parser_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
)

func TestParse_ColumnValueConflicts(t *testing.T) {
	for _, row := range []struct{ dialect, definition, want string }{
		{"postgres", "a int REFERENCES p(id) ON DELTE CASCADE", "DELTE"},
		{"sqlite", "a int, FOREIGN KEY (a) REFERENCES p(id) ON TRUNCATE CASCADE", "TRUNCATE"},
		{"postgres", "a int, b int GENERATED ALWAYS AS (a) STORED GENERATED ALWAYS AS (a+1) STORED", "column b"},
		{"postgres", "a int, b int GENERATED ALWAYS AS (a) STORED DEFAULT 1", "column b"},
		{"postgres", "a int, b int DEFAULT 1 GENERATED ALWAYS AS (a) STORED", "column b"},
		{"sqlite", "a int, b int DEFAULT 1 AS (a)", "column b"},
		{"postgres", "a int NOT NULL NULL", "column a"},
		{"postgres", "a int NULL NOT NULL", "column a"},
		{"sqlserver", "min int, KEYY k (min)", "misspelled"},
		{"mysql", "a varchar(10) DEFAULT _utf16'ab'", "_utf16"},
		{"mariadb", "a varchar(10) DEFAULT _latin1'é'", "_latin1"},
	} {
		t.Run(row.definition, func(t *testing.T) {
			c := qt.New(t)
			list, err := parseDialect(c, row.dialect, "CREATE TABLE stats ("+row.definition+");")
			c.Assert(err, qt.ErrorMatches, "(?is).*"+row.want+".*")
			c.Assert(list, qt.IsNil)
		})
	}
}

func TestParse_DialectColumnClauses(t *testing.T) {
	for _, row := range []struct {
		dialect, definition string
		nullable            bool
	}{
		{"mysql", "a int NOT NULL NULL", true},
		{"sqlite", "a int NOT NULL NULL", false},
		{"sqlserver", "max int, note nvarchar(max), v varchar(MAX), b varbinary(max)", true},
		{"cockroachdb", `a text, UNIQUE INDEX "t_key" (a)`, true},
		{"mysql", `a int, UNIQUE KEY "uq" (a)`, true},
		{"mysql", `a text, FULLTEXT KEY "ft" (a)`, true},
		{"mysql", `a int, FOREIGN KEY "fk" (a) REFERENCES p(id)`, true},
	} {
		t.Run(row.definition, func(t *testing.T) {
			c := qt.New(t)
			list, err := parseDialect(c, row.dialect, "CREATE TABLE stats ("+row.definition+");")
			c.Assert(err, qt.IsNil)
			table, ok := list.Statements[0].(*ast.CreateTableNode)
			c.Assert(ok, qt.IsTrue)
			c.Assert(table.Columns[0].Nullable, qt.Equals, row.nullable)
		})
	}
}
