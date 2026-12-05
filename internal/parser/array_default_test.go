package parser_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/core/platform"
)

// A default written as an array literal is the form ClickHouse's SHOW CREATE
// TABLE prints for an Array column, and it is read whole: a comma inside the
// brackets is the literal's, and the comma after them ends the column. The
// column after it is read as the table's third.
func TestParse_ArrayDefault_HappyPath(t *testing.T) {
	rows := []struct {
		name           string
		column         string
		wantExpression string
	}{
		{name: "the literal SHOW CREATE TABLE prints", column: "tags Array(String) DEFAULT ['a', 'b']", wantExpression: "['a', 'b']"},
		{name: "a literal without spaces", column: "tags Array(String) DEFAULT ['a','b']", wantExpression: "['a','b']"},
		{name: "an empty literal", column: "tags Array(String) DEFAULT []", wantExpression: "[]"},
		{name: "arrays inside the literal", column: "n Array(Array(UInt8)) DEFAULT [[1, 2], [3]]", wantExpression: "[[1, 2], [3]]"},
		{name: "tuples inside the literal", column: "p Array(Tuple(UInt8, String)) DEFAULT [(1, 'x'), (2, 'y')]", wantExpression: "[(1, 'x'), (2, 'y')]"},
		{name: "a call inside the literal", column: "tags Array(String) DEFAULT [concat('a', 'b'), 'c']", wantExpression: "[concat('a', 'b'), 'c']"},
		{name: "a comment after the literal", column: "tags Array(String) DEFAULT [] COMMENT 'x'", wantExpression: "[]"},
		{name: "an operator after the literal", column: "tags Array(String) DEFAULT ['a'] || ['b']", wantExpression: "['a'] || ['b']"},
		{name: "a literal after an operator", column: "ok UInt8 DEFAULT tags = ['a', 'b']", wantExpression: "tags = ['a', 'b']"},
		{name: "comments inside the literal", column: "tags Array(String) DEFAULT [ 'a', -- c\n /* d */ 'b' ]", wantExpression: "[ 'a', 'b' ]"},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			statements, err := parseDialect(c, platform.ClickHouse,
				"CREATE TABLE t (id UInt64, "+row.column+", z UInt8) ENGINE = MergeTree ORDER BY id;")

			c.Assert(err, qt.IsNil)
			table, ok := statements.Statements[0].(*ast.CreateTableNode)
			c.Assert(ok, qt.IsTrue, qt.Commentf("got %T", statements.Statements[0]))
			c.Assert(table.Columns, qt.HasLen, 3)
			c.Assert(table.Columns[1].Default, qt.IsNotNil)
			c.Assert(table.Columns[1].Default.Expression, qt.Equals, row.wantExpression)
			c.Assert(table.Columns[1].Default.Value, qt.Equals, "")
			c.Assert(table.Columns[2].Name, qt.Equals, "z")
		})
	}
}

// An array literal that does not close is refused at its opening bracket, and
// one that a parenthesis closes is refused at that parenthesis. A closing
// bracket outside any group ends an operator default, so the table refuses it
// as the next element.
func TestParse_ArrayDefault_FailurePath(t *testing.T) {
	rows := []struct {
		name    string
		sql     string
		wantErr string
	}{
		{
			name:    "a literal the input ends in",
			sql:     "CREATE TABLE t (id UInt64, tags Array(String) DEFAULT ['a', 'b'",
			wantErr: `line 1, column 55: expected default value: unterminated array literal in default`,
		},
		{
			name:    "a literal a semicolon ends",
			sql:     "CREATE TABLE t (id UInt64, tags Array(String) DEFAULT ['a';",
			wantErr: `line 1, column 55: expected default value: unterminated array literal in default`,
		},
		{
			name:    "a literal a parenthesis closes",
			sql:     "CREATE TABLE t (id UInt64, tags Array(String) DEFAULT ['a', 'b') ENGINE = MergeTree ORDER BY id;",
			wantErr: `line 1, column 64: expected default value: \) closes a group the array literal in the default opened with another bracket`,
		},
		{
			name:    "a group inside a literal a bracket closes",
			sql:     "CREATE TABLE t (id UInt64, tags Array(String) DEFAULT ['a', ('b']) ENGINE = MergeTree ORDER BY id;",
			wantErr: `line 1, column 65: expected default value: \] closes a group the array literal in the default opened with another bracket`,
		},
		{
			name:    "a closing bracket after an operator default",
			sql:     "CREATE TABLE t (id UInt64, n UInt8 DEFAULT 1 + 2], z UInt8) ENGINE = MergeTree ORDER BY id;",
			wantErr: `line 1, column 49: expected ',' or '\)' after table element`,
		},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			statements, err := parseDialect(c, platform.ClickHouse, row.sql)

			c.Assert(err, qt.ErrorMatches, row.wantErr)
			c.Assert(statements, qt.IsNil)
		})
	}
}

// A dialect whose grammar declares no array defaults refuses a DEFAULT that
// opens with a bracket, where the bracket stands, and a document read with no
// dialect takes the literal as ClickHouse prints it.
func TestParse_ArrayDefault_ByDialect(t *testing.T) {
	const sql = "CREATE TABLE t (id integer, tags integer[] DEFAULT [1, 2]);"
	for _, dialect := range []string{platform.Postgres, platform.MySQL} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)

			_, err := parseDialect(c, dialect, sql)

			c.Assert(err, qt.ErrorMatches, `line 1, column 52: expected default value: `+dialect+` has no array literal written in brackets`)
		})
	}
	t.Run("no dialect", func(t *testing.T) {
		c := qt.New(t)

		statements, err := parseDialect(c, "", sql)

		c.Assert(err, qt.IsNil)
		table, ok := statements.Statements[0].(*ast.CreateTableNode)
		c.Assert(ok, qt.IsTrue, qt.Commentf("got %T", statements.Statements[0]))
		c.Assert(table.Columns[1].Default.Expression, qt.Equals, "[1, 2]")
	})
}

// The PostgreSQL family reads an ARRAY[...] constructor in a default, and a
// document read with no dialect takes it too.
func TestParse_ArrayConstructorDefault_HappyPath(t *testing.T) {
	const sql = "CREATE TABLE t (id integer, tags integer[] DEFAULT ARRAY[1, 2]);"
	for _, dialect := range []string{platform.Postgres, platform.CockroachDB, platform.YugabyteDB, ""} {
		t.Run("dialect "+dialect, func(t *testing.T) {
			c := qt.New(t)

			statements, err := parseDialect(c, dialect, sql)

			c.Assert(err, qt.IsNil)
			table, ok := statements.Statements[0].(*ast.CreateTableNode)
			c.Assert(ok, qt.IsTrue, qt.Commentf("got %T", statements.Statements[0]))
			c.Assert(table.Columns[1].Default.Expression, qt.Equals, "ARRAY[1, 2]")
		})
	}
}

// Every other dialect refuses the constructor at the word ARRAY. None of them
// has one: measured on ClickHouse 26.3, `SELECT ARRAY[1, 2]` reads as an index
// on a column named array and fails at the comma inside it.
func TestParse_ArrayConstructorDefault_FailurePath(t *testing.T) {
	const sql = "CREATE TABLE t (id integer, tags integer DEFAULT ARRAY[1, 2]);"
	for _, dialect := range []string{platform.MySQL, platform.MariaDB, platform.Oracle, platform.ClickHouse, platform.SQLite, platform.SQLServer} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)

			statements, err := parseDialect(c, dialect, sql)

			c.Assert(err, qt.ErrorMatches, `line 1, column 50: expected default value: `+dialect+` has no ARRAY\[...\] constructor`)
			c.Assert(statements, qt.IsNil)
		})
	}
}
