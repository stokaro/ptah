package sqlutil_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/sqlutil"
)

// TestSplitSourceStatements pins what makes this different from
// [sqlutil.SplitStatementsWithCommentsForDialect], which trims both sides.
//
// The rows that matter are the ones where the two disagree: a terminator that
// is not flush against the statement, and comments around one. Anything that
// hashes statement text needs the first distinction, because the two spellings
// are different bytes; stokaro/ptah#1196 is where that bit.
func TestSplitSourceStatements(t *testing.T) {
	tests := []struct {
		name string
		sql  string
		want []sqlutil.SourceStatement
	}{
		{
			name: "a terminator flush against the statement",
			sql:  "CREATE TABLE q (id int);\n",
			want: []sqlutil.SourceStatement{{Text: "CREATE TABLE q (id int);", Terminated: true}},
		},
		{
			name: "a terminator on its own line keeps the newline",
			sql:  "CREATE TABLE q (id int)\n;\n",
			want: []sqlutil.SourceStatement{{Text: "CREATE TABLE q (id int)\n;", Terminated: true}},
		},
		{
			name: "a leading directive and blank lines are dropped",
			sql:  "-- atlas:txmode none\n\nCREATE TABLE q (id int);\n",
			want: []sqlutil.SourceStatement{{Text: "CREATE TABLE q (id int);", Terminated: true}},
		},
		{
			name: "a comment between statements belongs to neither",
			sql:  "CREATE TABLE m (id int);\n-- between\nCREATE TABLE n (v text);\n",
			want: []sqlutil.SourceStatement{
				{Text: "CREATE TABLE m (id int);", Terminated: true},
				{Text: "CREATE TABLE n (v text);", Terminated: true},
			},
		},
		{
			name: "a block comment before a statement is dropped",
			sql:  "/* header */ CREATE TABLE q (id int);\n",
			want: []sqlutil.SourceStatement{{Text: "CREATE TABLE q (id int);", Terminated: true}},
		},
		{
			name: "an unterminated final statement reports so",
			sql:  "CREATE TABLE q (id int)\n",
			want: []sqlutil.SourceStatement{{Text: "CREATE TABLE q (id int)\n", Terminated: false}},
		},
		{
			name: "an empty terminator is not a statement",
			sql:  "CREATE TABLE a (id int);;\nCREATE TABLE b (v text);\n",
			want: []sqlutil.SourceStatement{
				{Text: "CREATE TABLE a (id int);", Terminated: true},
				{Text: "CREATE TABLE b (v text);", Terminated: true},
			},
		},
		{
			name: "comments alone are not a statement",
			sql:  "-- nothing here\n",
			want: nil,
		},
		{
			name: "empty input",
			sql:  "   \n\t\n",
			want: nil,
		},
		{
			name: "a semicolon inside a string literal does not split",
			sql:  "INSERT INTO t (v) VALUES ('a;b');\n",
			want: []sqlutil.SourceStatement{{Text: "INSERT INTO t (v) VALUES ('a;b');", Terminated: true}},
		},
		{
			name: "a declared delimiter is read as the semicolon the text ends in",
			sql:  "-- atlas:delimiter $$\nCREATE TABLE a (id int)$$\nCREATE TABLE b (id int)\n$$\n",
			want: []sqlutil.SourceStatement{
				{Text: "CREATE TABLE a (id int);", Terminated: true, ClientDelimited: true},
				{Text: "CREATE TABLE b (id int)\n;", Terminated: true, ClientDelimited: true},
			},
		},
		{
			name: "a semicolon written before a declared delimiter is the script's",
			sql:  "-- atlas:delimiter $$\nCREATE TABLE a (id int);$$\n",
			want: []sqlutil.SourceStatement{{Text: "CREATE TABLE a (id int);", Terminated: true}},
		},
		{
			name: "a semicolon after the delimiter is set back is the script's",
			sql:  "DELIMITER //\nCREATE TABLE c (id int)//\nDELIMITER ;\nCREATE TABLE d (id int);\n",
			want: []sqlutil.SourceStatement{
				{Text: "CREATE TABLE c (id int);", Terminated: true, ClientDelimited: true},
				{Text: "CREATE TABLE d (id int);", Terminated: true},
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			c := qt.New(t)

			c.Assert(sqlutil.SplitSourceStatements(test.sql, "sqlite"), qt.DeepEquals, test.want)
		})
	}
}

// A `-- atlas:sensitive` comment marks the statement after it. One in the
// comments that open the script, with an empty line after it, marks them all.
func TestSplitSourceStatements_Sensitive(t *testing.T) {
	const statements = "ALTER ROLE a PASSWORD 'b';\nSELECT 1;\n"
	tests := []struct {
		name, sql, dialect string
		want               []bool
	}{
		{name: "none", sql: statements, dialect: "postgres", want: []bool{false, false}},
		{name: "above the first", sql: "-- atlas:sensitive\n" + statements, dialect: "postgres", want: []bool{true, false}},
		{name: "above the first, below another comment", sql: "-- roles\n\n-- atlas:sensitive\n" + statements, dialect: "postgres", want: []bool{true, false}},
		{name: "above the second", sql: "SELECT 0;\n\n--atlas:sensitive\n\n" + statements, dialect: "postgres", want: []bool{false, true, false}},
		{name: "inside a statement", sql: "SELECT 0;\nALTER ROLE a -- atlas:sensitive\n  PASSWORD 'b';\n", dialect: "postgres", want: []bool{false, true}},
		{name: "opening the script", sql: "-- atlas:sensitive\n\n" + statements, dialect: "postgres", want: []bool{true, true}},
		{name: "opening the script on Windows", sql: "-- atlas:sensitive\r\n\r\n" + statements, dialect: "mysql", want: []bool{true, true}},
		{name: "beside another directive", sql: "-- atlas:txmode none\n-- atlas:sensitive\n\n" + statements, dialect: "sqlite", want: []bool{true, true}},
		{name: "a hash comment", sql: "SELECT 0;\n# atlas:sensitive\n" + statements, dialect: "mysql", want: []bool{false, true, false}},
		{name: "a block comment", sql: "SELECT 0;\n/* atlas:sensitive */\n" + statements, dialect: "sqlite", want: []bool{false, true, false}},
		{name: "a batch", sql: "SELECT 0;\nGO\n-- atlas:sensitive\nCREATE LOGIN a WITH PASSWORD = 'b';\nGO\nSELECT 1;\n", dialect: "sqlserver", want: []bool{false, true, false}},
		{name: "another word", sql: "-- atlas:sensitively\n" + statements, dialect: "postgres", want: []bool{false, false}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			var marked []bool
			for _, statement := range sqlutil.SplitSourceStatements(test.sql, test.dialect) {
				marked = append(marked, statement.Sensitive)
			}
			c.Assert(marked, qt.DeepEquals, test.want)
		})
	}
}

// TestSplitSourceStatements_ACommentThatHoldsACommentIsNoStatement: SQL Server
// and PostgreSQL read a block comment that holds block comments as one
// comment, so the text before the first statement is a comment whole, as the
// migrator reads it when it leaves a statement of only comments unsent. Read
// as a comment that ends at its first `*/`, the rest of it would stand for a
// statement the migrator never sends, and a failure would be recorded as that
// text.
func TestSplitSourceStatements_ACommentThatHoldsACommentIsNoStatement(t *testing.T) {
	for _, dialect := range []string{"sqlserver", "postgres"} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)

			got := sqlutil.SplitSourceStatements("/* a /* b */ c */;\n/* d /* e */ f */ INSERT INTO t VALUES (1);\n", dialect)

			c.Assert(got, qt.DeepEquals, []sqlutil.SourceStatement{{Text: "INSERT INTO t VALUES (1);", Terminated: true}})
		})
	}
}

// A piece that a declared delimiter ends is marked as client-delimited, and one
// that ends at the END of a routine has no terminator.
func TestSplitSourceStatements_SQLServerRoutineEnd(t *testing.T) {
	tests := []struct {
		name string
		sql  string
		want []sqlutil.SourceStatement
	}{
		{
			name: "a declared delimiter",
			sql:  "DELIMITER $$\nCREATE PROCEDURE p AS SET NOCOUNT ON; SELECT 1$$\nCREATE TABLE t (id int)$$\n",
			want: []sqlutil.SourceStatement{
				{Text: "CREATE PROCEDURE p AS SET NOCOUNT ON; SELECT 1;", Terminated: true, ClientDelimited: true},
				{Text: "CREATE TABLE t (id int);", Terminated: true, ClientDelimited: true},
			},
		},
		{
			name: "the END of the body",
			sql:  "CREATE PROCEDURE p AS BEGIN SELECT 1; END\nCREATE TABLE t (id int);\n",
			want: []sqlutil.SourceStatement{
				{Text: "CREATE PROCEDURE p AS BEGIN SELECT 1; END"},
				{Text: "CREATE TABLE t (id int);", Terminated: true},
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(sqlutil.SplitSourceStatements(test.sql, "sqlserver"), qt.DeepEquals, test.want)
		})
	}
}
