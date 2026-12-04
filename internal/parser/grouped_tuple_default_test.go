package parser_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/core/platform"
)

// A tuple whose meaning no release changes is read as written on ClickHouse:
// the tuple itself, a call of tuple holding it, a tuple holding a tuple
// written as a list, a group around one value, and a tuple in an argument
// list or an array. 24.10, 26.3 and 26.11 store tuple((1, 2)) as
// tuple((1, 2)) and ((1, 2), 3) as ((1, 2), 3).
func TestParse_GroupedTupleDefault_HappyPath(t *testing.T) {
	rows := []struct {
		name           string
		column         string
		wantExpression string
	}{
		{name: "a tuple", column: "c Tuple(UInt8, UInt8) DEFAULT (1, 2)", wantExpression: "(1, 2)"},
		{name: "a call of tuple around a tuple", column: "c Tuple(Tuple(UInt8, UInt8)) DEFAULT tuple((1, 2))", wantExpression: "tuple((1, 2))"},
		{name: "a call of another function", column: "c UInt8 DEFAULT tupleElement((1, 2), 1)", wantExpression: "tupleElement((1, 2), 1)"},
		{name: "a tuple holding a tuple", column: "c Tuple(Tuple(UInt8, UInt8), UInt8) DEFAULT ((1, 2), 3)", wantExpression: "((1, 2), 3)"},
		{name: "a group around one value", column: "c UInt8 DEFAULT ((1))", wantExpression: "((1))"},
		{name: "a tuple in an argument list", column: "c Tuple(UInt8, UInt8) DEFAULT if(a = 1, (1, 2), (3, 4))", wantExpression: "if(a = 1, (1, 2), (3, 4))"},
		{name: "a tuple in an array", column: "c Array(Tuple(UInt8, UInt8)) DEFAULT [(1, 2)]", wantExpression: "[(1, 2)]"},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			statements, err := parseDialect(c, platform.ClickHouse,
				"CREATE TABLE t (id UInt64, a UInt8, "+row.column+") ENGINE = MergeTree ORDER BY id;")

			c.Assert(err, qt.IsNil)
			table, ok := statements.Statements[0].(*ast.CreateTableNode)
			c.Assert(ok, qt.IsTrue, qt.Commentf("got %T", statements.Statements[0]))
			c.Assert(table.Columns, qt.HasLen, 3)
			c.Assert(table.Columns[2].Default, qt.IsNotNil)
			c.Assert(table.Columns[2].Default.Expression, qt.Equals, row.wantExpression)
		})
	}
}

// A dialect whose grammar states no refusal reads the group as any other
// default.
func TestParse_GroupedTupleDefault_WithoutRefusal(t *testing.T) {
	c := qt.New(t)

	statements, err := parseDialect(c, platform.MySQL, "CREATE TABLE t (id integer, n integer DEFAULT ((1 + 2, 3)));")

	c.Assert(err, qt.IsNil)
	table, ok := statements.Statements[0].(*ast.CreateTableNode)
	c.Assert(ok, qt.IsTrue, qt.Commentf("got %T", statements.Statements[0]))
	c.Assert(table.Columns[1].Default, qt.IsNotNil)
	c.Assert(table.Columns[1].Default.Expression, qt.Equals, "((1 + 2, 3))")
}

// ClickHouse 24.10 reads a group around a tuple of literals as a tuple that
// holds it, and 26.3 and 26.11 read every such group as the tuple, wherever it
// stands: a IN ((1, 2)) is a IN tuple((1, 2)) on 24.10 and a IN (1, 2) on the
// others. The parser refuses the group at its opening parenthesis and names
// the two spellings every line reads alike.
func TestParse_GroupedTupleDefault_FailurePath(t *testing.T) {
	const lines = `ClickHouse 24.10 reads the group around a tuple of literals as a tuple that holds it, ` +
		`stored as tuple\(\(1, 2\)\), while 26.3 and 26.11 read the group as the tuple itself, ` +
		`so the expression means a different value on each line`
	rows := []struct {
		name    string
		column  string
		wantErr string
	}{
		{
			name:   "a group around a tuple",
			column: "c Tuple(UInt8, UInt8) DEFAULT ((1, 2))",
			wantErr: `line 1, column 67: expected default value: \(\(1, 2\)\) writes the tuple \(1, 2\) in a group of its own: ` +
				`write \(1, 2\) for the tuple, or tuple\(\(1, 2\)\) for a tuple that holds it; ` + lines,
		},
		{
			name:    "a group around a tuple with a string",
			column:  "c Tuple(UInt8, String) DEFAULT ((1, 'x'))",
			wantErr: `line 1, column 68: expected default value: \(\(1, 'x'\)\) writes the tuple \(1, 'x'\) in a group of its own: .*`,
		},
		{
			name:    "a group around a tuple of columns",
			column:  "c Tuple(UInt8, UInt8) DEFAULT ((a, a))",
			wantErr: `line 1, column 67: expected default value: \(\(a, a\)\) writes the tuple \(a, a\) in a group of its own: .*`,
		},
		{
			name:    "two groups around a tuple",
			column:  "c Tuple(UInt8, UInt8) DEFAULT (((1, 2)))",
			wantErr: `line 1, column 68: expected default value: \(\(\(1, 2\)\)\) writes the tuple \(1, 2\) in a group of its own: .*`,
		},
		{
			name:    "a group after IN",
			column:  "c Bool DEFAULT a IN ((1, 2))",
			wantErr: `line 1, column 57: expected default value: a IN \(\(1, 2\)\) writes the tuple \(1, 2\) in a group of its own: .*`,
		},
		{
			name:    "a group after NOT",
			column:  "c Bool DEFAULT NOT ((1, 2))",
			wantErr: `line 1, column 56: expected default value: NOT \(\(1, 2\)\) writes the tuple \(1, 2\) in a group of its own: .*`,
		},
		{
			name:    "a group inside a call of tuple",
			column:  "c Tuple(Tuple(UInt8, UInt8)) DEFAULT tuple(((1, 2)))",
			wantErr: `line 1, column 80: expected default value: tuple\(\(\(1, 2\)\)\) writes the tuple \(1, 2\) in a group of its own: .*`,
		},
		{
			name:    "a group as an argument",
			column:  "c Tuple(UInt8, UInt8) DEFAULT if(a = 1, ((1, 2)), (3, 4))",
			wantErr: `line 1, column 77: expected default value: if\(a = 1, \(\(1, 2\)\), \(3, 4\)\) writes the tuple \(1, 2\) in a group of its own: .*`,
		},
		{
			name:    "a group in an array",
			column:  "c Array(Tuple(UInt8, UInt8)) DEFAULT [((1, 2))]",
			wantErr: `line 1, column 75: expected default value: \[\(\(1, 2\)\)\] writes the tuple \(1, 2\) in a group of its own: .*`,
		},
		{
			name:    "an element taken from a group",
			column:  "c UInt8 DEFAULT ((1, 2)).1",
			wantErr: `line 1, column 53: expected default value: \(\(1, 2\)\) writes the tuple \(1, 2\) in a group of its own: .*`,
		},
		{
			name:    "a computed column",
			column:  "c Tuple(UInt8, UInt8) ALIAS ((a, a))",
			wantErr: `line 1, column 65: expected ALIAS expression: \(\(a, a\)\) writes the tuple \(a, a\) in a group of its own: .*`,
		},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			statements, err := parseDialect(c, platform.ClickHouse,
				"CREATE TABLE t (id UInt64, a UInt8, "+row.column+") ENGINE = MergeTree ORDER BY id;")

			c.Assert(err, qt.ErrorMatches, row.wantErr)
			c.Assert(statements, qt.IsNil)
		})
	}
}
