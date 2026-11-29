package parser_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
)

// checkConditions returns the name and the condition of every CHECK the one
// CREATE TABLE of statements declares, as "name: condition".
func checkConditions(c *qt.C, statements *ast.StatementList) []string {
	c.Helper()
	c.Assert(statements.Statements, qt.HasLen, 1)
	table, ok := statements.Statements[0].(*ast.CreateTableNode)
	c.Assert(ok, qt.IsTrue, qt.Commentf("got %T", statements.Statements[0]))
	var conditions []string
	for _, constraint := range table.Constraints {
		conditions = append(conditions, constraint.Name+": "+constraint.Expression)
	}
	return conditions
}

// A ClickHouse table CHECK whose condition has no parentheses is read to the
// end of its element, as SHOW CREATE TABLE prints it on 24.10 and 26.11. A
// condition that one pair of parentheses encloses whole is the same condition
// without them, and one that opens with a parenthesis and goes on keeps it. A
// comma inside an array literal belongs to the condition.
func TestParse_ClickHouseBareCheck_HappyPath(t *testing.T) {
	rows := []struct {
		name, element string
		want          []string
	}{
		{name: "a bare comparison", element: "CONSTRAINT c CHECK v > 0", want: []string{"c: v > 0"}},
		{name: "a parenthesized comparison", element: "CONSTRAINT c CHECK (v > 0)", want: []string{"c: v > 0"}},
		{name: "a parenthesis that opens the condition", element: "CONSTRAINT d CHECK (v + w) > 1", want: []string{"d: (v + w) > 1"}},
		{name: "a call inside the condition", element: "CONSTRAINT c CHECK length(s) > 0", want: []string{"c: length(s) > 0"}},
		{name: "a call that ends the condition", element: "CONSTRAINT c CHECK v > abs(w)", want: []string{"c: v > abs(w)"}},
		{
			name: "two bare conditions", element: "CONSTRAINT c CHECK v > 0, CONSTRAINT e CHECK w < 100",
			want: []string{"c: v > 0", "e: w < 100"},
		},
		{name: "a logical condition", element: "CONSTRAINT c CHECK v > 0 AND w < 100", want: []string{"c: v > 0 AND w < 100"}},
		{
			name: "an array literal", element: "CONSTRAINT c CHECK arr != [1, 2], CONSTRAINT e CHECK w < 100",
			want: []string{"c: arr != [1, 2]", "e: w < 100"},
		},
		{name: "an array literal in parentheses", element: "CONSTRAINT c CHECK (arr != [1, 2])", want: []string{"c: arr != [1, 2]"}},
		{name: "an array element", element: "CONSTRAINT c CHECK arr[1] > 0", want: []string{"c: arr[1] > 0"}},
		{
			name: "a map", element: "CONSTRAINT c CHECK m != map('a', 1, 'b', 2), CONSTRAINT e CHECK w < 100",
			want: []string{"c: m != map('a', 1, 'b', 2)", "e: w < 100"},
		},
		{name: "a string holding a comma", element: "CONSTRAINT c CHECK s != 'a,b'", want: []string{"c: s != 'a,b'"}},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			sql := "CREATE TABLE t (id Int32, v Int32, w Int32, s String, arr Array(Int32), m Map(String, Int32), " + row.element + ") ENGINE = MergeTree ORDER BY id;"

			statements, err := parseAs("clickhouse", sql)

			c.Assert(err, qt.IsNil)
			c.Assert(checkConditions(c, statements), qt.DeepEquals, row.want)
		})
	}
}

// An engine whose grammar takes a CHECK condition only inside parentheses
// keeps refusing the bare form, and a ClickHouse CHECK with no condition at
// all is refused rather than read as an empty one.
func TestParse_ClickHouseBareCheck_FailurePath(t *testing.T) {
	rows := []struct {
		name, dialect, sql, wantErr string
	}{
		{
			name: "a bare condition on PostgreSQL", dialect: "postgres",
			sql:     "CREATE TABLE t (id int, v int, CONSTRAINT c CHECK v > 0);",
			wantErr: `(?s).*expected '\(' for check expression.*`,
		},
		{
			name: "a missing condition on ClickHouse", dialect: "clickhouse",
			sql:     "CREATE TABLE t (id Int32, v Int32, CONSTRAINT c CHECK) ENGINE = MergeTree ORDER BY id;",
			wantErr: `(?s).*expected a condition after CHECK.*`,
		},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			statements, err := parseAs(row.dialect, row.sql)

			c.Assert(err, qt.ErrorMatches, row.wantErr)
			c.Assert(statements, qt.IsNil)
		})
	}
}
