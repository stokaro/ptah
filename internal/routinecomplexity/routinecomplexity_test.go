package routinecomplexity_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/routineext"
	"ptah.run/internal/routinecomplexity"
)

// statement is a plain statement of the contract.
func statement(kind routineext.StatementKind) routineext.Statement {
	return routineext.Statement{Kind: kind, SQL: "x"}
}

// control is a control statement testing conditions around statements.
func control(label string, conditions int, statements ...routineext.Statement) routineext.Statement {
	return routineext.Statement{Kind: routineext.StatementControl, Label: label, Conditions: conditions, Statements: statements}
}

// Every statement counts once wherever it is nested; the conditions of every
// control statement open paths; only a condition-testing statement adds depth.
// A dynamic statement is one statement and no control flow, whatever its text
// composes.
func TestBody_HappyPath(t *testing.T) {
	sql := statement(routineext.StatementSQL)
	for _, test := range []struct {
		name       string
		statements []routineext.Statement
		wantResult routinecomplexity.Measure
	}{
		{name: "an empty body",
			wantResult: routinecomplexity.Measure{ControlFlow: 1}},
		{name: "straight-line statements", statements: []routineext.Statement{sql, statement(routineext.StatementInert), statement(routineext.StatementDynamic)},
			wantResult: routinecomplexity.Measure{ControlFlow: 1, Statements: 3}},
		{name: "an IF with two ELSIF arms", statements: []routineext.Statement{control("if", 3, sql, sql, sql)},
			wantResult: routinecomplexity.Measure{ControlFlow: 4, NestingDepth: 1, Statements: 4}},
		{name: "a loop inside an IF", statements: []routineext.Statement{control("if", 1, control("loop", 1, sql))},
			wantResult: routinecomplexity.Measure{ControlFlow: 3, NestingDepth: 2, Statements: 3}},
		{name: "a block adds no depth", statements: []routineext.Statement{control("block", 0, control("if", 1, sql))},
			wantResult: routinecomplexity.Measure{ControlFlow: 2, NestingDepth: 1, Statements: 3}},
		{name: "the deepest branch decides the depth", statements: []routineext.Statement{
			control("if", 1, sql), control("loop", 1, control("if", 1, control("case", 2, sql)))},
			wantResult: routinecomplexity.Measure{ControlFlow: 6, NestingDepth: 3, Statements: 6}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, err := routinecomplexity.Body(routineext.Reading{Statements: test.statements})

			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.Equals, test.wantResult)
		})
	}
}

// A body whose structure is not stated in full is not measured: the error says
// why, and no partial count comes back.
func TestBody_FailurePath(t *testing.T) {
	opaque := routineext.Statement{Kind: routineext.StatementControl, Label: "while", Opaque: true}
	for _, test := range []struct {
		name    string
		reading routineext.Reading
		wantErr string
	}{
		{name: "an unsplit body", reading: routineext.Reading{Unsplit: true, Statements: []routineext.Statement{statement(routineext.StatementSQL)}},
			wantErr: "routine body not measured: Ptah does not split the language the body is written in into statements"},
		{name: "an opaque statement", reading: routineext.Reading{Statements: []routineext.Statement{opaque}},
			wantErr: "routine body not measured: Ptah could not split the while statement the body holds"},
		{name: "an opaque statement deep inside", reading: routineext.Reading{Statements: []routineext.Statement{
			statement(routineext.StatementSQL), control("if", 1, control("loop", 1, opaque))}},
			wantErr: "routine body not measured: Ptah could not split the while statement the body holds"},
		{name: "an opaque statement without a label", reading: routineext.Reading{Statements: []routineext.Statement{
			{Kind: routineext.StatementControl, Opaque: true}}},
			wantErr: "routine body not measured: Ptah could not split the control statement the body holds"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, err := routinecomplexity.Body(test.reading)

			c.Assert(err, qt.ErrorIs, routinecomplexity.ErrUnmeasured)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(got, qt.Equals, routinecomplexity.Measure{})
		})
	}
}

// A comma separates parameters only outside parentheses and outside a string
// or a quoted name; an empty list has none.
func TestParameters(t *testing.T) {
	for _, test := range []struct {
		name    string
		list    string
		dialect string
		want    int
	}{
		{name: "none", list: "", dialect: "postgres", want: 0},
		{name: "only space", list: "  ", dialect: "postgres", want: 0},
		{name: "one", list: "a integer", dialect: "postgres", want: 1},
		{name: "a type modifier", list: "amount numeric(10, 2), currency text", dialect: "postgres", want: 2},
		{name: "a default with a comma", list: "sep text DEFAULT ',', n int DEFAULT 1", dialect: "postgres", want: 2},
		{name: "an array default", list: "a integer, tags text[] DEFAULT ARRAY['a','b','c','d']", dialect: "postgres", want: 2},
		{name: "a nested array default ahead of another", list: "m int[][] DEFAULT ARRAY[[1, 2], [3, abs(4)]], b int[3]", dialect: "postgres", want: 2},
		{name: "a bracketed name with a comma", list: "@a int, @b [dbo].[t,u]", dialect: "sqlserver", want: 2},
		{name: "a quoted name with a comma", list: `"a,b" int, c int, OUT d int`, dialect: "postgres", want: 3},
		{name: "a comment", list: "a int -- one, two\n, b int", dialect: "postgres", want: 2},
		{name: "MySQL modes", list: "IN a INT, INOUT b DECIMAL(5,2), OUT c VARCHAR(10)", dialect: "mysql", want: 3},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(routinecomplexity.Parameters(test.list, test.dialect), qt.Equals, test.want)
		})
	}
}
