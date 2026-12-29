package mssql

// White-box testing required: the body extractor is the half of a procedure
// read that comes out of statement text rather than the catalog, and it has no
// exported entry point.

import (
	"testing"

	qt "github.com/frankban/quicktest"
)

// sys.sql_modules keeps the whole CREATE statement, so a procedure's body has
// to be cut out of it. The function walk finds the body by scanning past
// RETURNS, which a procedure does not have, so the same walk would run off the
// end and hand back the entire statement (stokaro/ptah#1784).

func TestProcedureBody_StartsAfterTheOpeningAs(t *testing.T) {
	c := qt.New(t)

	body := procedureBody("CREATE PROCEDURE dbo.p @id int AS\nBEGIN\n  SELECT @id;\nEND;")

	c.Assert(body, qt.Equals, "BEGIN\n  SELECT @id;\nEND")
}

// TestProcedureBody_SkipsTheExecuteAsClause is the case the function walk could
// not have reached. Measured on SQL Server 2025, a procedure created
// `WITH EXECUTE AS OWNER AS BEGIN ... END` keeps both words in the definition,
// so taking the first standalone AS reports `OWNER AS BEGIN ... END` as the
// body and replans the procedure on every run.
func TestProcedureBody_SkipsTheExecuteAsClause(t *testing.T) {
	c := qt.New(t)

	body := procedureBody("CREATE PROCEDURE dbo.p @n int WITH EXECUTE AS OWNER AS\nBEGIN\n  SELECT @n;\nEND;")

	c.Assert(body, qt.Equals, "BEGIN\n  SELECT @n;\nEND")
	c.Assert(body, qt.Not(qt.Contains), "OWNER")
}

// TestProcedureBody_IgnoresAsInsideBrackets holds the depth rule: a bracketed
// identifier or a parameter list can carry the word without opening a body.
func TestProcedureBody_IgnoresAsInsideBrackets(t *testing.T) {
	c := qt.New(t)

	body := procedureBody("CREATE PROCEDURE [dbo].[as] (@x int) AS\nSELECT 1;")

	c.Assert(body, qt.Equals, "SELECT 1")
}

// TestProcedureBody_IgnoresAsInsideAStringLiteral is the other skip the walk
// owes: a default or a comment carrying the word is not a body opener.
func TestProcedureBody_IgnoresAsInsideAStringLiteral(t *testing.T) {
	c := qt.New(t)

	body := procedureBody("CREATE PROCEDURE dbo.p @s varchar(20) AS\nSELECT ' AS ' + @s;")

	c.Assert(body, qt.Equals, "SELECT ' AS ' + @s")
}

// TestProcedureBody_IgnoresAsInsideAComment is the skip the test above claims
// and never made: its own doc names a comment, and the case it holds is a
// string literal. The two are different scans, and only one of them was there.
//
// Measured on SQL Server 2025 through a view rather than a procedure, because a
// view header is where a comment is routinely written -- the body came back as
// `lives here */ AS SELECT ...` and the replay was refused with `Incorrect
// syntax near 'lives'`. All three walks in this file shared the blindness
// (stokaro/ptah#2115).
func TestProcedureBody_IgnoresAsInsideAComment(t *testing.T) {
	c := qt.New(t)

	body := procedureBody("CREATE PROCEDURE dbo.p -- runs AS the nightly job\nAS\nSELECT 1;")

	c.Assert(body, qt.Equals, "SELECT 1")
}

// TestFunctionBody_IgnoresAsInsideAComment is the same question of the walk
// that cuts a function, whose RETURNS is scanned for the same way.
func TestFunctionBody_IgnoresAsInsideAComment(t *testing.T) {
	c := qt.New(t)

	body := functionBody("CREATE FUNCTION dbo.f () RETURNS int /* known AS the tally */ AS\nBEGIN RETURN 1 END")

	c.Assert(body, qt.Equals, "BEGIN RETURN 1 END")
}

// TestProcedureBody_DiffersFromTheFunctionWalk is the point of having a second
// walk: handed a procedure, the function one returns the whole statement,
// because it never finds the RETURNS it scans for.
func TestProcedureBody_DiffersFromTheFunctionWalk(t *testing.T) {
	c := qt.New(t)
	definition := "CREATE PROCEDURE dbo.p @id int AS\nBEGIN\n  SELECT @id;\nEND;"

	fromProcedureWalk := procedureBody(definition)
	fromFunctionWalk := functionBody(definition)

	c.Assert(fromProcedureWalk, qt.Equals, "BEGIN\n  SELECT @id;\nEND")
	c.Assert(fromFunctionWalk, qt.Contains, "CREATE PROCEDURE")
}

// TestFunctionBody_StillCutsAFunction is the control: adding the second walk
// must not change what the first one answers.
func TestFunctionBody_StillCutsAFunction(t *testing.T) {
	c := qt.New(t)

	body := functionBody("CREATE FUNCTION dbo.f (@n int)\nRETURNS int\nAS\nBEGIN\n  RETURN @n;\nEND;")

	c.Assert(body, qt.Equals, "BEGIN\n  RETURN @n;\nEND")
}

func TestRoutineKind_SeparatesTheTwo(t *testing.T) {
	c := qt.New(t)

	c.Assert(isProcedureObjectType("P "), qt.IsTrue)
	c.Assert(isProcedureObjectType("FN"), qt.IsFalse)
	c.Assert(routineKind("P "), qt.Equals, "procedure")
	c.Assert(routineKind("FN"), qt.Equals, "")
}

// TestProcedureAwareReturns_AnswersNothingForAProcedure keeps the empty return
// a decision rather than an accident of a missing catalog row.
func TestProcedureAwareReturns_AnswersNothingForAProcedure(t *testing.T) {
	c := qt.New(t)

	c.Assert(procedureAwareReturns("P ", "int"), qt.Equals, "")
	c.Assert(procedureAwareReturns("FN", "int"), qt.Equals, "int")
}

// TestIsTableValuedObjectType_DecidesTheReturnAndTheFlag pins that an inline
// and a multi-statement table-valued function, padded the way sys.objects.type
// arrives, return table and are flagged as returning one, and that a scalar
// function and a procedure are neither. Without the flag a GRANT ALL on a
// table-valued function compares with the FUNCTION list, which has no SELECT.
func TestIsTableValuedObjectType_DecidesTheReturnAndTheFlag(t *testing.T) {
	tests := []struct {
		objectType  string
		wantFlag    bool
		wantReturns string
	}{
		{objectType: "IF", wantFlag: true, wantReturns: "table"},
		{objectType: "TF", wantFlag: true, wantReturns: "table"},
		{objectType: "if", wantFlag: true, wantReturns: "table"},
		{objectType: "FN", wantFlag: false, wantReturns: "int"},
		{objectType: "P ", wantFlag: false, wantReturns: ""},
	}
	for _, test := range tests {
		t.Run(test.objectType, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(isTableValuedObjectType(test.objectType), qt.Equals, test.wantFlag)
			c.Assert(procedureAwareReturns(test.objectType, "int"), qt.Equals, test.wantReturns)
		})
	}
}

// TestProcedureBody_SkipsAParametersAs holds the other AS a header can carry:
// T-SQL accepts `@a AS INT` in a procedure's parameter list, and the
// definition keeps it, measured on SQL Server 2025 RTM-CU9.
func TestProcedureBody_SkipsAParametersAs(t *testing.T) {
	c := qt.New(t)

	body := procedureBody("CREATE PROCEDURE dbo.p @a AS INT AS SELECT @a AS a;")

	c.Assert(body, qt.Equals, "SELECT @a AS a")
}

// TestFunctionBody_SkipsTheExecuteAsClause is the function's half of
// TestProcedureBody_SkipsTheExecuteAsClause. A function created `RETURNS int
// WITH EXECUTE AS OWNER AS BEGIN ... END` has the body `BEGIN ... END`. Read
// from the clause's AS, it would be `OWNER AS BEGIN ... END`, and the function
// would be replanned on every run.
func TestFunctionBody_SkipsTheExecuteAsClause(t *testing.T) {
	c := qt.New(t)

	body := functionBody("CREATE FUNCTION dbo.f() RETURNS int WITH EXECUTE AS OWNER AS BEGIN RETURN 1; END;")

	c.Assert(body, qt.Equals, "BEGIN RETURN 1; END")
}

// TestFunctionBody_SkipsEveryOptionOfTheWithList reads the definitions SQL
// Server 2025 RTM-CU9 stored for functions created with every option the
// routine options facet holds, in either order. RETURNS NULL ON NULL INPUT
// repeats the word RETURNS, and EXECUTE AS carries an AS of its own.
func TestFunctionBody_SkipsEveryOptionOfTheWithList(t *testing.T) {
	for _, definition := range []string{
		"CREATE FUNCTION dbo.f_all(@a int) RETURNS int WITH SCHEMABINDING, RETURNS NULL ON NULL INPUT, EXECUTE AS N'auditor' AS BEGIN RETURN @a; END",
		"CREATE FUNCTION dbo.f_rev(@a int) RETURNS int WITH EXECUTE AS N'auditor', RETURNS NULL ON NULL INPUT, SCHEMABINDING AS BEGIN RETURN @a; END",
	} {
		t.Run(definition, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(functionBody(definition), qt.Equals, "BEGIN RETURN @a; END")
		})
	}
}

// TestProcedureBody_SkipsEveryOptionOfTheWithList is the procedure's half.
func TestProcedureBody_SkipsEveryOptionOfTheWithList(t *testing.T) {
	c := qt.New(t)

	body := procedureBody("CREATE PROCEDURE dbo.p_all WITH RECOMPILE, EXECUTE AS N'auditor' AS BEGIN SELECT 1; END")

	c.Assert(body, qt.Equals, "BEGIN SELECT 1; END")
}

func TestFunctionBody_OptionalAS(t *testing.T) {
	for _, test := range []struct{ name, definition, body string }{
		{"scalar", "CREATE FUNCTION dbo.f() RETURNS INT WITH EXECUTE AS OWNER BEGIN RETURN 1; END;", "BEGIN RETURN 1; END"},
		{"inline table", "CREATE FUNCTION dbo.f() RETURNS TABLE RETURN SELECT 1 AS id;", "RETURN SELECT 1 AS id"},
		{"return variable", "CREATE FUNCTION dbo.f() RETURNS @begin TABLE (id INT) WITH EXECUTE AS OWNER BEGIN INSERT @begin VALUES (1); RETURN; END;", "BEGIN INSERT @begin VALUES (1); RETURN; END"},
	} {
		t.Run(test.name, func(t *testing.T) { c := qt.New(t); c.Assert(functionBody(test.definition), qt.Equals, test.body) })
	}
}

func TestModuleHeaders(t *testing.T) {
	c := qt.New(t)
	c.Check(viewBody("CREATE VIEW dbo.[fiyatı]]('] AS SELECT 1"), qt.Equals, "SELECT 1")
	c.Check(procedureBody("CREATE PROCEDURE dbo.p WITH EXEC AS OWNER AS BEGIN SELECT 1 END"), qt.Equals, "BEGIN SELECT 1 END")
	c.Check(procedureBody("CREATE PROCEDURE dbo.pg @größe AS int AS BEGIN SELECT @größe END"), qt.Equals, "BEGIN SELECT @größe END")
	c.Check(procedureBody("CREATE TRIGGER dbo.tr ON dbo.[satıcı]]('] WITH EXEC AS CALLER AFTER INSERT AS RETURN"), qt.Equals, "RETURN")
	c.Check(functionBody("CREATE FUNCTION dbo.[a]]b]() RETURNS int WITH EXEC AS OWNER AS BEGIN RETURN 1 END"), qt.Equals, "BEGIN RETURN 1 END")
	c.Check(functionBody("CREATE FUNCTION dbo.\"sold as is\"() RETURNS int AS BEGIN RETURN 1 END"), qt.Equals, "BEGIN RETURN 1 END")
	c.Check(routineInlineOption("CREATE FUNCTION dbo.[a]]b]() RETURNS int WITH EXEC AS 'x,y', INLINE = OFF AS BEGIN RETURN 1 END", "FN"), qt.Equals, "INLINE = OFF")
	c.Check(functionBody("CREATE FUNCTION dbo.fn2(@a int) RETURNS @r TABLE (satır int, satıcı int) AS BEGIN RETURN END"), qt.Equals, "BEGIN RETURN END")
}
