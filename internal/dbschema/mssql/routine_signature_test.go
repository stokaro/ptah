package mssql_test

import (
	"database/sql/driver"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/internal/dbschema/dbtest"
	"ptah.run/internal/dbschema/mssql"
)

// answeringRoutine scripts a server that holds one routine dbo.r of objectType,
// with its definition and the rows sys.parameters holds of it.
func answeringRoutine(objectType, definition string, parameters ...[]driver.Value) dbtest.QueryHandler {
	return func(query string, _ []driver.NamedValue) (dbtest.QueryResult, error) {
		switch {
		case strings.Contains(query, "JOIN sys.parameters"):
			return dbtest.QueryResult{Columns: []string{"schema_name", "name", "parameter_id", "parameter_name", "type_name",
				"max_length", "precision", "scale", "type_schema", "is_output", "is_readonly", "is_cursor_ref"}, Rows: parameters}, nil
		case strings.Contains(query, "m.uses_native_compilation"):
			return dbtest.QueryResult{Columns: []string{"schema_name", "name", "type", "definition", "encrypted", "hidden", "execute_as", "principal",
				"is_schema_bound", "is_recompiled", "null_on_null_input", "uses_native_compilation", "inline_type", "is_inlineable"},
				Rows: [][]driver.Value{{"dbo", "r", objectType, definition, int64(0), int64(0), "CALLER", "", false, false, false, false, int64(0), int64(0)}}}, nil
		}
		return dbtest.QueryResult{}, nil
	}
}

// readRoutine is the one routine the scripted server holds, as the read
// describes it.
func readRoutine(c *qt.C, handler dbtest.QueryHandler) catalog.Function {
	c.Helper()
	live, err := mssql.NewSQLServerReader(dbtest.Open(c, handler).SQL, "").ReadSchema()
	c.Assert(err, qt.IsNil)
	c.Assert(live.Functions, qt.HasLen, 1)
	return live.Functions[0]
}

// TestReader_ReadsEveryWordOfAParameter reads parameters whose type is not all
// of their declaration. The rows are what SQL Server 2022 holds for each.
func TestReader_ReadsEveryWordOfAParameter(t *testing.T) {
	tests := []struct {
		name string
		row  []driver.Value
		want string
	}{
		{name: "an ordinary one", want: "@a int",
			row: []driver.Value{"dbo", "r", int64(1), "@a", "int", int64(4), int64(10), int64(0), "", false, false, false}},
		{name: "an output parameter", want: "@a varchar(10) output",
			row: []driver.Value{"dbo", "r", int64(1), "@a", "varchar", int64(10), int64(0), int64(0), "", true, false, false}},
		{name: "a table type", want: "@a [dbo].[id_list] readonly",
			row: []driver.Value{"dbo", "r", int64(1), "@a", "id_list", int64(-1), int64(0), int64(0), "dbo", false, true, false}},
		{name: "a cursor", want: "@a cursor varying output",
			row: []driver.Value{"dbo", "r", int64(1), "@a", "int", int64(4), int64(10), int64(0), "", true, false, true}},
		{name: "fractional seconds", want: "@a datetime2(3)",
			row: []driver.Value{"dbo", "r", int64(1), "@a", "datetime2", int64(7), int64(23), int64(3), "", false, false, false}},
		{name: "the default fractional seconds", want: "@a time",
			row: []driver.Value{"dbo", "r", int64(1), "@a", "time", int64(5), int64(16), int64(7), "", false, false, false}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			routine := readRoutine(c, answeringRoutine("P ", "CREATE PROCEDURE dbo.r AS SELECT 1", test.row))
			c.Assert(routine.Parameters, qt.Equals, test.want)
		})
	}
}

// TestReader_ReadsTheResultTableOfAFunction reads what a multi-statement
// table-valued function returns, which only its definition states. An inline one
// returns the table its query makes.
func TestReader_ReadsTheResultTableOfAFunction(t *testing.T) {
	tests := []struct{ name, objectType, definition, want string }{
		{name: "a result variable", objectType: "TF", want: "@r TABLE (x int, y datetime2(3))",
			definition: "CREATE FUNCTION dbo.r (@a int) RETURNS @r TABLE (x int, y datetime2(3)) AS BEGIN INSERT @r (x) VALUES (@a); RETURN END"},
		{name: "options behind it", objectType: "TF", want: "@r TABLE (x int)",
			definition: "CREATE FUNCTION dbo.r () RETURNS @r TABLE (x int) WITH SCHEMABINDING BEGIN RETURN END"},
		{name: "the words in a comment and a name", objectType: "TF", want: "@r TABLE ([AS] int /* BEGIN */)",
			definition: "CREATE FUNCTION dbo.[RETURNS r] (@a int) -- RETURNS nothing\nRETURNS @r TABLE ([AS] int /* BEGIN */) AS BEGIN RETURN END"},
		{name: "an inline function", objectType: "IF", want: "table", definition: "CREATE FUNCTION dbo.r () RETURNS TABLE AS RETURN SELECT 1 AS one"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			routine := readRoutine(c, answeringRoutine(test.objectType, test.definition))
			c.Assert(routine.Returns, qt.Equals, test.want)
			c.Assert(routine.ReturnsTable, qt.IsTrue)
		})
	}
}

// TestReader_ReadsTheDefaultOfAParameter reads the default a routine's
// definition states, which sys.parameters does not hold. SQL Server 2019 and
// 2022 keep each header as written.
func TestReader_ReadsTheDefaultOfAParameter(t *testing.T) {
	number := []driver.Value{"dbo", "r", int64(1), "@a", "int", int64(4), int64(10), int64(0), "", false, false, false}
	text := []driver.Value{"dbo", "r", int64(2), "@b", "varchar", int64(20), int64(0), int64(0), "", true, false, false}
	tests := []struct{ name, objectType, definition, want string }{
		{name: "a procedure", objectType: "P ", want: "@a int = 5, @b varchar(20) output",
			definition: "CREATE PROCEDURE dbo.r @a int = 5, @b varchar(20) OUTPUT AS SELECT @a"},
		{name: "a string with a comma, and a word behind it", objectType: "P ", want: "@a int = -1, @b varchar(20) = 'x, AS y' output",
			definition: "CREATE PROCEDURE dbo.r (@A AS int=-1, @b varchar(20) /* = 7, */ = 'x, AS y' OUTPUT) WITH RECOMPILE AS SELECT @a"},
		{name: "a function", objectType: "FN", want: "@a int, @b varchar(20) = NULL output",
			definition: "CREATE FUNCTION dbo.r (@a int, @b varchar(20) = NULL) RETURNS int AS BEGIN DECLARE @a2 int = 5; RETURN @a END"},
		{name: "none in the header", objectType: "P ", want: "@a int, @b varchar(20) output",
			definition: "CREATE PROCEDURE dbo.r @a int, @b varchar(20) OUTPUT AS DECLARE @a2 int = 5, @b2 int = 6; SELECT @a"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			routine := readRoutine(c, answeringRoutine(test.objectType, test.definition, number, text))
			c.Assert(routine.Parameters, qt.Equals, test.want)
		})
	}
}
