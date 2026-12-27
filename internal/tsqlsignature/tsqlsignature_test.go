package tsqlsignature_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/tsqlsignature"
)

// TestSameParameters_HappyPath pairs a declared parameter list with the one SQL
// Server reports for it. Each second name of a type, each default the catalog
// writes out and each word a header may leave out was measured on SQL Server
// 2022.
func TestSameParameters_HappyPath(t *testing.T) {
	for _, row := range []struct{ declared, held string }{
		{"", ""},
		{"@a int, @b int OUTPUT", "@a int, @b int output"},
		{"@b int OUT", "@b int output"},
		{"@A AS Integer", "@a int"},
		{"@a datetime2(7), @t time, @o datetimeoffset(3)", "@a datetime2, @t time(7), @o datetimeoffset(3)"},
		{"@f float(24), @g double precision, @h float(53)", "@f real, @g float, @h float"},
		{"@d decimal, @n numeric(10), @e dec(5, 1)", "@d decimal(18,0), @n numeric(10,0), @e decimal(5,1)"},
		{"@v varchar, @c national character varying(20), @m nvarchar(max)", "@v varchar(1), @c nvarchar(20), @m nvarchar(max)"},
		{"@s sysname, @r rowversion", "@s nvarchar(128), @r timestamp"},
		{"@ids dbo.id_list READONLY", "@ids [dbo].[id_list] readonly"},
		{"@ids id_list /* the rows */ readonly", "@ids sales.id_list readonly"},
		{"@c cursor varying output", "@c CURSOR VARYING OUTPUT"},
	} {
		t.Run(row.declared, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(tsqlsignature.SameParameters(row.declared, row.held), qt.IsTrue)
			c.Assert(tsqlsignature.SameParameters(row.held, row.declared), qt.IsTrue)
		})
	}
}

// TestSameParameters_FailurePath keeps apart lists that name another signature.
func TestSameParameters_FailurePath(t *testing.T) {
	for _, row := range []struct{ declared, held string }{
		{"@a int", ""},
		{"@a int, @b int", "@a int"},
		{"@a int, @b int", "@b int, @a int"},
		{"@b int output", "@b int"},
		{"@ids dbo.id_list readonly", "@ids dbo.id_list"},
		{"@ids dbo.id_list readonly", "@ids sales.id_list readonly"},
		{"@a datetime2(3)", "@a datetime2"},
		{"@a varchar(10)", "@a varchar(20)"},
		{"@a varchar(10)", "@a nvarchar(10)"},
		{"@a decimal(18,0)", "@a numeric(18,0)"},
		{"@a float(24)", "@a float(25)"},
		{"@a dbo.int", "@a dbo.integer"},
		{"@a int = 5", "@a int"},
		{"@a varchar(10) = 'X'", "@a varchar(10) = 'x'"},
	} {
		t.Run(row.declared+" beside "+row.held, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(tsqlsignature.SameParameters(row.declared, row.held), qt.IsFalse)
			c.Assert(tsqlsignature.SameParameters(row.held, row.declared), qt.IsFalse)
		})
	}
}

// TestSameResult compares what a function returns: one type under its names, a
// bare table, and a result variable by the words of its columns.
func TestSameResult(t *testing.T) {
	for _, row := range []struct {
		declared, held string
		want           bool
	}{
		{declared: "INTEGER", held: "int", want: true},
		{declared: "datetimeoffset(3)", held: "datetimeoffset(3)", want: true},
		{declared: "datetimeoffset(3)", held: "datetimeoffset"},
		{declared: "table", held: "TABLE", want: true},
		{declared: "table", held: "@r TABLE (x int)"},
		{declared: "@r table (x int, y int)", held: "@r TABLE (x int,\n\ty /* why */ int)", want: true},
		{declared: "@r table (x int)", held: "@r table (x bigint)"},
		{declared: "@r table (x int)", held: "@s table (x int)"},
		{declared: "", held: "int"},
	} {
		t.Run(row.declared+" beside "+row.held, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(tsqlsignature.SameResult(row.declared, row.held), qt.Equals, row.want)
		})
	}
}

// TestSameResult_ReadsAStringAsWritten compares result tables that differ in
// letter case. A keyword and a name are one in any case. A string is a value, and
// a name in quotes is the author's own.
func TestSameResult_ReadsAStringAsWritten(t *testing.T) {
	const held = "@r TABLE (x varchar(10) DEFAULT 'a', [Y] int)"
	for _, row := range []struct {
		name, declared string
		want           bool
	}{
		{name: "keywords and names", declared: "@R table (X VARCHAR(10) default 'a', [Y] INT)", want: true},
		{name: "a string", declared: "@r TABLE (x varchar(10) DEFAULT 'A', [Y] int)"},
		{name: "a name in quotes", declared: "@r TABLE (x varchar(10) DEFAULT 'a', [y] int)"},
	} {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(tsqlsignature.SameResult(row.declared, held), qt.Equals, row.want)
		})
	}
}
