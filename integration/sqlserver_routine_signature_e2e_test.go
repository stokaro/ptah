//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
)

// sqlServerSignatures are routines whose header holds more than names and base
// types. The last one is written PROC and drops a procedure in its body.
var sqlServerSignatures = []string{
	"CREATE PROCEDURE dbo.p_out @a INTEGER, @b int OUTPUT AS BEGIN SET @b = @a END",
	"CREATE PROCEDURE dbo.p_list @ids dbo.id_list READONLY, @e app.email AS SELECT id FROM @ids",
	"CREATE FUNCTION dbo.f_time (@a datetime2(3), @t time(0), @f float(24)) RETURNS datetimeoffset(3) AS BEGIN RETURN @a END",
	"CREATE FUNCTION dbo.f_rows (@a int) RETURNS @r TABLE (x int NOT NULL, y datetime2(3), PRIMARY KEY (x)) AS BEGIN INSERT @r (x) VALUES (@a); RETURN END",
	"CREATE PROC dbo.wrapper @x int AS\nEXEC dbo.p_out @x, @x;\nIF OBJECT_ID('dbo.gone') IS NOT NULL DROP PROCEDURE dbo.gone;",
}

// sqlServerSignatureDatabase holds the types the routines name, and the
// routines after them.
func sqlServerSignatureDatabase(c *qt.C, routines ...string) string {
	c.Helper()
	return sqlServerTableOf(c, append([]string{"CREATE TYPE dbo.id_list AS TABLE (id int NOT NULL)",
		"EXEC('CREATE SCHEMA app')", "CREATE TYPE app.email FROM nvarchar(100)"}, routines...)...)
}

// sqlServerSignatureFile is a schema file of the routines.
func sqlServerSignatureFile(c *qt.C, routines []string) string {
	c.Helper()
	text := ""
	for _, routine := range routines {
		text += routine + "\nGO\n"
	}
	return sqlServerSchemaFile(c, text)
}

const sqlServerSignatureRows = "SELECT CONCAT(o.name, ' ', p.name, ' ', SCHEMA_NAME(t.schema_id), '.', t.name, ' ', p.scale, ' ', p.is_output, p.is_readonly) " +
	"FROM sys.objects AS o JOIN sys.parameters AS p ON p.object_id = o.object_id JOIN sys.types AS t ON t.user_type_id = p.user_type_id ORDER BY 1"

// TestSQLServerRoutineSignaturesE2E plans nothing for routines the database
// holds as the schema file declares them, and creates the same routines from a
// description of the database. Read without a word of its header, each one was
// dropped and created on every run, and a procedure created from the
// description returned nothing through its output parameter.
func TestSQLServerRoutineSignaturesE2E(t *testing.T) {
	c := qt.New(t)
	database := sqlServerSignatureDatabase(c, sqlServerSignatures...)

	planned := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file", sqlServerSignatureFile(c, sqlServerSignatures), "--auto-approve")

	c.Assert(planned.ExitCode, qt.Equals, 0, historyComment(planned))
	c.Assert(planned.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n")
	inspected := runPtahIn(c, "schema", "inspect", "--db-url", database, "--format", "sql")
	c.Assert(inspected.ExitCode, qt.Equals, 0, historyComment(inspected))
	replayed := sqlServerSignatureDatabase(c)
	applied := runPtahIn(c, "schema", "apply", "--db-url", replayed, "--schema-file", sqlServerSchemaFile(c, inspected.Stdout), "--auto-approve")
	c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
	c.Assert(sqlServerColumnTexts(c, replayed, sqlServerSignatureRows), qt.DeepEquals, sqlServerColumnTexts(c, database, sqlServerSignatureRows))
	c.Assert(sqlServerColumnTexts(c, replayed, "DECLARE @b int; EXEC dbo.p_out 7, @b OUTPUT; SELECT CONCAT(@b, '')"), qt.DeepEquals, []string{"7"})
	c.Assert(sqlServerColumnTexts(c, replayed, "SELECT CONCAT(x, '') FROM dbo.f_rows(3)"), qt.DeepEquals, []string{"3"})
}

// TestSQLServerChangedRoutineSignatureE2E changes the word a parameter ends in,
// which the plan carries to the server.
func TestSQLServerChangedRoutineSignatureE2E(t *testing.T) {
	c := qt.New(t)
	database := sqlServerSignatureDatabase(c, "CREATE PROCEDURE dbo.p @a int, @b int AS SELECT @a")
	file := sqlServerSignatureFile(c, []string{"CREATE PROCEDURE dbo.p @a int, @b int OUTPUT AS SELECT @a"})

	applied := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file", file, "--auto-approve")

	c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
	c.Assert(sqlServerColumnTexts(c, database, sqlServerSignatureRows), qt.DeepEquals, []string{"p @a sys.int 0 00", "p @b sys.int 0 10"})
}
