//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
)

const (
	sqlServerDefaultsFile = "CREATE PROCEDURE dbo.pd @a int = 5, @b nvarchar(9) = N'x, AS Y' OUTPUT AS SELECT @b = N'z'\nGO\n" +
		"CREATE FUNCTION dbo.fd (@a int = -1, @m money = $1.5) RETURNS int AS BEGIN RETURN @a END\nGO\n"
	// sqlServerRoutineHeaders are the routines of a database, each with its text
	// between the name and the body.
	sqlServerRoutineHeaders = "SELECT CONCAT(name, ' ', (SELECT STRING_AGG(CONCAT(p.name, IIF(p.is_output = 1 AND p.parameter_id > 0, ' output', '')), ',') " +
		"WITHIN GROUP (ORDER BY parameter_id) FROM sys.parameters p WHERE p.object_id = o.object_id)) FROM sys.objects o WHERE type IN ('P', 'FN') ORDER BY 1"
	sqlServerDefaultCalls = "DECLARE @o nvarchar(9); SELECT CONCAT(dbo.fd(DEFAULT, DEFAULT), ' ', (SELECT COUNT(*) FROM sys.sql_modules WHERE definition LIKE '%= 5%N''x, AS Y''%'))"
)

// TestSQLServerParameterDefaultsE2E declares routines whose parameters have a
// default. A database that holds them keeps them, an empty one gets them, and
// the description of either plans nothing.
func TestSQLServerParameterDefaultsE2E(t *testing.T) {
	c := qt.New(t)
	database := sqlServerTableOf(c)
	apply := []string{"schema", "apply", "--db-url", database, "--schema-file", sqlServerSchemaFile(c, sqlServerDefaultsFile), "--auto-approve"}

	created := runPtahIn(c, apply...)
	c.Assert(created.ExitCode, qt.Equals, 0, historyComment(created))
	c.Assert(sqlServerColumnTexts(c, database, sqlServerRoutineHeaders), qt.DeepEquals, []string{"fd ,@a,@m", "pd @a,@b output"})
	c.Assert(sqlServerColumnTexts(c, database, sqlServerDefaultCalls), qt.DeepEquals, []string{"-1 1"})

	again := runPtahIn(c, apply...)
	c.Assert(again.ExitCode, qt.Equals, 0, historyComment(again))
	c.Assert(again.Stdout, qt.Contains, "Schema is synced")
	c.Assert(sqlServerColumnTexts(c, database, sqlServerRoutineHeaders), qt.HasLen, 2)

	described := runPtahIn(c, "schema", "inspect", "--db-url", database, "--format", "sql")
	c.Assert(described.ExitCode, qt.Equals, 0, historyComment(described))
	back := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file", sqlServerSchemaFile(c, described.Stdout), "--auto-approve")
	c.Assert(back.ExitCode, qt.Equals, 0, historyComment(back))
	c.Assert(back.Stdout, qt.Contains, "Schema is synced")
	c.Assert(back.Stderr, qt.Not(qt.Contains), "loses")
}

// TestSQLServerRoutineLosesAttributesE2E applies a file that states a routine
// without what the database holds of it, as a description that does not know the
// attribute does. The plan does what the file says and names each loss first.
func TestSQLServerRoutineLosesAttributesE2E(t *testing.T) {
	c := qt.New(t)
	database := sqlServerTableOf(c, "EXEC('CREATE PROCEDURE dbo.p @a int = 5, @b int OUTPUT, @t datetime2(3) AS SET @b = @a')")
	file := sqlServerSchemaFile(c, "CREATE PROCEDURE dbo.p @a int, @b int, @t datetime2 AS SET @b = @a\nGO\n")
	const want = "warning: the plan replaces procedure dbo.p, and parameter @a loses the default 5, parameter @b loses OUTPUT, parameter @t loses the size (3)"

	drift := runPtahIn(c, "schema", "drift", "--db-url", database, "--schema-file", file)
	c.Assert(drift.ExitCode, qt.Equals, 1, historyComment(drift))
	c.Assert(drift.Stderr, qt.Contains, want)
	for _, command := range [][]string{
		{"schema", "compare", "--db-url", database, "--schema-file", file},
		{"schema", "diff", "--from", database, "--to", "file://" + file},
		{"migrations", "generate", "--db-url", database, "--schema-file", file, "--migrations-dir", c.TempDir(), "--name", "p"},
	} {
		c.Assert(runPtahIn(c, command...).Stderr, qt.Contains, want, qt.Commentf("%v", command))
	}

	applied := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file", file, "--auto-approve")
	c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
	c.Assert(applied.Stderr, qt.Contains, want)
	c.Assert(sqlServerColumnTexts(c, database, sqlServerRoutineHeaders), qt.DeepEquals, []string{"p @a,@b,@t"})
}
