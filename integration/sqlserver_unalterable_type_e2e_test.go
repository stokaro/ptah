//go:build integration

package integration_test

import (
	"testing"
	"unicode/utf8"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// TestCompatSQLServerFileUnalterableType_FailurePath applies a SQL file that
// changes a column in a way SQL Server refuses after the plan has started:
// measured on SQL Server 2025, an ALTER COLUMN to a rowversion fails with
// Msg 4927, one of a rowversion column with Msg 4928, one of its nullability
// with Msg 4927, and so does every change between text, ntext and image. The
// plan stops before its first statement, names the remedy, and the column
// keeps its type. Each table holds a row: the comparison reads no values for
// such a change, so a refusal of the cast, Msg 529 for a rowversion read as a
// datetime2, does not come first.
func TestCompatSQLServerFileUnalterableType_FailurePath(t *testing.T) {
	tests := []struct {
		name     string
		held     string
		setup    string
		declared string
		want     string
	}{
		{name: "int to rowversion", held: "int", setup: "n int NULL", declared: "n rowversion NULL",
			want: "dbo.t.n holds INT and is declared rowversion, and SQL Server refuses to change a column to a rowversion " +
				"with Msg 4927; in a migration written by hand, drop the column and add a rowversion column in its place, " +
				"which the server fills with new values: ALTER TABLE [dbo].[t] DROP COLUMN [n]; ALTER TABLE [dbo].[t] ADD [n] rowversion NULL"},
		{name: "rowversion to datetime2(6)", held: "timestamp", setup: "n rowversion NOT NULL", declared: "n datetime2(6) NOT NULL",
			want: "dbo.t.n holds a rowversion, and SQL Server refuses to change the type of a rowversion column with Msg 4928; " +
				"in a migration written by hand"},
		{name: "rowversion NOT NULL to NULL", held: "timestamp", setup: "n rowversion NOT NULL", declared: "n rowversion NULL",
			want: "dbo.t.n is a rowversion, and SQL Server refuses to change the nullability of a rowversion column with Msg 4927; " +
				"in a migration written by hand, drop the column and add it again, which fills it with new values: " +
				"ALTER TABLE [dbo].[t] DROP COLUMN [n]; ALTER TABLE [dbo].[t] ADD [n] rowversion NULL"},
		{name: "ntext to text", held: "ntext", setup: "n ntext NULL", declared: "n text NULL",
			want: "dbo.t.n holds NTEXT and is declared text, and SQL Server refuses that change with Msg 4927; " +
				"declare nvarchar(max) in a change of its own first, then text"},
		{name: "text to ntext", held: "text", setup: "n text NULL", declared: "n ntext NULL",
			want: "dbo.t.n holds TEXT and is declared ntext, and SQL Server refuses that change with Msg 4927; " +
				"declare varchar(max) in a change of its own first, then ntext"},
		{name: "image to text", held: "image", setup: "n image NULL", declared: "n text NULL",
			want: "dbo.t.n holds IMAGE and is declared text, and SQL Server refuses that change with Msg 4927; " +
				"declare varbinary(max), then varchar(max), each in a change of its own, then text"},
		{name: "text to image", held: "text", setup: "n text NULL", declared: "n image NULL",
			want: "dbo.t.n holds TEXT and is declared image, and SQL Server refuses that change with Msg 4927; " +
				"SQL Server converts it to bytes only through CONVERT, so in a migration written by hand: " +
				"ALTER TABLE [dbo].[t] ADD [n_new] image NULL; " +
				"UPDATE [dbo].[t] SET [n_new] = CONVERT(varbinary(max), CONVERT(varchar(max), [n])); " +
				"ALTER TABLE [dbo].[t] DROP COLUMN [n]; EXEC sp_rename N'[dbo].[t].[n_new]', N'n', N'COLUMN'"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := sqlServerTableOf(c, "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, "+test.setup+")",
				"INSERT INTO dbo.t (id) VALUES (1)")
			dev := sqlServerTableOf(c)

			applied := clirun.Run(c, clirun.Compat, clirun.Options{}, "schema", "apply", "--url", database,
				"--to", sqlServerCompatSchemaFile(c, "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, "+test.declared+");\n"),
				"--dev-url", dev, "--auto-approve")

			c.Assert(applied.ExitCode, qt.Equals, 1, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
			c.Assert(applied.Stderr, qt.Contains, test.want)
			c.Assert(sqlServerColumnType(c, database), qt.Equals, test.held)
		})
	}
}

// TestSchemaApplySQLServerTimestampOverARowversion_FailurePath applies a native
// schema file declaring a portable timestamp, a DATETIME2, over a rowversion
// column, which the catalog names TIMESTAMP. The comparison plans the change,
// as a comparison of the two files does, and the plan stops before its first
// statement, since SQL Server refuses to change a rowversion column with
// Msg 4928. With a precision the comparison read the rows first, and the
// server refused the cast of a rowversion to datetime2 with Msg 529.
func TestSchemaApplySQLServerTimestampOverARowversion_FailurePath(t *testing.T) {
	for _, declared := range []string{"timestamp", "timestamp(6)"} {
		t.Run(declared, func(t *testing.T) {
			c := qt.New(t)
			database := sqlServerTableOf(c, "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n rowversion NOT NULL)",
				"INSERT INTO dbo.t (id) VALUES (1)")
			document := sqlServerSchemaFile(c, "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n "+declared+" NOT NULL);\n")

			applied := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "apply", "--db-url", database, "--to", document,
				"--auto-approve")

			c.Assert(applied.ExitCode, qt.Equals, 2, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
			c.Assert(applied.Stderr, qt.Contains,
				"dbo.t.n holds a rowversion, and SQL Server refuses to change the type of a rowversion column with Msg 4928")
			c.Assert(applied.Stderr, qt.Not(qt.Contains), "529")
			c.Assert(sqlServerColumnType(c, database), qt.Equals, "timestamp")
		})
	}
}

// TestSchemaDiffSQLServerTextFileToImage_FailurePath diffs two native schema
// files whose column changes from a portable text to image. The comparison of
// two files names the current side's text by its family, varchar, and the
// plan takes the held type from the file, so the change is refused before any
// statement is written: SQL Server answers the ALTER COLUMN of the
// NVARCHAR(MAX) a portable text writes with Msg 206. Taken from the change, the
// held varchar read as a change SQL Server makes, and the diff wrote it.
func TestSchemaDiffSQLServerTextFileToImage_FailurePath(t *testing.T) {
	c := qt.New(t)
	from := sqlServerSchemaFile(c, "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n text NULL);\n")
	to := sqlServerSchemaFile(c, "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n image NULL);\n")

	diffed := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "diff", "--from", from, "--to", to, "--dev-url", sqlServerTableOf(c))

	c.Assert(diffed.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", diffed.Stdout, diffed.Stderr))
	c.Assert(diffed.Stderr, qt.Contains, "dbo.t.n holds text and is declared image, and SQL Server refuses that change")
	c.Assert(diffed.Stdout, qt.Not(qt.Contains), "ALTER COLUMN")
}

// TestCompatSQLServerFileDatetimeUnderAFrenchLogin_HappyPath is the control
// for the text a datetime is written as: run by a login whose default
// language is French, a change of a datetime column to varchar(25) keeps the
// French text whole, whose month names the database's code page holds.
func TestCompatSQLServerFileDatetimeUnderAFrenchLogin_HappyPath(t *testing.T) {
	c := qt.New(t)
	database := sqlServerTableOf(c, "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n datetime NULL)",
		"INSERT INTO dbo.t VALUES (1, '2020-01-01T12:34:00')")
	dev := sqlServerTableOf(c)
	french := sqlServerLogin(c, database, "French", "ALTER ROLE db_owner ADD MEMBER [%[1]s]")

	applied := clirun.Run(c, clirun.Compat, clirun.Options{}, "schema", "apply", "--url", french,
		"--to", sqlServerCompatSchemaFile(c, "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n varchar(25) NULL);\n"),
		"--dev-url", dev, "--auto-approve")

	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	c.Assert(sqlServerColumnType(c, database), qt.Equals, "varchar")
	c.Assert(sqlServerValueText(c, database), qt.Equals, "janv  1 2020 12:34PM")
}

// TestCompatSQLServerFileDatetimeUnderABulgarianLogin_FailurePath changes a
// datetime column to varchar as a login whose default language is Bulgarian.
// SQL Server writes 2020-09-01 12:34 with the Cyrillic name of September, in
// 25 characters: a database of SQL_Latin1_General_CP1_CI_AS stores each
// letter as ? at any length, and one of a UTF-8 collation stores the 25
// characters in 34 bytes, so varchar(25) and varchar(30) keep part of it.
// Measured on SQL Server 2025, each change runs with no error. The plan reads
// the rows in the run's session and stops before its first statement, naming
// the national types as the remedy, and the column keeps its type.
func TestCompatSQLServerFileDatetimeUnderABulgarianLogin_FailurePath(t *testing.T) {
	tests := []struct {
		name      string
		collation string
		declared  string
	}{
		{name: "a code page without the letters", collation: "SQL_Latin1_General_CP1_CI_AS", declared: "varchar(25)"},
		{name: "UTF-8 at 25 bytes", collation: "Latin1_General_100_CI_AS_SC_UTF8", declared: "varchar(25)"},
		{name: "UTF-8 at 30 bytes", collation: "Latin1_General_100_CI_AS_SC_UTF8", declared: "char(30)"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := sqlServerDatabaseHolding(c, test.collation, "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n datetime NULL)",
				"INSERT INTO dbo.t VALUES (1, '2020-09-01T12:34:00')")
			dev := sqlServerTableOf(c)
			bulgarian := sqlServerLogin(c, database, "Bulgarian", "ALTER ROLE db_owner ADD MEMBER [%[1]s]")

			applied := clirun.Run(c, clirun.Compat, clirun.Options{}, "schema", "apply", "--url", bulgarian,
				"--to", sqlServerCompatSchemaFile(c, "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n "+test.declared+" NULL);\n"),
				"--dev-url", dev, "--auto-approve")

			c.Assert(applied.ExitCode, qt.Equals, 1, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
			c.Assert(applied.Stderr, qt.Contains, "refusing a type change that writes each value as text in the session's language")
			c.Assert(applied.Stderr, qt.Contains, "where 1 row holds a value whose text the new type does not hold")
			c.Assert(applied.Stderr, qt.Contains, "declare nchar(25) or nvarchar(25), which hold the text of any value in any language")
			c.Assert(sqlServerColumnType(c, database), qt.Equals, "datetime")
		})
	}
}

// TestCompatSQLServerFileDatetimeUnderABulgarianLogin_HappyPath is the
// control: in a database of a UTF-8 collation, varchar(34) holds the 34 bytes
// of the Bulgarian text, so the change is planned and applied, and the value
// keeps its 25 characters with no ? among them.
func TestCompatSQLServerFileDatetimeUnderABulgarianLogin_HappyPath(t *testing.T) {
	c := qt.New(t)
	database := sqlServerDatabaseHolding(c, "Latin1_General_100_CI_AS_SC_UTF8",
		"CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n datetime NULL)", "INSERT INTO dbo.t VALUES (1, '2020-09-01T12:34:00')")
	dev := sqlServerTableOf(c)
	bulgarian := sqlServerLogin(c, database, "Bulgarian", "ALTER ROLE db_owner ADD MEMBER [%[1]s]")

	applied := clirun.Run(c, clirun.Compat, clirun.Options{}, "schema", "apply", "--url", bulgarian,
		"--to", sqlServerCompatSchemaFile(c, "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n varchar(34) NULL);\n"),
		"--dev-url", dev, "--auto-approve")

	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	c.Assert(sqlServerColumnType(c, database), qt.Equals, "varchar")
	text := sqlServerValueText(c, database)
	c.Assert(utf8.RuneCountInString(text), qt.Equals, 25)
	c.Assert(text, qt.Not(qt.Contains), "?")
}
