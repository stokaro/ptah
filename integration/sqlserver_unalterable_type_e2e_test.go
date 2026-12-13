//go:build integration

package integration_test

import (
	"fmt"
	"regexp"
	"strings"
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
				"with Msg 4927; drop the column and add a rowversion column in its place, which the server fills with new values, " +
				"in a migration written by hand, each statement in a batch of its own:\n" +
				"ALTER TABLE [dbo].[t] DROP COLUMN [n];\nGO\nALTER TABLE [dbo].[t] ADD [n] rowversion NULL;\n"},
		{name: "rowversion to datetime2(6)", held: "timestamp", setup: "n rowversion NOT NULL", declared: "n datetime2(6) NOT NULL",
			want: "dbo.t.n holds a rowversion, and SQL Server refuses to change the type of a rowversion column with Msg 4928; " +
				"datetime2(6) keeps no rowversion whole, so no copy keeps the values"},
		{name: "rowversion NOT NULL to NULL", held: "timestamp", setup: "n rowversion NOT NULL", declared: "n rowversion NULL",
			want: "dbo.t.n is a rowversion, and SQL Server refuses to change the nullability of a rowversion column with Msg 4927; " +
				"drop the column and add it again, which fills it with new values, in a migration written by hand, " +
				"each statement in a batch of its own:\n" +
				"ALTER TABLE [dbo].[t] DROP COLUMN [n];\nGO\nALTER TABLE [dbo].[t] ADD [n] rowversion NULL;\n"},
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
				"declare varchar(max) in a change of its own first, then image"},
		{name: "nvarchar(max) to image", held: "nvarchar", setup: "n nvarchar(max) NULL", declared: "n image NULL",
			want: "dbo.t.n holds NVARCHAR(MAX) and is declared image, and SQL Server refuses that change with Msg 206 " +
				"(operand type clash); SQL Server converts the values to bytes only through CONVERT"},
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

// sqlServerRemedy runs, batch by batch, the statements a refusal prints for a
// migration written by hand, on the database at url, and answers the error of
// the first batch the server refuses.
func sqlServerRemedy(c *qt.C, url, stderr string) error {
	c.Helper()
	_, printed, found := strings.Cut(stderr, "each statement in a batch of its own:\n")
	c.Assert(found, qt.IsTrue, qt.Commentf("stderr:\n%s", stderr))
	printed, _, found = strings.Cut(printed, "\nThe new column is the table's last")
	c.Assert(found, qt.IsTrue, qt.Commentf("stderr:\n%s", stderr))
	conn := connectDevDialect(c, url)
	for batch := range strings.SplitSeq(printed, "\nGO\n") {
		if _, err := conn.ExecContext(c.Context(), batch); err != nil {
			return fmt.Errorf("%s: %w", batch, err)
		}
	}
	return nil
}

// TestCompatSQLServerUnalterableTypeRemedyKeepsTheValues_HappyPath runs the
// statements each refusal prints, one batch after another as sqlcmd runs a
// file, and reads the column back. Measured on SQL Server 2025, the text
// N'Ωμέγα 漢字' an ntext or nvarchar(max) column holds reaches image with
// every byte when it is read in nvarchar(max), and becomes Oµ??a ?? through
// varchar(max); a rowversion copied into bigint, binary(8) or varbinary(max)
// keeps its 8 bytes, the value before the copy, and so does one copied into
// image. Run as one batch the
// statements fail with Msg 207, since the batch compiles before the column it
// adds exists.
func TestCompatSQLServerUnalterableTypeRemedyKeepsTheValues_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		setup    string
		insert   string
		before   string
		declared string
		after    string
		held     string
	}{
		{name: "ntext to image", setup: "n ntext NULL", insert: "N'Ωμέγα 漢字'",
			before: "SELECT CONVERT(nvarchar(max), n) FROM dbo.t", declared: "n image NULL",
			after: "SELECT CONVERT(nvarchar(max), CONVERT(varbinary(max), n)) FROM dbo.t", held: "image"},
		{name: "nvarchar(max) to image", setup: "n nvarchar(max) NULL", insert: "N'Ωμέγα 漢字'",
			before: "SELECT n FROM dbo.t", declared: "n image NULL",
			after: "SELECT CONVERT(nvarchar(max), CONVERT(varbinary(max), n)) FROM dbo.t", held: "image"},
		{name: "rowversion to bigint NOT NULL", setup: "n rowversion NOT NULL", insert: "DEFAULT",
			before: "SELECT CONVERT(nvarchar(40), CONVERT(bigint, n)) FROM dbo.t", declared: "n bigint NOT NULL",
			after: "SELECT CONCAT(n, ' ', (SELECT is_nullable FROM sys.columns WHERE object_id = OBJECT_ID(N'dbo.t') AND name = N'n')) " +
				"FROM dbo.t", held: "bigint"},
		{name: "rowversion to binary(8)", setup: "n rowversion NOT NULL", insert: "DEFAULT",
			before: "SELECT CONVERT(nvarchar(40), CONVERT(varbinary(8), n), 1) FROM dbo.t", declared: "n binary(8) NULL",
			after: "SELECT CONVERT(nvarchar(40), n, 1) FROM dbo.t", held: "binary"},
		{name: "rowversion to varbinary(max)", setup: "n rowversion NOT NULL", insert: "DEFAULT",
			before: "SELECT CONVERT(nvarchar(40), CONVERT(varbinary(8), n), 1) FROM dbo.t", declared: "n varbinary(max) NULL",
			after: "SELECT CONVERT(nvarchar(40), n, 1) FROM dbo.t", held: "varbinary"},
		{name: "rowversion to image", setup: "n rowversion NOT NULL", insert: "DEFAULT",
			before: "SELECT CONVERT(nvarchar(40), CONVERT(varbinary(8), n), 1) FROM dbo.t", declared: "n image NULL",
			after: "SELECT CONVERT(nvarchar(40), CONVERT(varbinary(max), n), 1) FROM dbo.t", held: "image"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := sqlServerTableOf(c, "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, "+test.setup+")",
				"INSERT INTO dbo.t VALUES (1, "+test.insert+")")
			before := readCaseOnlyFact(c, database, test.before)
			applied := clirun.Run(c, clirun.Compat, clirun.Options{}, "schema", "apply", "--url", database,
				"--to", sqlServerCompatSchemaFile(c, "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, "+test.declared+");\n"),
				"--dev-url", sqlServerTableOf(c), "--auto-approve")
			c.Assert(applied.ExitCode, qt.Equals, 1, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))

			c.Assert(sqlServerRemedy(c, database, applied.Stderr), qt.IsNil)

			c.Assert(sqlServerColumnType(c, database), qt.Equals, test.held)
			c.Assert(readCaseOnlyFact(c, database, test.after), qt.Matches, regexp.QuoteMeta(before)+"( 0)?")
		})
	}
}

// TestCompatSQLServerRowversionRemedyCopiesNothing_FailurePath changes a
// rowversion column to a type that holds no rowversion whole. Measured on SQL
// Server 2025, a copy into datetime2(6) fails with Msg 206, and one into int
// or binary(4) keeps 4 of the 8 bytes with no error, so the refusal prints no
// copy: the statements it prints replace the column, which then holds NULL.
func TestCompatSQLServerRowversionRemedyCopiesNothing_FailurePath(t *testing.T) {
	for _, declared := range []string{"datetime2(6)", "int", "binary(4)"} {
		t.Run(declared, func(t *testing.T) {
			c := qt.New(t)
			database := sqlServerTableOf(c, "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n rowversion NOT NULL)",
				"INSERT INTO dbo.t (id) VALUES (1)")
			applied := clirun.Run(c, clirun.Compat, clirun.Options{}, "schema", "apply", "--url", database,
				"--to", sqlServerCompatSchemaFile(c, "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n "+declared+" NULL);\n"),
				"--dev-url", sqlServerTableOf(c), "--auto-approve")
			c.Assert(applied.ExitCode, qt.Equals, 1, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
			c.Assert(applied.Stderr, qt.Contains, declared+" keeps no rowversion whole, so no copy keeps the values")
			c.Assert(applied.Stderr, qt.Not(qt.Contains), "UPDATE")

			c.Assert(sqlServerRemedy(c, database, applied.Stderr), qt.IsNil)

			c.Assert(readCaseOnlyFact(c, database, "SELECT CONCAT(COUNT(*), ' ', COUNT(n)) FROM dbo.t"), qt.Equals, "1 0")
		})
	}
}

// TestCompatSQLServerRowversionRemedyToANotNullType_HappyPath changes a
// rowversion column of two rows to int NOT NULL with a default, runs the
// statements the refusal prints, and applies the schema again. The new column
// is added NOT NULL with the default, which the server gives both rows, so the
// second apply has nothing to change and exits 0. Added NULL, as for a column
// declared NULL, the second apply would plan ALTER COLUMN [n] int NOT NULL and
// fail with Msg 515. A named default is added under its name: added unnamed,
// the server names it, and the second apply drops it and adds it again.
func TestCompatSQLServerRowversionRemedyToANotNullType_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		declare string
	}{
		{name: "an unnamed default", declare: "n int NOT NULL DEFAULT 7"},
		{name: "a named default", declare: "n int NOT NULL CONSTRAINT df_n DEFAULT 7"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := sqlServerTableOf(c, "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n rowversion NOT NULL)",
				"INSERT INTO dbo.t (id) VALUES (1), (2)")
			dev := sqlServerTableOf(c)
			declared := sqlServerCompatSchemaFile(c, "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, "+test.declare+");\n")
			refused := clirun.Run(c, clirun.Compat, clirun.Options{}, "schema", "apply", "--url", database, "--to", declared,
				"--dev-url", dev, "--auto-approve")
			c.Assert(refused.ExitCode, qt.Equals, 1, qt.Commentf("stdout:\n%s\nstderr:\n%s", refused.Stdout, refused.Stderr))
			c.Assert(sqlServerRemedy(c, database, refused.Stderr), qt.IsNil)

			applied := clirun.Run(c, clirun.Compat, clirun.Options{}, "schema", "apply", "--url", database, "--to", declared,
				"--dev-url", dev, "--auto-approve")

			c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
			c.Assert(applied.Stdout, qt.Contains, "Schema is synced, no changes to be made\n")
			c.Assert(sqlServerColumnType(c, database), qt.Equals, "int")
			c.Assert(readCaseOnlyFact(c, database, "SELECT CONCAT(COUNT(*), ' ', SUM(n), ' ', "+
				"(SELECT is_nullable FROM sys.columns WHERE object_id = OBJECT_ID(N'dbo.t') AND name = N'n')) FROM dbo.t"), qt.Equals, "2 14 0")
		})
	}
}

// TestCompatSQLServerRowversionRemedyToANotNullType_FailurePath is the same
// change to int NOT NULL with no default. No value fills the rows the new
// column is added to, so the refusal prints no statement, asks for a default
// or NULL, and the column stays a rowversion.
func TestCompatSQLServerRowversionRemedyToANotNullType_FailurePath(t *testing.T) {
	c := qt.New(t)
	database := sqlServerTableOf(c, "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n rowversion NOT NULL)",
		"INSERT INTO dbo.t (id) VALUES (1), (2)")

	refused := clirun.Run(c, clirun.Compat, clirun.Options{}, "schema", "apply", "--url", database,
		"--to", sqlServerCompatSchemaFile(c, "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n int NOT NULL);\n"),
		"--dev-url", sqlServerTableOf(c), "--auto-approve")

	c.Assert(refused.ExitCode, qt.Equals, 1, qt.Commentf("stdout:\n%s\nstderr:\n%s", refused.Stdout, refused.Stderr))
	c.Assert(refused.Stderr, qt.Contains, "the column is declared NOT NULL with no default, so nothing fills the rows it is "+
		"added to: declare a default for it, and the refusal prints the statements that give it to every row, or declare it NULL")
	c.Assert(refused.Stderr, qt.Not(qt.Contains), "ALTER TABLE")
	c.Assert(sqlServerColumnType(c, database), qt.Equals, "timestamp")
}

// TestCompatSQLServerTextToImageThroughVarchar_HappyPath follows the refusal
// of text under image: varchar(max) in a change of its own, then image.
// Measured on SQL Server 2025, each ALTER COLUMN keeps every byte, of NULL, an
// empty value, a cp1252 é and 20 MB, where a CONVERT through varchar(max) is
// the only route for ntext.
func TestCompatSQLServerTextToImageThroughVarchar_HappyPath(t *testing.T) {
	c := qt.New(t)
	database := sqlServerTableOf(c, "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n text NULL)",
		"INSERT INTO dbo.t VALUES (1, NULL), (2, ''), (3, CONVERT(varchar(10), 0x636166E9)), (4, REPLICATE(CONVERT(varchar(max), 'x'), 20000000))")
	dev := sqlServerTableOf(c)
	before := readCaseOnlyFact(c, database, sqlServerLargeObjectBytes("CONVERT(varbinary(max), CONVERT(varchar(max), n))"))

	for _, declared := range []string{"varchar(max)", "image"} {
		applied := clirun.Run(c, clirun.Compat, clirun.Options{}, "schema", "apply", "--url", database,
			"--to", sqlServerCompatSchemaFile(c, "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n "+declared+" NULL);\n"),
			"--dev-url", dev, "--auto-approve")
		c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	}

	c.Assert(sqlServerColumnType(c, database), qt.Equals, "image")
	c.Assert(readCaseOnlyFact(c, database, sqlServerLargeObjectBytes("CONVERT(varbinary(max), n)")), qt.Equals, before)
}

// sqlServerLargeObjectBytes is the query that reads, for each row of dbo.t,
// whether n is NULL, its length in bytes and a hash of bytes, the expression
// that reads n as varbinary(max): SQL Server converts text to varbinary only
// through varchar (Msg 529).
func sqlServerLargeObjectBytes(bytes string) string {
	return `SELECT STRING_AGG(CONCAT(id, ':', IIF(n IS NULL, 'NULL',
	CONCAT(DATALENGTH(n), ' ', CONVERT(nvarchar(80), HASHBYTES('SHA2_256', ` + bytes + `), 1)))), ',')
	WITHIN GROUP (ORDER BY id) FROM dbo.t`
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
// files whose column changes from a portable text to image. A portable text is
// the NVARCHAR(MAX) the renderer writes for it, whose ALTER COLUMN to image SQL
// Server answers with Msg 206, so the change is refused before any statement
// is written, and the statements the refusal prints read the text in
// nvarchar(max). Run on a database the first file built, they keep
// N'Ωμέγα 漢字' byte for byte, where a CONVERT through varchar(max) stores
// Oµ??a ??.
func TestSchemaDiffSQLServerTextFileToImage_FailurePath(t *testing.T) {
	c := qt.New(t)
	from := sqlServerSchemaFile(c, "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n text NULL);\n")
	to := sqlServerSchemaFile(c, "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n image NULL);\n")
	database := sqlServerTableOf(c)
	built := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "apply", "--db-url", database, "--to", from, "--auto-approve")
	c.Assert(built.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", built.Stdout, built.Stderr))
	_, err := connectDevDialect(c, database).ExecContext(c.Context(), "INSERT INTO dbo.t VALUES (1, N'Ωμέγα 漢字')")
	c.Assert(err, qt.IsNil)

	diffed := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "diff", "--from", from, "--to", to, "--dev-url", sqlServerTableOf(c))

	c.Assert(diffed.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", diffed.Stdout, diffed.Stderr))
	c.Assert(diffed.Stderr, qt.Contains, "dbo.t.n holds NVARCHAR(MAX) and is declared image, and SQL Server refuses that "+
		"change with Msg 206 (operand type clash)")
	c.Assert(diffed.Stderr, qt.Contains, "CONVERT(varbinary(max), CONVERT(nvarchar(max), [n]))")
	c.Assert(diffed.Stdout, qt.Not(qt.Contains), "ALTER COLUMN")
	c.Assert(sqlServerRemedy(c, database, diffed.Stderr), qt.IsNil)
	c.Assert(readCaseOnlyFact(c, database, "SELECT CONVERT(nvarchar(max), CONVERT(varbinary(max), n)) FROM dbo.t"),
		qt.Equals, "Ωμέγα 漢字")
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

// TestCompatSQLServerFileDatetimeUnderADeclaredCollation_FailurePath changes
// a datetime column to varchar(25) COLLATE Cyrillic_General_CI_AS, in a
// database of SQL_Latin1_General_CP1_CI_AS, as a login whose default language
// is Bulgarian. The plan's ALTER COLUMN writes no COLLATE (stokaro/ptah#7373),
// so the column takes the database's default collation, and measured on SQL
// Server 2025 with the check waived the value is stored as
// "?????????  1 2020 12:34PM". The check reads the text in the database's
// default collation, the one the column takes, and refuses; a check in the
// declared collation would pass and the letters would be lost.
func TestCompatSQLServerFileDatetimeUnderADeclaredCollation_FailurePath(t *testing.T) {
	c := qt.New(t)
	database := sqlServerDatabaseHolding(c, "SQL_Latin1_General_CP1_CI_AS",
		"CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n datetime NULL)", "INSERT INTO dbo.t VALUES (1, '2020-09-01T12:34:00')")
	dev := sqlServerTableOf(c)
	bulgarian := sqlServerLogin(c, database, "Bulgarian", "ALTER ROLE db_owner ADD MEMBER [%[1]s]")

	applied := clirun.Run(c, clirun.Compat, clirun.Options{}, "schema", "apply", "--url", bulgarian,
		"--to", sqlServerCompatSchemaFile(c,
			"CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n varchar(25) COLLATE Cyrillic_General_CI_AS NULL);\n"),
		"--dev-url", dev, "--auto-approve")

	c.Assert(applied.ExitCode, qt.Equals, 1, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	c.Assert(applied.Stderr, qt.Contains, "refusing a type change that writes each value as text in the session's language, "+
		"cut to the length and to the code page of the database's default collation while the table holds values it would change")
	c.Assert(sqlServerColumnType(c, database), qt.Equals, "datetime")
}

// TestCompatSQLServerFileDatetimeUnderADeclaredCollation_HappyPath is the
// control: in a database of Cyrillic_General_CI_AS the column takes the
// Cyrillic default whatever collation varchar(25) declares, since the plan
// writes no COLLATE, so the check reads the Bulgarian text whole and the
// change is planned and applied with every letter kept.
func TestCompatSQLServerFileDatetimeUnderADeclaredCollation_HappyPath(t *testing.T) {
	c := qt.New(t)
	database := sqlServerDatabaseHolding(c, "Cyrillic_General_CI_AS",
		"CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n datetime NULL)", "INSERT INTO dbo.t VALUES (1, '2020-09-01T12:34:00')")
	dev := sqlServerTableOf(c)
	bulgarian := sqlServerLogin(c, database, "Bulgarian", "ALTER ROLE db_owner ADD MEMBER [%[1]s]")

	applied := clirun.Run(c, clirun.Compat, clirun.Options{}, "schema", "apply", "--url", bulgarian,
		"--to", sqlServerCompatSchemaFile(c,
			"CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n varchar(25) COLLATE SQL_Latin1_General_CP1_CI_AS NULL);\n"),
		"--dev-url", dev, "--auto-approve")

	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	c.Assert(sqlServerColumnType(c, database), qt.Equals, "varchar")
	text := sqlServerValueText(c, database)
	c.Assert(utf8.RuneCountInString(text), qt.Equals, 25)
	c.Assert(text, qt.Not(qt.Contains), "?")
}
