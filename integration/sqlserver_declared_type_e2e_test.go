//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// sqlServerCompatSchemaFile writes text as a SQL schema file and answers it as
// the file:// URL the compatibility binary takes.
func sqlServerCompatSchemaFile(c *qt.C, text string) string {
	c.Helper()
	document := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(document, []byte(text), 0o600), qt.IsNil)
	return "file://" + filepath.ToSlash(document)
}

// TestCompatSchemaApplyKeepsASQLServerFileVarchar_HappyPath applies a SQL file
// that declares n varchar(20) with ptah-compat to a database that holds no
// table, one that holds n as nvarchar(20), and one that holds it as
// varchar(20). The compatibility binary reads the file in SQL Server's own
// types, as the community binary does by running it on the dev database, so
// the column is the single-byte varchar in each, and the next diff finds
// nothing to do. Read as a portable name, the column was created as
// NVARCHAR(20), and the comparison accepted both types against the file, so
// no plan changed the nvarchar column back (stokaro/ptah#7372).
func TestCompatSchemaApplyKeepsASQLServerFileVarchar_HappyPath(t *testing.T) {
	tests := []struct {
		name  string
		setup []string
	}{
		{name: "no table"},
		{name: "nvarchar", setup: []string{"CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n nvarchar(20) NULL)"}},
		{
			name: "nvarchar holding the code page's characters",
			setup: []string{
				"CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n nvarchar(20) NULL)",
				"INSERT INTO dbo.t VALUES (1, N'café ab  '), (2, NULL)",
			},
		},
		{name: "varchar", setup: []string{"CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n varchar(20) NULL)"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := sqlServerTableOf(c, test.setup...)
			dev := sqlServerTableOf(c)
			document := sqlServerCompatSchemaFile(c, "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n varchar(20) NULL);\n")

			applied := clirun.Run(c, clirun.Compat, clirun.Options{}, "schema", "apply", "--url", database,
				"--to", document, "--dev-url", dev, "--auto-approve")

			c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
			c.Assert(sqlServerColumnType(c, database), qt.Equals, "varchar")
			again := clirun.Run(c, clirun.Compat, clirun.Options{}, "schema", "diff", "--from", database, "--to", document,
				"--dev-url", dev)
			c.Assert(again.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", again.Stdout, again.Stderr))
			c.Assert(again.Stdout, qt.Equals, "Schemas are synced, no changes to be made.\n")
		})
	}
}

// TestSchemaApplyKeepsPortableSQLServerFileVarchar_HappyPath is the native
// control: ptah reads a SQL schema file in portable names, so the same file
// creates n as nvarchar(20), and a database holding nvarchar(20) is synced
// with it.
func TestSchemaApplyKeepsPortableSQLServerFileVarchar_HappyPath(t *testing.T) {
	c := qt.New(t)
	database := sqlServerTableOf(c)
	document := sqlServerSchemaFile(c, "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n varchar(20) NULL);\n")

	applied := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "apply", "--db-url", database,
		"--schema-file", document, "--auto-approve")

	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	c.Assert(sqlServerColumnType(c, database), qt.Equals, "nvarchar")
	again := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "diff", "--from", database, "--to", document)
	c.Assert(again.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", again.Stdout, again.Stderr))
	c.Assert(again.Stdout, qt.Contains, "Schemas are synced")
}

// sqlServerVarcharValue answers dbo.t.n of row 1 in the database at url.
func sqlServerVarcharValue(c *qt.C, url string) string {
	c.Helper()
	var value string
	c.Assert(connectDevDialect(c, url).QueryRowContext(c.Context(), "SELECT n FROM dbo.t WHERE id = 1").Scan(&value), qt.IsNil)
	return value
}

// TestCompatSQLServerFileVarcharKeepsCharacters_FailurePath changes a
// national character column to the varchar(20) a SQL file declares, with
// ptah-compat. varchar holds the code page of its collation, and the server
// stores a character outside it as ? with no error, so the apply reads the
// rows first, refuses before the change, names the column, and keeps the
// value. Without the check the change ran and the value was lost
// (stokaro/ptah#7372).
//
// The ALTER COLUMN writes no COLLATE, so the column takes the database's
// default collation, SQL_Latin1_General_CP1_CI_AS here: a Cyrillic column
// holding N'Привет' loses it too, where a cast in the column's own collation
// keeps every character. The check reads an ntext column, whose value RTRIM
// refuses with Msg 8116 (stokaro/ptah#7487).
func TestCompatSQLServerFileVarcharKeepsCharacters_FailurePath(t *testing.T) {
	tests := []struct {
		name  string
		setup []string
		want  string
		held  string
		value string
	}{
		{
			name:  "nvarchar of the database collation",
			setup: []string{"CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n nvarchar(20) NULL)", "INSERT INTO dbo.t VALUES (1, N'Привет Ω')"},
			want:  `column "n" of table "dbo.t" from NVARCHAR(20) to varchar(20), where 1 row holds a value with a character the code page lacks`,
			held:  "nvarchar",
			value: "Привет Ω",
		},
		{
			name: "nvarchar of a Cyrillic collation",
			setup: []string{
				"CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n nvarchar(20) COLLATE Cyrillic_General_CI_AS NULL)",
				"INSERT INTO dbo.t VALUES (1, N'Привет')",
			},
			want:  `column "n" of table "dbo.t" from NVARCHAR(20) to varchar(20), where 1 row holds a value with a character the code page lacks`,
			held:  "nvarchar",
			value: "Привет",
		},
		{
			name:  "ntext",
			setup: []string{"CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n ntext NULL)", "INSERT INTO dbo.t VALUES (1, N'Привет Ω')"},
			want:  `column "n" of table "dbo.t" from NTEXT to varchar(20), where 1 row holds a value with a character the code page lacks`,
			held:  "ntext",
			value: "Привет Ω",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := sqlServerTableOf(c, test.setup...)
			dev := sqlServerTableOf(c)

			applied := clirun.Run(c, clirun.Compat, clirun.Options{}, "schema", "apply", "--url", database,
				"--to", sqlServerCompatSchemaFile(c, "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n varchar(20) NULL);\n"),
				"--dev-url", dev, "--auto-approve")

			c.Assert(applied.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
			c.Assert(applied.Stderr, qt.Contains, test.want)
			c.Assert(applied.Stderr, qt.Contains, "PTAH_ALLOW_VALUE_ROUNDING=1")
			c.Assert(sqlServerColumnType(c, database), qt.Equals, test.held)
			c.Assert(sqlServerVarcharValue(c, database), qt.Equals, test.value)
		})
	}
}

// TestCompatSQLServerFilePortableName_FailurePath applies a SQL file that
// declares a portable name SQL Server has no type of. ptah-compat reads the
// file in the server's own types, so it refuses the name before it plans,
// names the type to declare instead, and leaves the database without the
// table. Written as it stands, the CREATE TABLE fails on the server with
// Msg 2715.
func TestCompatSQLServerFilePortableName_FailurePath(t *testing.T) {
	tests := []struct {
		name   string
		column string
		want   string
	}{
		{name: "boolean", column: "f boolean NULL", want: `column "f" declares type "boolean", which SQL Server does not have; this command reads a SQL schema file in SQL Server's own types, so declare BIT`},
		{name: "bytea", column: "f bytea NULL", want: `column "f" declares type "bytea", which SQL Server does not have; this command reads a SQL schema file in SQL Server's own types, so declare VARBINARY(MAX)`},
		{name: "citext", column: "f citext NULL", want: `column "f" declares type "citext", which SQL Server does not have; this command reads a SQL schema file in SQL Server's own types, so declare NVARCHAR(MAX)`},
		{name: "timestamptz", column: "f timestamptz NULL", want: `column "f" declares type "timestamptz", which SQL Server does not have; this command reads a SQL schema file in SQL Server's own types, so declare DATETIMEOFFSET`},
		{name: "serial", column: "f serial", want: `column "f" declares type "serial", which SQL Server does not have; this command reads a SQL schema file in SQL Server's own types, so declare INT IDENTITY(1,1)`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := sqlServerTableOf(c)
			dev := sqlServerTableOf(c)

			applied := clirun.Run(c, clirun.Compat, clirun.Options{}, "schema", "apply", "--url", database,
				"--to", sqlServerCompatSchemaFile(c, "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, "+test.column+");\n"),
				"--dev-url", dev, "--auto-approve")

			c.Assert(applied.ExitCode, qt.Equals, 1, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
			c.Assert(applied.Stderr, qt.Contains, test.want)
			c.Assert(sqlServerTableCount(c, database), qt.Equals, 0)
		})
	}
}

// sqlServerTableCount answers how many user tables the database at url holds.
func sqlServerTableCount(c *qt.C, url string) int {
	c.Helper()
	var count int
	c.Assert(connectDevDialect(c, url).QueryRowContext(c.Context(),
		"SELECT COUNT(*) FROM sys.tables WHERE is_ms_shipped = 0").Scan(&count), qt.IsNil)
	return count
}

// TestCompatSQLServerFileBareVarchar_FailurePath applies a SQL file that
// declares n varchar, with no length, over a column that holds nvarchar(max).
// SQL Server creates such a column as varchar(1), so the ALTER COLUMN failed
// with Msg 2628 after the plan had started. The plan stops before its first
// statement, names the column and the length, and the column keeps its type
// and value (stokaro/ptah#7458).
func TestCompatSQLServerFileBareVarchar_FailurePath(t *testing.T) {
	c := qt.New(t)
	database := sqlServerTableOf(c, "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n nvarchar(max) NULL)",
		"INSERT INTO dbo.t VALUES (1, N'abc')")
	dev := sqlServerTableOf(c)

	applied := clirun.Run(c, clirun.Compat, clirun.Options{}, "schema", "apply", "--url", database,
		"--to", sqlServerCompatSchemaFile(c, "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n varchar NULL);\n"),
		"--dev-url", dev, "--auto-approve")

	c.Assert(applied.ExitCode, qt.Equals, 1, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	c.Assert(applied.Stderr, qt.Contains, "dbo.t.n is declared varchar with no length, which SQL Server creates as varchar(1), "+
		"and the column holds NVARCHAR(MAX), so a longer value fails the ALTER COLUMN with Msg 2628")
	c.Assert(sqlServerColumnType(c, database), qt.Equals, "nvarchar")
	c.Assert(sqlServerVarcharValue(c, database), qt.Equals, "abc")
}

// TestCompatSQLServerFileCutsValues_FailurePath applies a SQL file that
// changes a number or a time to a character type its values do not fit, a
// change SQL Server makes with each value cut and no error: measured on SQL
// Server 2025, a bare varchar stores an int holding 1234 as *, and a date or
// datetime2 as 2, varchar(4) stores a date as 2020, varchar(3) stores an int
// holding 1234 as *, varchar(18) stores a datetime as Jan  1 2020 12:34P in
// English, and binary(2) stores an int holding 70000 as 0x1170. The plan stops
// before its first statement, and the column keeps its type and value. A
// datetime under varchar is refused by a read of the rows, in the session's
// language; under nvarchar, by its length.
func TestCompatSQLServerFileCutsValues_FailurePath(t *testing.T) {
	tests := []struct {
		name     string
		held     string
		value    string
		declared string
		want     string
		text     string
	}{
		{name: "int under a bare varchar", held: "int", value: "1234", declared: "varchar",
			want: "so the ALTER COLUMN stores each value cut to fit, or * for a number, and SQL Server reports no error", text: "1234"},
		{name: "date under a bare varchar", held: "date", value: "'2020-01-01'", declared: "varchar",
			want: "so the ALTER COLUMN stores each value cut to fit", text: "2020-01-01"},
		{name: "datetime2 under a bare varchar", held: "datetime2", value: "'2020-01-01'", declared: "varchar",
			want: "so the ALTER COLUMN stores each value cut to fit", text: "2020-01-01 00:00:00.0000000"},
		{name: "date under varchar(4)", held: "date", value: "'2020-01-01'", declared: "varchar(4)",
			want: "whose values SQL Server writes as up to 10 characters, and is declared varchar(4)", text: "2020-01-01"},
		{name: "datetime under one character less than its English text", held: "datetime", value: "'2020-01-01T12:34:00'",
			declared: "varchar(18)",
			want: "refusing a type change that writes each value as text in the session's language, cut to the length and to the code page " +
				"of the database's default collation, while the table holds values it would change: " +
				`column "n" of table "dbo.t" from DATETIME to varchar(18), ` +
				"where 1 row holds a value whose text the new type does not hold",
			text: "Jan  1 2020 12:34PM"},
		{name: "datetime under nvarchar(19)", held: "datetime", value: "'2020-01-01T12:34:00'", declared: "nvarchar(19)",
			want: "whose values SQL Server writes as up to 25 characters, and is declared nvarchar(19)", text: "Jan  1 2020 12:34PM"},
		{name: "int under varchar(3)", held: "int", value: "1234", declared: "varchar(3)",
			want: "whose values SQL Server writes as up to 11 characters, and is declared varchar(3), " +
				"so the ALTER COLUMN stores * for a value that does not fit", text: "1234"},
		{name: "smallint under char(5)", held: "smallint", value: "-12345", declared: "char(5)",
			want: "whose values SQL Server writes as up to 6 characters, and is declared char(5), so the ALTER COLUMN stores * " +
				"for a value that does not fit and SQL Server reports no error; declare a length of at least 6, or nchar(5), " +
				"which refuses a value that does not fit", text: "-12345"},
		{name: "int under binary(2)", held: "int", value: "70000", declared: "binary(2)",
			want: "dbo.t.n holds INT, which SQL Server stores in 4 bytes, and is declared binary(2), so the ALTER COLUMN keeps " +
				"the low 2 bytes of each value and SQL Server reports no error; declare a length of at least 4", text: "70000"},
		{name: "smallint under varbinary(1)", held: "smallint", value: "300", declared: "varbinary(1)",
			want: "dbo.t.n holds SMALLINT, which SQL Server stores in 2 bytes, and is declared varbinary(1)", text: "300"},
		{name: "tinyint under varchar(2)", held: "tinyint", value: "255", declared: "varchar(2)",
			want: "whose values SQL Server writes as up to 3 characters, and is declared varchar(2)", text: "255"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := sqlServerTableOf(c, "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n "+test.held+" NULL)",
				"INSERT INTO dbo.t VALUES (1, "+test.value+")")
			dev := sqlServerTableOf(c)

			applied := clirun.Run(c, clirun.Compat, clirun.Options{}, "schema", "apply", "--url", database,
				"--to", sqlServerCompatSchemaFile(c, "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n "+test.declared+" NULL);\n"),
				"--dev-url", dev, "--auto-approve")

			c.Assert(applied.ExitCode, qt.Equals, 1, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
			c.Assert(applied.Stderr, qt.Contains, test.want)
			c.Assert(sqlServerColumnType(c, database), qt.Equals, test.held)
			c.Assert(sqlServerValueText(c, database), qt.Equals, test.text)
		})
	}
}

// TestSchemaApplySQLServerBareCharCutsADate_FailurePath applies a native
// schema file that declares a bare char over a date column. SQL Server
// creates the column as one character and stores 2020-01-01 as 2 with no
// error, so the plan stops before its first statement (stokaro/ptah#7489).
func TestSchemaApplySQLServerBareCharCutsADate_FailurePath(t *testing.T) {
	c := qt.New(t)
	database := sqlServerTableOf(c, "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n date NULL)",
		"INSERT INTO dbo.t VALUES (1, '2020-01-01')")
	document := sqlServerSchemaFile(c, "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n char NULL);\n")

	applied := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "apply", "--db-url", database, "--to", document, "--auto-approve")

	c.Assert(applied.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	c.Assert(applied.Stderr, qt.Contains, "so the ALTER COLUMN stores each value cut to fit")
	c.Assert(sqlServerColumnType(c, database), qt.Equals, "date")
	c.Assert(sqlServerValueText(c, database), qt.Equals, "2020-01-01")
}

// sqlServerValueText reads dbo.t.n of the row whose id is 1 as SQL Server
// writes it as text.
func sqlServerValueText(c *qt.C, database string) string {
	c.Helper()
	var value string
	c.Assert(connectDevDialect(c, database).QueryRowContext(c.Context(),
		"SELECT CONVERT(nvarchar(60), n) FROM dbo.t WHERE id = 1").Scan(&value), qt.IsNil)
	return value
}

// TestCompatSQLServerFileStatedVarchar_HappyPath is the control: the same
// change with the length stated is planned and applied.
func TestCompatSQLServerFileStatedVarchar_HappyPath(t *testing.T) {
	c := qt.New(t)
	database := sqlServerTableOf(c, "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n nvarchar(max) NULL)",
		"INSERT INTO dbo.t VALUES (1, N'abc')")
	dev := sqlServerTableOf(c)

	applied := clirun.Run(c, clirun.Compat, clirun.Options{}, "schema", "apply", "--url", database,
		"--to", sqlServerCompatSchemaFile(c, "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n varchar(3) NULL);\n"),
		"--dev-url", dev, "--auto-approve")

	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	c.Assert(sqlServerColumnType(c, database), qt.Equals, "varchar")
	c.Assert(sqlServerVarcharValue(c, database), qt.Equals, "abc")
}

// sqlServerTypeNameTestDir writes schema.sql, which declares n varchar(20),
// and a case asserting the type SQL Server gives n, and returns the
// directory holding both.
func sqlServerTypeNameTestDir(c *qt.C, wantType string) string {
	c.Helper()
	dir := c.TempDir()
	c.Assert(os.WriteFile(filepath.Join(dir, "schema.sql"),
		[]byte("CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n varchar(20) NULL);\n"), 0o600), qt.IsNil)
	c.Assert(os.MkdirAll(filepath.Join(dir, "cases"), 0o750), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "cases", "cases.yaml"), []byte(`cases:
  - name: read the type of n
    steps:
      - name: type
        assert:
          query: SELECT DATA_TYPE FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_NAME = 't' AND COLUMN_NAME = 'n'
          scalar: `+wantType+`
`), 0o600), qt.IsNil)
	return dir
}

// TestCompatSchemaTestReadsSQLServerTypes_HappyPath runs ptah-compat schema
// test over a SQL file that declares n varchar(20). The file is read in SQL
// Server's own types, as `schema apply` reads it on this surface, so the case
// finds the single-byte varchar. The run claims the --dev-url database and
// empties it on the way out, so the table the run built is gone afterwards
// (stokaro/ptah#7491).
func TestCompatSchemaTestReadsSQLServerTypes_HappyPath(t *testing.T) {
	c := qt.New(t)
	dev := sqlServerTableOf(c)

	run := clirun.Run(c, clirun.Compat, clirun.Options{Dir: sqlServerTypeNameTestDir(c, "varchar")},
		"schema", "test", "-u", "file://schema.sql", "cases", "--dev-url", dev)

	c.Assert(run.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", run.Stdout, run.Stderr))
	c.Assert(run.Stdout, qt.Contains, "1 cases, 1 passed, 0 failed")
	c.Assert(sqlServerTableCount(c, dev), qt.Equals, 0)
}

// TestCompatSchemaTestRefusesADevDatabaseHoldingATable_FailurePath runs
// ptah-compat schema test over a --dev-url database that holds a table. The
// reset at the end of the run would drop it, so the run is refused before
// any case runs and the table stays.
func TestCompatSchemaTestRefusesADevDatabaseHoldingATable_FailurePath(t *testing.T) {
	c := qt.New(t)
	dev := sqlServerTableOf(c, "CREATE TABLE dbo.kept (id int NOT NULL PRIMARY KEY)")

	run := clirun.Run(c, clirun.Compat, clirun.Options{Dir: sqlServerTypeNameTestDir(c, "varchar")},
		"schema", "test", "-u", "file://schema.sql", "cases", "--dev-url", dev)

	c.Assert(run.ExitCode, qt.Equals, 1, qt.Commentf("stdout:\n%s\nstderr:\n%s", run.Stdout, run.Stderr))
	c.Assert(run.Stderr, qt.Contains, "is not clean")
	c.Assert(sqlServerTableCount(c, dev), qt.Equals, 1)
}

// TestSchemaTestReadsPortableSQLServerTypes_HappyPath runs the native ptah
// schema test over the same file. The native command reads it in portable
// names, so the case finds the Unicode nvarchar, and the throwaway --db-url
// database keeps the table the run built.
func TestSchemaTestReadsPortableSQLServerTypes_HappyPath(t *testing.T) {
	c := qt.New(t)
	dev := sqlServerTableOf(c)

	run := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: sqlServerTypeNameTestDir(c, "nvarchar")},
		"schema", "test", "--dir", "cases", "--schema-file", "schema.sql", "--db-url", dev)

	c.Assert(run.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", run.Stdout, run.Stderr))
	c.Assert(run.Stdout, qt.Contains, "1 cases, 1 passed, 0 failed")
	c.Assert(sqlServerTableCount(c, dev), qt.Equals, 1)
}

// TestCompatSQLServerFileTypeSynonyms_HappyPath applies a SQL file whose
// columns use the SQL-standard spellings SQL Server takes for its character
// types, char varying(20) and national character varying(20), with
// ptah-compat. The server builds varchar(20) and nvarchar(20), and the next
// diff compares each spelling with the type it built and finds nothing to do.
// The parser refused both spellings (stokaro/ptah#7491).
func TestCompatSQLServerFileTypeSynonyms_HappyPath(t *testing.T) {
	c := qt.New(t)
	database := sqlServerTableOf(c)
	dev := sqlServerTableOf(c)
	document := sqlServerCompatSchemaFile(c, "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, "+
		"n char varying(20) NULL, w national character varying(20) NULL);\n")

	applied := clirun.Run(c, clirun.Compat, clirun.Options{}, "schema", "apply", "--url", database,
		"--to", document, "--dev-url", dev, "--auto-approve")

	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	var types string
	c.Assert(connectDevDialect(c, database).QueryRowContext(c.Context(),
		"SELECT STRING_AGG(DATA_TYPE + '(' + CAST(CHARACTER_MAXIMUM_LENGTH AS varchar(10)) + ')', ',') "+
			"WITHIN GROUP (ORDER BY COLUMN_NAME) FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_NAME = 't' AND COLUMN_NAME <> 'id'").Scan(&types),
		qt.IsNil)
	c.Assert(types, qt.Equals, "varchar(20),nvarchar(20)")
	again := clirun.Run(c, clirun.Compat, clirun.Options{}, "schema", "diff", "--from", database, "--to", document,
		"--dev-url", dev)
	c.Assert(again.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", again.Stdout, again.Stderr))
	c.Assert(again.Stdout, qt.Equals, "Schemas are synced, no changes to be made.\n")
}

// TestCompatSchemaInspectSQLServerFileWithTheSQLHelper_HappyPath inspects a
// SQL file on a SQL Server dev database with ptah-compat and writes the plan
// that creates it through the template helper sql. The plan compares names
// under the database collation, which only the server knows, so it asks the
// dev database; with the server description alone the comparison was refused
// as an invalid identifier semantics snapshot (stokaro/ptah#7491).
func TestCompatSchemaInspectSQLServerFileWithTheSQLHelper_HappyPath(t *testing.T) {
	c := qt.New(t)
	dev := sqlServerTableOf(c)
	document := sqlServerCompatSchemaFile(c, "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n varchar(20) NULL);\n")

	inspected := clirun.Run(c, clirun.Compat, clirun.Options{}, "schema", "inspect", "--url", document,
		"--dev-url", dev, "--format", "{{ sql . }}")

	c.Assert(inspected.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", inspected.Stdout, inspected.Stderr))
	c.Assert(inspected.Stdout, qt.Contains, "-- Create \"t\" table\nCREATE TABLE [dbo].[t] (")
	c.Assert(inspected.Stdout, qt.Contains, "[n] VARCHAR(20)")
	c.Assert(sqlServerTableCount(c, dev), qt.Equals, 0)
}

// TestCompatSchemaInspectSQLServerDatabaseWithTheSQLHelper_HappyPath is the
// same helper over a SQL Server database the command reads.
func TestCompatSchemaInspectSQLServerDatabaseWithTheSQLHelper_HappyPath(t *testing.T) {
	c := qt.New(t)
	database := sqlServerTableOf(c, "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n varchar(20) NULL)")

	inspected := clirun.Run(c, clirun.Compat, clirun.Options{}, "schema", "inspect", "--url", database,
		"--format", "{{ sql . }}")

	c.Assert(inspected.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", inspected.Stdout, inspected.Stderr))
	c.Assert(inspected.Stdout, qt.Contains, "-- Create \"t\" table\nCREATE TABLE [dbo].[t] (")
	c.Assert(inspected.Stdout, qt.Contains, "[n] VARCHAR(20)")
}
