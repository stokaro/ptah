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
// datetime2 as 2, and varchar(4) stores a date as 2020. The plan stops before
// its first statement, and the column keeps its type and value
// (stokaro/ptah#7458, stokaro/ptah#7489).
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
			want: "whose values SQL Server writes as 10 characters, and is declared varchar(4)", text: "2020-01-01"},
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
