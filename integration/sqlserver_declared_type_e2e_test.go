//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// TestSchemaApplyKeepsASQLServerFileVarchar_HappyPath applies a SQL file that
// declares s varchar(20) to a database that holds no table, one that holds s
// as nvarchar(20), and one that holds it as varchar(20). The file is written
// in SQL Server's dialect, so the column is the single-byte varchar in each,
// and the next plan finds nothing to do. Mapped as a portable name, the
// column was created as NVARCHAR(20), and the comparison accepted both types
// against the file, so no plan changed the nvarchar column back
// (stokaro/ptah#7372).
func TestSchemaApplyKeepsASQLServerFileVarchar_HappyPath(t *testing.T) {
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
				"INSERT INTO dbo.t VALUES (1, N'caf\u00e9 ab  '), (2, NULL)",
			},
		},
		{name: "varchar", setup: []string{"CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n varchar(20) NULL)"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := sqlServerTableOf(c, test.setup...)
			document := sqlServerSchemaFile(c, "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n varchar(20) NULL);\n")

			applied := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "apply", "--db-url", database,
				"--schema-file", document, "--auto-approve")

			c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
			c.Assert(sqlServerColumnType(c, database), qt.Equals, "varchar")
			again := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "diff", "--from", database, "--to", document)
			c.Assert(again.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", again.Stdout, again.Stderr))
			c.Assert(again.Stdout, qt.Contains, "Schemas are synced")
		})
	}
}

// sqlServerVarcharValue answers dbo.t.n of row 1 in the database at url.
func sqlServerVarcharValue(c *qt.C, url string) string {
	c.Helper()
	var value string
	c.Assert(connectDevDialect(c, url).QueryRowContext(c.Context(), "SELECT n FROM dbo.t WHERE id = 1").Scan(&value), qt.IsNil)
	return value
}

// TestSQLServerFileVarcharKeepsCharacters_FailurePath changes an
// nvarchar(20) column holding N'Привет Ω' to the varchar(20) a SQL file
// declares, through schema apply and through a migration generated while the
// column held only ASCII. varchar holds the code page of the column's
// collation, and the server stores the value as '?????? O' with no error, so
// both refuse before the change, name the column, and keep the value. Without
// the check the change ran and the value was lost (stokaro/ptah#7372).
func TestSQLServerFileVarcharKeepsCharacters_FailurePath(t *testing.T) {
	const held = "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n nvarchar(20) NULL)"
	const unicode = "UPDATE dbo.t SET n = N'\u041f\u0440\u0438\u0432\u0435\u0442 \u03a9' WHERE id = 1"
	document := "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n varchar(20) NULL);\n"

	t.Run("schema apply", func(t *testing.T) {
		c := qt.New(t)
		database := sqlServerTableOf(c, held, "INSERT INTO dbo.t VALUES (1, NULL)", unicode)

		applied := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "apply", "--db-url", database,
			"--schema-file", sqlServerSchemaFile(c, document), "--auto-approve")

		c.Assert(applied.ExitCode, qt.Not(qt.Equals), 0)
		c.Assert(applied.Stdout+applied.Stderr, qt.Contains, `column "n" of table "dbo.t" from NVARCHAR(20) to varchar(20)`)
		c.Assert(applied.Stdout+applied.Stderr, qt.Contains, "keeps only the characters of the column's code page")
		c.Assert(sqlServerColumnType(c, database), qt.Equals, "nvarchar")
		c.Assert(sqlServerVarcharValue(c, database), qt.Equals, "\u041f\u0440\u0438\u0432\u0435\u0442 \u03a9")
	})
	t.Run("migrations up", func(t *testing.T) {
		c := qt.New(t)
		database := sqlServerTableOf(c, held, "INSERT INTO dbo.t VALUES (1, N'plain')")
		dir := sqlServerGenerated(c, database, document)
		up := sqlServerTableOf(c, held, "INSERT INTO dbo.t VALUES (1, NULL)", unicode)

		applied := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "up", "--db-url", up, "--migrations-dir", dir)

		c.Assert(applied.ExitCode, qt.Not(qt.Equals), 0)
		c.Assert(applied.Stdout+applied.Stderr, qt.Contains, "pre-migration check dbo.t.n")
		c.Assert(applied.Stdout+applied.Stderr, qt.Contains, "--allow-value-rounding")
		c.Assert(sqlServerColumnType(c, up), qt.Equals, "nvarchar")
		c.Assert(sqlServerVarcharValue(c, up), qt.Equals, "\u041f\u0440\u0438\u0432\u0435\u0442 \u03a9")
	})
}
