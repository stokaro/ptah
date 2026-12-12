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
