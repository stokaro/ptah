//go:build integration && unix

package integration_test

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// sqlServerVarcharProgramOutput is what the schema program of each test
// below prints: a SQL document that declares n varchar(20).
const sqlServerVarcharProgramOutput = "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n varchar(20) NULL);\n"

// sqlServerProgramOutputFile writes the document the program prints and
// returns its path. The program is cat, so these tests run where cat does.
func sqlServerProgramOutputFile(c *qt.C) string {
	c.Helper()
	path := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(path, []byte(sqlServerVarcharProgramOutput), 0o600), qt.IsNil)
	return path
}

// TestCompatExternalSchemaProgramReadsSQLServerTypes_HappyPath applies the
// output of an atlas.hcl data.external_schema program with ptah-compat to a
// database whose n is nvarchar(20). The output is read in SQL Server's own
// types, as a SQL schema file is on this surface, so varchar(20) is the
// single-byte varchar and the column changes to it. Read as a portable name,
// varchar(20) is nvarchar(20), and the apply finds nothing to do.
func TestCompatExternalSchemaProgramReadsSQLServerTypes_HappyPath(t *testing.T) {
	c := qt.New(t)
	database := sqlServerTableOf(c, "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n nvarchar(20) NULL)",
		"INSERT INTO dbo.t VALUES (1, N'abc')")
	dev := sqlServerTableOf(c)
	dir := c.TempDir()
	project := fmt.Sprintf(`data "external_schema" "app" {
  program = ["cat", %s]
}

env "dev" {
  src = data.external_schema.app.url
}
`, strconv.Quote(filepath.ToSlash(sqlServerProgramOutputFile(c))))
	c.Assert(os.WriteFile(filepath.Join(dir, "atlas.hcl"), []byte(project), 0o600), qt.IsNil)

	applied := clirun.Run(c, clirun.Compat, clirun.Options{Dir: dir}, "schema", "apply", "--env", "dev",
		"--url", database, "--dev-url", dev, "--auto-approve")

	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	c.Assert(sqlServerColumnType(c, database), qt.Equals, "varchar")
	c.Assert(sqlServerVarcharValue(c, database), qt.Equals, "abc")
}

// TestSchemaCompareSchemaCommandReadsPortableTypes_HappyPath compares the
// output of a native --schema-cmd program with a database whose n is
// nvarchar(20). The native ptah reads the output in portable names, as it
// reads a SQL schema file, so varchar(20) is the Unicode nvarchar(20) and
// nothing differs. Read in SQL Server's own types, the comparison reports a
// change of n to varchar(20).
func TestSchemaCompareSchemaCommandReadsPortableTypes_HappyPath(t *testing.T) {
	c := qt.New(t)
	database := sqlServerTableOf(c, "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n nvarchar(20) NULL)")

	compared := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "compare", "--db-url", database,
		"--schema-cmd", "cat "+sqlServerProgramOutputFile(c))

	c.Assert(compared.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", compared.Stdout, compared.Stderr))
	c.Assert(compared.Stdout, qt.Contains, "No schema differences detected.")
	c.Assert(sqlServerColumnType(c, database), qt.Equals, "nvarchar")
}
