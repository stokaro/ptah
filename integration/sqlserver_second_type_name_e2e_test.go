//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// sqlServerColumnShapes lists each column of dbo.t as name, user type and
// nullability, in column order.
func sqlServerColumnShapes(c *qt.C, url string) []string {
	c.Helper()
	rows, err := connectDevDialect(c, url).QueryContext(c.Context(),
		"SELECT CONCAT(name, N' ', TYPE_NAME(user_type_id), N' ', CASE is_nullable WHEN 1 THEN N'NULL' ELSE N'NOT NULL' END) "+
			"FROM sys.columns WHERE object_id = OBJECT_ID(N'dbo.t') ORDER BY column_id")
	c.Assert(err, qt.IsNil)
	defer func() { c.Assert(rows.Close(), qt.IsNil) }()
	var shapes []string
	for rows.Next() {
		var shape string
		c.Assert(rows.Scan(&shape), qt.IsNil)
		shapes = append(shapes, shape)
	}
	c.Assert(rows.Err(), qt.IsNil)
	return shapes
}

// sqlServerSecondTypeNames is a SQL file that declares rowversion, sysname
// with and without NULL, and dec, and the columns the server builds from it.
const sqlServerSecondTypeNames = "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, af rowversion, v sysname NULL, w sysname, y dec(5,1) NULL);\n"

var sqlServerSecondTypeNameColumns = []string{"id int NOT NULL", "af timestamp NOT NULL", "v sysname NULL", "w sysname NOT NULL", "y decimal NULL"}

// TestSchemaApplySQLServerSecondTypeNames_HappyPath applies
// [sqlServerSecondTypeNames] with ptah, then diffs the database against the
// file. The server reports the three types as timestamp, sysname over
// nvarchar(128) and decimal, and builds a rowversion or sysname column NOT
// NULL unless it says NULL. Without the fold the second plan altered each
// column on every run: the rowversion one fails with Msg 4927, and `v sysname
// NULL` had been created NOT NULL because the CREATE TABLE left its NULL out
// (stokaro/ptah#7460).
func TestSchemaApplySQLServerSecondTypeNames_HappyPath(t *testing.T) {
	c := qt.New(t)
	database := sqlServerTableOf(c)
	document := sqlServerSchemaFile(c, sqlServerSecondTypeNames)

	applied := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "apply", "--db-url", database,
		"--schema-file", document, "--auto-approve")

	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	c.Assert(sqlServerColumnShapes(c, database), qt.DeepEquals, sqlServerSecondTypeNameColumns)
	again := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "diff", "--from", database, "--to", document)
	c.Assert(again.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", again.Stdout, again.Stderr))
	c.Assert(again.Stdout, qt.Equals, "Schemas are synced, no changes to be made.\n")
}

// TestCompatSchemaApplySQLServerSecondTypeNames_HappyPath is
// [TestSchemaApplySQLServerSecondTypeNames_HappyPath] with ptah-compat, which
// reads the file in SQL Server's own types.
func TestCompatSchemaApplySQLServerSecondTypeNames_HappyPath(t *testing.T) {
	c := qt.New(t)
	database := sqlServerTableOf(c)
	dev := sqlServerTableOf(c)
	document := sqlServerCompatSchemaFile(c, sqlServerSecondTypeNames)

	applied := clirun.Run(c, clirun.Compat, clirun.Options{}, "schema", "apply", "--url", database,
		"--to", document, "--dev-url", dev, "--auto-approve")

	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	c.Assert(sqlServerColumnShapes(c, database), qt.DeepEquals, sqlServerSecondTypeNameColumns)
	again := clirun.Run(c, clirun.Compat, clirun.Options{}, "schema", "diff", "--from", database, "--to", document,
		"--dev-url", dev)
	c.Assert(again.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", again.Stdout, again.Stderr))
	c.Assert(again.Stdout, qt.Equals, "Schemas are synced, no changes to be made.\n")
}
