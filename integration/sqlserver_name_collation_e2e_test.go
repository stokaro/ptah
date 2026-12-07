//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// sqlServerNamesInTwoCases are files that declare two names differing only in
// case, in a namespace SQL Server keeps under the database collation, and the
// refusal of each on a case-insensitive database. Measured on SQL Server 2025:
// under SQL_Latin1_General_CP1_CI_AS the server answers the second CREATE with
// Msg 2714, or Msg 1913 for an index, or Msg 2705 for a column, and under
// Latin1_General_CS_AS it creates both.
var sqlServerNamesInTwoCases = []struct {
	name, file, refusal string
	// created is what a case-sensitive database holds after the file, as
	// sqlServerUserObjects lists it, the apply log included.
	created []string
}{
	{
		name:    "a table beside a view",
		file:    "CREATE TABLE t (id int);\nGO\nCREATE VIEW T AS SELECT 1 AS x;\nGO\n",
		refusal: "target table dbo.t and view dbo.T may have the same catalog identity",
		created: []string{"U ptah_schema_apply_log", "U t", "V T"},
	},
	{
		name:    "two tables",
		file:    "CREATE TABLE t (id int);\nCREATE TABLE T (id int);\n",
		refusal: "target tables T and t may have the same catalog identity",
		created: []string{"U T", "U ptah_schema_apply_log", "U t"},
	},
	{
		name:    "two indexes of a table",
		file:    "CREATE TABLE t (id int);\nCREATE INDEX ix ON t (id);\nCREATE INDEX IX ON t (id);\n",
		refusal: "target indexes t.ix and t.IX conflict in the sqlserver namespace",
		created: []string{"U ptah_schema_apply_log", "U t"},
	},
	{
		name:    "two columns",
		file:    "CREATE TABLE t (id int, Id int);\n",
		refusal: "target columns t.id and t.Id may have the same catalog identity",
		created: []string{"U ptah_schema_apply_log", "U t"},
	},
}

// sqlServerCollationFile writes file into a fresh directory.
func sqlServerCollationFile(c *qt.C, file string) string {
	c.Helper()
	schema := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(schema, []byte(file), 0o600), qt.IsNil)
	return schema
}

// A file read for a connection compares its names under the collation of the
// database it is applied to (stokaro/ptah#7107). On a case-insensitive
// database, two names in two cases are one name: the plan is refused before
// any statement runs, rather than failing on the second CREATE.
func TestApplySQLServerNamesInTwoCasesCaseInsensitiveE2E(t *testing.T) {
	for _, test := range sqlServerNamesInTwoCases {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := sqlServerIdentityScratchDatabase(c)

			applied := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file", sqlServerCollationFile(c, test.file), "--auto-approve")

			c.Assert(applied.ExitCode, qt.Not(qt.Equals), 0, historyComment(applied))
			c.Assert(applied.Stderr, qt.Contains, test.refusal)
			c.Assert(sqlServerUserObjects(c, database), qt.HasLen, 0)
		})
	}
}

// The control: on a case-sensitive database the same files apply, every
// object is created, and a second apply plans nothing. A read that compared
// the names without case refused each of them.
func TestApplySQLServerNamesInTwoCasesCaseSensitiveE2E(t *testing.T) {
	for _, test := range sqlServerNamesInTwoCases {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.SQLServer),
				"ALTER DATABASE %[1]s SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE %[1]s", caseSensitiveSQLServerDatabase)
			schema := sqlServerCollationFile(c, test.file)

			applied := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file", schema, "--auto-approve")
			again := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file", schema, "--auto-approve")

			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			c.Assert(again.ExitCode, qt.Equals, 0, historyComment(again))
			c.Assert(again.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n")
			c.Assert(sqlServerUserObjects(c, database), qt.DeepEquals, test.created)
		})
	}
}
