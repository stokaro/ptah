//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// clickHouseGroupedTupleSchema declares a default in a group around a tuple,
// which ClickHouse 24.10 reads as a tuple holding (1, 2) and 26.3 and 26.11
// read as (1, 2).
const clickHouseGroupedTupleSchema = "CREATE TABLE refused (id UInt64, c Tuple(UInt8, UInt8) DEFAULT ((1, 2))) " +
	"ENGINE = MergeTree ORDER BY id;\n"

// TestClickHouseGroupedTupleDefaultE2E reads a table whose default was
// written ((a, b)), which 26.11 reports in that spelling and 24.10 and 26.3
// report as (a, b). The inspected document holds (a, b) in both formats and
// compares unchanged; without the reader's rewrite the inspected SQL on 26.11
// is refused when it is read back. A schema file that writes ((1, 2)) is
// refused before anything runs, and the database is left as it was.
func TestClickHouseGroupedTupleDefaultE2E(t *testing.T) {
	c := qt.New(t)
	tests := []struct {
		server string
		url    string
	}{
		{server: "current", url: dbtarget.URL(c, dbtarget.ClickHouse)},
		{server: "24.10", url: dbtarget.URL(c, dbtarget.ClickHouse2410)},
	}
	for _, test := range tests {
		t.Run(test.server, func(t *testing.T) {
			c := qt.New(t)
			database := createdDevDialectDatabase(c, test.url, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			conn := connectDevDialect(c, database)
			statement := "CREATE TABLE t (id UInt64, a UInt8, b UInt8, c Tuple(UInt8, UInt8) DEFAULT ((a, b))) " +
				"ENGINE = MergeTree ORDER BY id"
			_, err := conn.ExecContext(c.Context(), statement)
			c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))

			dir := c.TempDir()
			sqlFile, hclFile, refusedFile := filepath.Join(dir, "schema.sql"), filepath.Join(dir, "schema.hcl"), filepath.Join(dir, "refused.sql")
			inspectedSQL := runPtahIn(c, "schema", "inspect", "--db-url", database, "--format", "sql")
			c.Assert(os.WriteFile(sqlFile, []byte(inspectedSQL.Stdout), 0o600), qt.IsNil)
			inspectedHCL := runPtahIn(c, "schema", "inspect", "--db-url", database)
			c.Assert(os.WriteFile(hclFile, []byte(inspectedHCL.Stdout), 0o600), qt.IsNil)
			comparedSQL := runPtahIn(c, "schema", "compare", "--schema-file", sqlFile, "--db-url", database)
			comparedHCL := runPtahIn(c, "schema", "compare", "--schema-file", hclFile, "--db-url", database)
			c.Assert(os.WriteFile(refusedFile, []byte(clickHouseGroupedTupleSchema), 0o600), qt.IsNil)
			refused := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file", refusedFile, "--auto-approve")
			tables := catalogReadBack(c, database, []string{"SELECT name FROM system.tables WHERE database = currentDatabase()"})

			c.Assert(inspectedSQL.ExitCode, qt.Equals, 0, historyComment(inspectedSQL))
			c.Assert(inspectedSQL.Stdout, qt.Contains, "`c` Tuple(UInt8, UInt8) DEFAULT (a, b)", historyComment(inspectedSQL))
			c.Assert(inspectedHCL.ExitCode, qt.Equals, 0, historyComment(inspectedHCL))
			c.Assert(inspectedHCL.Stdout, qt.Contains, `default = sql("(a, b)")`, historyComment(inspectedHCL))
			c.Assert(comparedSQL.ExitCode, qt.Equals, 0, historyComment(comparedSQL))
			c.Assert(comparedSQL.Stdout, qt.Contains, "No schema differences detected.", historyComment(comparedSQL))
			c.Assert(comparedHCL.ExitCode, qt.Equals, 0, historyComment(comparedHCL))
			c.Assert(comparedHCL.Stdout, qt.Contains, "No schema differences detected.", historyComment(comparedHCL))
			c.Assert(refused.ExitCode, qt.Not(qt.Equals), 0, historyComment(refused))
			c.Assert(refused.Stderr, qt.Contains,
				"((1, 2)) writes the tuple (1, 2) in a group of its own: write (1, 2) for the tuple, "+
					"or tuple((1, 2)) for a tuple that holds it", historyComment(refused))
			c.Assert(tables, qt.DeepEquals, [][]string{{"t"}})
		})
	}
}
