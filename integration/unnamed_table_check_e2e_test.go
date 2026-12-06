//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/dbtarget"
)

// unnamedTableChecksModel declares two table CHECKs that name no constraint, so
// the server names each when the plan adds it.
var unnamedTableChecksModel = declaredModel{
	source: "package entities\n\n" +
		"//ptah:schema:table name=\"readings\"\n" +
		"type Reading struct {\n" +
		"\t//ptah:schema:field name=\"id\" type=\"INT\" primary=\"true\"\n" +
		"\tID int\n" +
		"\t//ptah:schema:field name=\"v\" type=\"INT\"\n" +
		"\tV int\n" +
		"\t//ptah:schema:constraint type=\"CHECK\" check=\"v > 0\" table=\"readings\"\n" +
		"\t//ptah:schema:constraint type=\"CHECK\" check=\"v < 100\" table=\"readings\"\n" +
		"\t_ int\n" +
		"}\n",
	file: "readings.go",
	flag: "--root-dir",
}

// TestApplyConvergesOnUnnamedTableChecksE2E applies a Go model with two
// unnamed table CHECKs three times. The server names them (`readings_v_check`
// and `readings_v_check1`, or `readings_chk_1` and `readings_chk_2`), and the
// comparison pairs each name with the declaration whose condition it holds, so
// the second and third applies plan nothing and the table holds two CHECKs.
// Without the pairing, every apply adds both CHECKs again: PostgreSQL keeps
// the earlier ones beside them, and MySQL drops and recreates them.
func TestApplyConvergesOnUnnamedTableChecksE2E(t *testing.T) {
	rows := []struct {
		name   string
		engine dbtarget.Engine
		count  string
	}{
		{
			name: "mysql", engine: dbtarget.MySQLAdmin,
			count: "SELECT count(*) FROM information_schema.table_constraints " +
				"WHERE table_schema = DATABASE() AND table_name = 'readings' AND constraint_type = 'CHECK'",
		},
		{
			name: "postgres", engine: dbtarget.PostgreSQL,
			count: "SELECT count(*) FROM pg_constraint WHERE conrelid = 'readings'::regclass AND contype = 'c'",
		},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			database := declaredDefaultDatabase(c, row.engine)

			created := applyModel(c, database, unnamedTableChecksModel)
			second := applyModel(c, database, unnamedTableChecksModel)
			third := applyModel(c, database, unnamedTableChecksModel)

			c.Assert(created.ExitCode, qt.Equals, 0, historyComment(created))
			c.Assert(second.ExitCode, qt.Equals, 0, historyComment(second))
			c.Assert(second.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n")
			c.Assert(third.ExitCode, qt.Equals, 0, historyComment(third))
			c.Assert(third.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n")
			c.Assert(countHeldChecks(c, database, row.count), qt.Equals, 2)
		})
	}
}

// countHeldChecks runs query, which counts the CHECKs of readings, on database.
func countHeldChecks(c *qt.C, database, query string) int {
	c.Helper()
	conn, err := dbschema.ConnectToDatabase(c.Context(), database)
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)
	var count int
	c.Assert(conn.QueryRowContext(c.Context(), query).Scan(&count), qt.IsNil)
	return count
}
