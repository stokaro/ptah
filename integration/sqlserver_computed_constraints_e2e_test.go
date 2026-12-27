//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
)

// TestSQLServerComputedColumnConstraintsE2E creates a table whose computed
// columns carry the primary key, UNIQUE and a CHECK, and adds columns with the
// same to a table that exists. The server holds each constraint and refuses a
// row that breaks one, and the next plan is empty.
func TestSQLServerComputedColumnConstraintsE2E(t *testing.T) {
	c := qt.New(t)
	database := sqlServerTableOf(c, "CREATE TABLE dbo.u (a INT NOT NULL)")
	file := sqlServerSchemaFile(c, "CREATE TABLE dbo.t (a INT NOT NULL, b AS (a % 100) PERSISTED UNIQUE, c AS (a * 3) PERSISTED NOT NULL PRIMARY KEY, "+
		"d AS (a * 4) PERSISTED CHECK (d > 0), e AS (a * 5) UNIQUE);\n"+
		"CREATE TABLE dbo.u (a INT NOT NULL, b AS (a % 100) PERSISTED UNIQUE, d AS (a * 4) PERSISTED CHECK (d > 0));\n")
	apply := []string{"schema", "apply", "--db-url", database, "--schema-file", file, "--auto-approve"}

	applied := runPtahIn(c, apply...)

	c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
	c.Assert(sqlServerColumnTexts(c, database, "SELECT CONCAT(OBJECT_NAME(parent_object_id), ' ', RTRIM(type), ' ', COUNT(*)) FROM sys.objects "+
		"WHERE type IN ('C', 'PK', 'UQ') AND OBJECT_NAME(parent_object_id) IN ('t', 'u') GROUP BY parent_object_id, type ORDER BY 1"),
		qt.DeepEquals, []string{"t C 1", "t PK 1", "t UQ 2", "u C 1", "u UQ 1"})
	again := runPtahIn(c, apply...)
	c.Assert(again.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n", historyComment(again))
	for _, table := range []string{"t", "u"} {
		connection := connectDevDialect(c, database)
		_, err := connection.ExecContext(c.Context(), "INSERT INTO dbo."+table+" (a) VALUES (1)")
		c.Assert(err, qt.IsNil)
		_, err = connection.ExecContext(c.Context(), "INSERT INTO dbo."+table+" (a) VALUES (101)")
		c.Assert(err, qt.ErrorMatches, "(?s).*Violation of UNIQUE KEY constraint.*")
		_, err = connection.ExecContext(c.Context(), "INSERT INTO dbo."+table+" (a) VALUES (-2)")
		c.Assert(err, qt.ErrorMatches, "(?s).*conflicted with the CHECK constraint.*")
	}
}
