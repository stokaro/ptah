//go:build integration

package integration_test

import (
	"database/sql"
	"encoding/json"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// TestSQLServerSchemaSecurityLeavesRoutineGrantsOutOfPRV01E2E runs `ptah
// schema security` against a database where a role holds SELECT on a table
// and on a synonym, EXECUTE on a procedure and on a function, and UPDATE on a
// sequence. SQL Server names each of these objects in a grant with no kind, so
// the read carries their grants beside the table grant; row-level security is
// a property of a table, and PRV01 names the table alone.
func TestSQLServerSchemaSecurityLeavesRoutineGrantsOutOfPRV01E2E(t *testing.T) {
	c := qt.New(t)
	dbURL := sqlServerBatchScratchDatabase(c)
	db, err := sql.Open("sqlserver", dbURL)
	c.Assert(err, qt.IsNil)
	defer func() { c.Check(db.Close(), qt.IsNil) }()
	for _, statement := range []string{
		"CREATE TABLE dbo.t (id int PRIMARY KEY)",
		"CREATE PROCEDURE dbo.p AS SELECT 1 AS one",
		"CREATE FUNCTION dbo.f() RETURNS int AS BEGIN RETURN 1 END",
		"CREATE SEQUENCE dbo.order_seq AS bigint",
		"CREATE SYNONYM dbo.syn FOR dbo.t",
		"CREATE ROLE app",
		"GRANT SELECT ON dbo.t TO app",
		"GRANT EXECUTE ON dbo.p TO app",
		"GRANT EXECUTE ON dbo.f TO app",
		"GRANT UPDATE ON dbo.order_seq TO app",
		"GRANT SELECT ON dbo.syn TO app",
	} {
		_, err := db.ExecContext(c.Context(), statement)
		c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
	}

	result := clirun.Run(c, clirun.Ptah, clirun.Options{},
		"schema", "security", "--db-url", dbURL, "--format", "json", "--fail-on", "none")

	c.Assert(result.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", result.Stdout, result.Stderr))
	var report reachReport
	c.Assert(json.Unmarshal([]byte(result.Stdout), &report), qt.IsNil, qt.Commentf("%s", result.Stdout))
	subjects := make([]string, 0)
	for _, finding := range report.Findings {
		subjects = append(subjects, finding.Code+" "+finding.Subject.Name)
	}
	c.Assert(subjects, qt.Contains, "PRV01 dbo.t")
	c.Assert(subjects, qt.Not(qt.Contains), "PRV01 dbo.p")
	c.Assert(subjects, qt.Not(qt.Contains), "PRV01 dbo.f")
	c.Assert(subjects, qt.Not(qt.Contains), "PRV01 dbo.order_seq")
	c.Assert(subjects, qt.Not(qt.Contains), "PRV01 dbo.syn")
}
