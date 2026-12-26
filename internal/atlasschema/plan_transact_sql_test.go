package atlasschema_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/sqlutil"
	"ptah.run/engine/builtin"
	"ptah.run/internal/atlasschema"
	"ptah.run/migration/safety"
)

// TestPlanFileWithStatementsFromSQL_SQLServerRatesTheStatementsItRuns drives
// the path that joins the statement splitter and the safety judgment: an edited
// plan holds the pieces `migrations up` sends for the same text, and each is
// rated by every statement the server runs from it. A T-SQL statement needs no
// semicolon before the next one, so judged by the words a piece starts with,
// the TRUNCATE after a CREATE TABLE and the DROP TABLE inside an IF read as
// safe, and the edited plan keeps a destructive=false marker.
func TestPlanFileWithStatementsFromSQL_SQLServerRatesTheStatementsItRuns(t *testing.T) {
	c := qt.New(t)
	edited := "CREATE TABLE dbo.a (id int) TRUNCATE TABLE dbo.x;\n" +
		"IF OBJECT_ID(N'dbo.y') IS NOT NULL BEGIN DROP TABLE dbo.y; END;\n" +
		"MERGE dbo.a AS t USING (SELECT 1 AS id) AS s ON t.id = s.id WHEN NOT MATCHED THEN INSERT (id) VALUES (s.id);\n"
	const safe = "nothing Ptah reads in the statement removes data or tightens a constraint"

	plan := withStatements(c, atlasschema.PlanFile{Dialect: "sqlserver"}, edited)

	c.Assert(plan.Statements, qt.DeepEquals, []atlasschema.PlanStatement{
		{SQL: "CREATE TABLE dbo.a (id int) TRUNCATE TABLE dbo.x", Severity: safety.Destructive, Reason: "TRUNCATE removes all rows from a table"},
		{SQL: "IF OBJECT_ID(N'dbo.y') IS NOT NULL BEGIN DROP TABLE dbo.y; END", Severity: safety.Destructive, Reason: "DROP TABLE removes the table and all rows"},
		{SQL: "MERGE dbo.a AS t USING (SELECT 1 AS id) AS s ON t.id = s.id WHEN NOT MATCHED THEN INSERT (id) VALUES (s.id);", Severity: safety.Safe, Reason: safe},
	})
	c.Assert(plan.Destructive, qt.IsTrue)
	sent := make([]string, 0, len(plan.Statements))
	for _, statement := range plan.Statements {
		sent = append(sent, statement.SQL)
	}
	c.Assert(sent, qt.DeepEquals, sqlutil.SplitSQLStatementsForDialect(edited, "sqlserver"))
}

// openRoutinePlan is a SQL Server plan whose procedure has a body that is more
// than the block it holds, with a grant on it after it. Nothing but a GO line
// between the two says that the grant is not part of the body.
func openRoutinePlan() atlasschema.PlanFile {
	return atlasschema.PlanFile{Dialect: "sqlserver", Statements: []atlasschema.PlanStatement{
		{SQL: "CREATE PROCEDURE dbo.p AS SET NOCOUNT ON; IF 1 = 1 BEGIN SELECT 1; END;"},
		{SQL: "GRANT EXECUTE ON dbo.p TO guest"},
	}}
}

// The text of a SQL Server plan ends the batch of each statement with GO, so
// it reads back as the statements the plan holds, a directive header included.
func TestPlanFileSQL_SQLServerEndsEachBatch(t *testing.T) {
	c := qt.New(t)
	plan := openRoutinePlan()

	text := plan.SQL()

	c.Assert(text, qt.Equals, "CREATE PROCEDURE dbo.p AS SET NOCOUNT ON; IF 1 = 1 BEGIN SELECT 1; END;\nGO\n"+
		"GRANT EXECUTE ON dbo.p TO guest;\nGO\n")
	c.Assert(withStatements(c, plan, text).StatementSQL(), qt.DeepEquals, plan.StatementSQL())
	headed := withDirectives(c, plan, []atlasschema.PlanDirective{"atlas:txmode none"})
	c.Assert(headed.StatementSQL(), qt.DeepEquals, []string{
		"-- atlas:txmode none\n\n" + plan.StatementSQL()[0], plan.StatementSQL()[1],
	})
}

// An edit that removes the GO line leaves the end of the body untold, and the
// plan is not saved.
func TestPlanFileWithStatementsFromSQL_SQLServerRoutineBodyEnd_FailurePath(t *testing.T) {
	c := qt.New(t)
	plan := openRoutinePlan()

	_, err := plan.WithStatementsFromSQL(c.Context(), must.Must(builtin.New()), strings.ReplaceAll(plan.SQL(), "GO\n", ""))

	c.Assert(err, qt.ErrorIs, sqlutil.ErrAmbiguousRoutineBody)
	c.Assert(err, qt.ErrorMatches, `edited SQL: line 2, column 1: cannot tell where the routine body ends: GRANT can be part of the body .*; write GO where the body ends`)
}
