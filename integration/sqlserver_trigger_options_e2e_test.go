//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
)

// sqlServerTriggerTables are the tables of the trigger tests: two schemas hold a
// table t, and both a trigger au.
var sqlServerTriggerTables = []string{"EXEC('CREATE SCHEMA app')", "CREATE TABLE dbo.t (id int)", "CREATE TABLE app.t (id int)"}

const (
	sqlServerTriggerFile = "CREATE SCHEMA app;\nGO\nCREATE TABLE dbo.t (id int);\nCREATE TABLE app.t (id int);\nGO\n" +
		"CREATE TRIGGER au ON dbo.t AFTER INSERT AS SELECT 1\nGO\nCREATE TRIGGER app.au ON app.t AFTER INSERT AS SELECT 1\nGO\n"
	sqlServerTriggerStatus = "SELECT CONCAT(OBJECT_SCHEMA_NAME(object_id), '.', name, ' ', is_disabled) FROM sys.triggers ORDER BY 1"
)

// TestSQLServerTriggerOptionsE2E reads a database that holds a trigger with an
// option or a state Ptah does not write back. The read names it, and a run that leaves it out
// applies the rest and keeps the trigger as it is.
func TestSQLServerTriggerOptionsE2E(t *testing.T) {
	tests := []struct{ name, option, tail, after, want string }{
		{name: "its owner", option: "WITH EXECUTE AS OWNER", want: `trigger "dbo.odd" on table "dbo.t" is created WITH EXECUTE AS OWNER`},
		{name: "a user", option: "WITH EXECUTE AS 'runner'", want: `is created WITH EXECUTE AS 'runner'`},
		{name: "encryption", option: "WITH ENCRYPTION", want: `is created WITH ENCRYPTION`},
		{name: "replication", tail: "NOT FOR REPLICATION", want: `is created NOT FOR REPLICATION`},
		{name: "disabled", after: "DISABLE TRIGGER dbo.odd ON dbo.t", want: `trigger "dbo.odd" on table "dbo.t" is disabled`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := sqlServerTableOf(c, append([]string{"CREATE USER runner WITHOUT LOGIN"}, append(sqlServerTriggerTables[:len(sqlServerTriggerTables):len(sqlServerTriggerTables)],
				"CREATE TRIGGER dbo.odd ON dbo.t "+test.option+" AFTER INSERT "+test.tail+" AS SELECT 1", "SELECT 1; "+test.after)...)...)
			status := sqlServerColumnTexts(c, database, sqlServerTriggerStatus)
			apply := []string{"schema", "apply", "--db-url", database, "--schema-file", sqlServerSchemaFile(c, sqlServerTriggerFile), "--auto-approve"}

			refused := runPtahIn(c, apply...)
			c.Assert(refused.ExitCode, qt.Equals, 2, historyComment(refused))
			c.Assert(refused.Stderr, qt.Contains, test.want)
			c.Assert(sqlServerColumnTexts(c, database, sqlServerTriggerStatus), qt.DeepEquals, status)

			applied := runPtahIn(c, append(apply, "--exclude", "t.odd[type=trigger]")...)
			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			c.Assert(sqlServerColumnTexts(c, database, sqlServerTriggerStatus), qt.DeepEquals,
				append([]string{"app.au 0", "dbo.au 0"}, status...))
		})
	}
}
