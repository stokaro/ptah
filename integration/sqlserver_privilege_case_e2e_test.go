//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
)

// TestSQLServerPrivilegeNamedInAnotherCaseE2E declares a DENY on a table and a
// column, a REVOKE and a schema grant under names in another letter case than
// the database holds them. Its default collation reads each pair as one name,
// so the plan takes the revoked privilege away and changes nothing else.
// Compared by spelling, the privilege stays, the DENY statements come back on
// every run, and the schema grant is revoked and granted again.
func TestSQLServerPrivilegeNamedInAnotherCaseE2E(t *testing.T) {
	c := qt.New(t)
	database := sqlServerTableOf(c,
		"CREATE TABLE dbo.Orders (id int NOT NULL, secret int)", "CREATE ROLE app", "EXEC('CREATE SCHEMA Aux')",
		"DENY SELECT ON dbo.Orders TO app", "DENY UPDATE ON dbo.Orders (secret) TO app",
		"GRANT SELECT ON dbo.Orders TO public",
		"GRANT EXECUTE ON SCHEMA::dbo TO app", "GRANT INSERT ON SCHEMA::Aux TO app")
	file := sqlServerSchemaFile(c, "CREATE SCHEMA Aux;\nGO\nCREATE TABLE dbo.Orders (id int NOT NULL, secret int);\nGO\nCREATE ROLE app;\nGO\n"+
		"DENY SELECT ON dbo.ORDERS TO app;\nDENY UPDATE (SECRET) ON DBO.orders TO app;\nREVOKE SELECT ON dbo.ORDERS FROM public;\n"+
		"GRANT EXECUTE ON SCHEMA::DBO TO app;\nGRANT INSERT ON SCHEMA::AUX TO app;\n")
	apply := []string{"schema", "apply", "--db-url", database, "--schema-file", file, "--auto-approve"}

	applied := runPtahIn(c, apply...)
	again := runPtahIn(c, apply...)

	c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
	c.Assert(applied.Stdout, qt.Contains, "Planned schema changes:\nREVOKE SELECT ON [dbo].[Orders] FROM [public] AS [dbo];\nGO\nAuto-approval")
	c.Assert(sqlServerColumnTexts(c, database, "SELECT CONCAT_WS(' ', state_desc, permission_name, class_desc, USER_NAME(grantee_principal_id)) "+
		"FROM sys.database_permissions WHERE class IN (1, 3) AND major_id >= 0 ORDER BY 1"), qt.DeepEquals, []string{
		"DENY SELECT OBJECT_OR_COLUMN app",
		"DENY UPDATE OBJECT_OR_COLUMN app",
		"GRANT EXECUTE SCHEMA app",
		"GRANT INSERT SCHEMA app",
	})
	c.Assert(again.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n", historyComment(again))
}
