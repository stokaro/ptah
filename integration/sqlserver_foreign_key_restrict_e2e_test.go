//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
)

// TestSQLServerForeignKeyRestrictE2E applies a schema whose foreign key is
// declared RESTRICT for both actions, beside one that cascades. The next plan is
// empty, the server refuses to delete a referenced row, and a changed action is
// planned.
func TestSQLServerForeignKeyRestrictE2E(t *testing.T) {
	c := qt.New(t)
	database := sqlServerTableOf(c)
	schema := func(action string) []string {
		return []string{"schema", "apply", "--db-url", database, "--auto-approve", "--schema-file", sqlServerSchemaFile(c,
			"CREATE TABLE dbo.p (id INT NOT NULL PRIMARY KEY);\n"+
				"CREATE TABLE dbo.c (id INT NOT NULL PRIMARY KEY, p1 INT, p2 INT,\n"+
				"  CONSTRAINT fk_1 FOREIGN KEY (p1) REFERENCES dbo.p (id) ON DELETE "+action+" ON UPDATE RESTRICT,\n"+
				"  CONSTRAINT fk_2 FOREIGN KEY (p2) REFERENCES dbo.p (id));\n")}
	}
	// 0 is NO ACTION and 1 is CASCADE.
	const actions = "SELECT CONCAT(name, ' ', delete_referential_action, ' ', update_referential_action) FROM sys.foreign_keys ORDER BY name"
	restricted := schema("RESTRICT")

	applied := runPtahIn(c, restricted...)
	again := runPtahIn(c, restricted...)

	c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
	c.Assert(again.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n", historyComment(again))
	c.Assert(sqlServerColumnTexts(c, database, actions), qt.DeepEquals, []string{"fk_1 0 0", "fk_2 0 0"})
	connection := connectDevDialect(c, database)
	_, err := connection.ExecContext(c.Context(), "INSERT INTO dbo.p VALUES (1); INSERT INTO dbo.c VALUES (1, 1, NULL)")
	c.Assert(err, qt.IsNil)
	_, err = connection.ExecContext(c.Context(), "DELETE FROM dbo.p")
	c.Assert(err, qt.ErrorMatches, `(?s).*conflicted with the REFERENCE constraint "fk_1".*`)
	changed := runPtahIn(c, schema("CASCADE")...)
	c.Assert(changed.ExitCode, qt.Equals, 0, historyComment(changed))
	c.Assert(sqlServerColumnTexts(c, database, actions), qt.DeepEquals, []string{"fk_1 1 0", "fk_2 0 0"})
}
