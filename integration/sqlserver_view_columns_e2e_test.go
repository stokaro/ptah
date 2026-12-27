//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
)

// sqlServerNamedViews are views created with a column list, in the shapes that
// name an item in another way: an expression, an alias before it, a quoted
// name, a common table expression, a union and a check option.
const sqlServerNamedViews = "CREATE TABLE dbo.t (id int NOT NULL, n int);\nGO\n" +
	"CREATE VIEW dbo.v1 (n, m) AS SELECT id, id + 1 FROM dbo.t;\nGO\n" +
	"CREATE VIEW dbo.v2 (a) AS SELECT nm = id FROM dbo.t;\nGO\n" +
	"CREATE VIEW dbo.v3 ([my col], \"x]y\") WITH SCHEMABINDING AS SELECT id AS q, n FROM dbo.t;\nGO\n" +
	"CREATE VIEW dbo.v4 (a, b) AS WITH c AS (SELECT id, n FROM dbo.t) SELECT id, CASE WHEN n = 1 THEN 'x' ELSE 'y' END FROM c;\nGO\n" +
	"CREATE VIEW dbo.v5 (a) AS SELECT id FROM dbo.t UNION ALL SELECT n FROM dbo.t;\nGO\n" +
	"CREATE VIEW dbo.v6 (a) AS SELECT id FROM dbo.t WHERE id > 0 WITH CHECK OPTION;\nGO\n"

const sqlServerViewColumnNames = "SELECT CONCAT_WS('.', v.name, c.name) FROM sys.columns AS c JOIN sys.views AS v ON v.object_id = c.object_id ORDER BY v.name, c.column_id"

// TestSQLServerViewColumnNamesE2E describes a database whose views have column
// lists and applies the description to another one. The views there have the
// same columns, and the schema file they come from and the description are both
// in sync with the first database.
func TestSQLServerViewColumnNamesE2E(t *testing.T) {
	c := qt.New(t)
	source := sqlServerTableOf(c, "SET QUOTED_IDENTIFIER ON", "CREATE TABLE dbo.t (id int NOT NULL, n int)",
		"EXEC('CREATE VIEW dbo.v1 (n, m) AS SELECT id, id + 1 FROM dbo.t')",
		"EXEC('CREATE VIEW dbo.v2 (a) AS SELECT nm = id FROM dbo.t')",
		"EXEC('CREATE VIEW dbo.v3 ([my col], \"x]y\") WITH SCHEMABINDING AS SELECT id AS q, n FROM dbo.t')",
		"EXEC('CREATE VIEW dbo.v4 (a, b) AS WITH c AS (SELECT id, n FROM dbo.t) SELECT id, CASE WHEN n = 1 THEN ''x'' ELSE ''y'' END FROM c')",
		"EXEC('CREATE VIEW dbo.v5 (a) AS SELECT id FROM dbo.t UNION ALL SELECT n FROM dbo.t')",
		"EXEC('CREATE VIEW dbo.v6 (a) AS SELECT id FROM dbo.t WHERE id > 0 WITH CHECK OPTION')")
	inspected := runPtahIn(c, "schema", "inspect", "--db-url", source, "--format", "sql")
	c.Assert(inspected.ExitCode, qt.Equals, 0, historyComment(inspected))
	description := sqlServerSchemaFile(c, inspected.Stdout)
	replayed := sqlServerTableOf(c)

	applied := runPtahIn(c, "schema", "apply", "--db-url", replayed, "--schema-file", description, "--auto-approve")

	c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
	names := sqlServerColumnTexts(c, source, sqlServerViewColumnNames)
	c.Assert(names, qt.DeepEquals, []string{"v1.n", "v1.m", "v2.a", "v3.my col", "v3.x]y", "v4.a", "v4.b", "v5.a", "v6.a"})
	c.Assert(sqlServerColumnTexts(c, replayed, sqlServerViewColumnNames), qt.DeepEquals, names)
	c.Assert(sqlServerColumnTexts(c, replayed, "SELECT name FROM sys.views WHERE with_check_option = 1"), qt.DeepEquals, []string{"v6"})
	for _, file := range []string{description, sqlServerSchemaFile(c, sqlServerNamedViews)} {
		again := runPtahIn(c, "schema", "apply", "--db-url", source, "--schema-file", file, "--auto-approve")
		c.Assert(again.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n", historyComment(again))
	}
}
