//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// TestSQLServerOtherIndexKindsE2E verifies the report and the inspected SQL
// against the same table. The spatial bounding box is outside the grammar.
func TestSQLServerOtherIndexKindsE2E(t *testing.T) {
	c := qt.New(t)
	const table = "CREATE TABLE dbo.t (id int NOT NULL CONSTRAINT pk_t PRIMARY KEY, a int, b int, x xml, g geometry)"
	database := sqlServerTableOf(c, table, "SET QUOTED_IDENTIFIER ON",
		"CREATE NONCLUSTERED COLUMNSTORE INDEX ix_cs ON dbo.t (a, b)", "CREATE PRIMARY XML INDEX ix_x ON dbo.t (x)",
		"CREATE SPATIAL INDEX ix_g ON dbo.t (g) WITH (BOUNDING_BOX = (0, 0, 10, 10))", "CREATE INDEX ix_b ON dbo.t (b) INCLUDE (a)")
	file := sqlServerSchemaFile(c, table+";\nCREATE INDEX ix_b ON dbo.t (b) INCLUDE (a);\n")

	inspected := runPtahIn(c, "schema", "inspect", "--db-url", database, "--format", "sql")
	c.Assert(inspected.ExitCode, qt.Equals, 0, historyComment(inspected))
	for _, schema := range []string{file, sqlServerSchemaFile(c, inspected.Stdout)} {
		applied := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file", schema, "--auto-approve")
		c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
		c.Assert(applied.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n")
		c.Assert(applied.Stderr, qt.Contains, `spatial index "dbo.t.ix_g"`)
	}

	c.Assert(inspected.Stderr, qt.Contains, `spatial index "dbo.t.ix_g"`)
	c.Assert(inspected.Stdout, qt.Contains, "CREATE NONCLUSTERED COLUMNSTORE INDEX [ix_cs]")
	c.Assert(inspected.Stdout, qt.Contains, "CREATE PRIMARY XML INDEX [ix_x]")
	c.Assert(sqlServerColumnTexts(c, database, "SELECT name FROM sys.indexes WHERE object_id = OBJECT_ID(N'dbo.t') ORDER BY name"),
		qt.DeepEquals, []string{"ix_b", "ix_cs", "ix_g", "ix_x", "pk_t"})
}

// sqlServerTemporalDatabase holds the system-versioned table dbo.price with two
// versions of its one row, and an ordinary table.
func sqlServerTemporalDatabase(c *qt.C) string {
	c.Helper()
	return sqlServerTableOf(c, "CREATE TABLE dbo.price (id int PRIMARY KEY, amount int, "+
		"vf datetime2 GENERATED ALWAYS AS ROW START NOT NULL, vt datetime2 GENERATED ALWAYS AS ROW END NOT NULL, "+
		"PERIOD FOR SYSTEM_TIME (vf, vt)) WITH (SYSTEM_VERSIONING = ON (HISTORY_TABLE = dbo.price_history))",
		"INSERT INTO dbo.price (id, amount) VALUES (1, 10)", "UPDATE dbo.price SET amount = 11", "CREATE TABLE dbo.plain (id int)")
}

// Removing the period is a rebuild and must not drop the recorded rows.
func TestSQLServerTemporalTable_FailurePath(t *testing.T) {
	c := qt.New(t)
	const declared = "CREATE TABLE dbo.price (id int PRIMARY KEY, amount int, vf datetime2 NOT NULL, vt datetime2 NOT NULL);\nCREATE TABLE dbo.plain (id int);\n"
	database := sqlServerTemporalDatabase(c)
	refused := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file", sqlServerSchemaFile(c, declared), "--auto-approve")
	c.Assert(refused.ExitCode, qt.Not(qt.Equals), 0, historyComment(refused))
	c.Assert(refused.Stderr, qt.Contains, "price")
	c.Assert(refused.Stderr, qt.Contains, "SYSTEM_VERSIONING")
	c.Assert(sqlServerColumnTexts(c, database, "SELECT CAST(amount AS varchar(10)) FROM dbo.price_history"), qt.DeepEquals, []string{"10"})
}

func TestSQLServerTemporalTable_Read(t *testing.T) {
	c := qt.New(t)
	database := sqlServerTemporalDatabase(c)
	inspected := runPtahIn(c, "schema", "inspect", "--db-url", database, "--format", "sql")
	c.Assert(inspected.ExitCode, qt.Equals, 0, historyComment(inspected))
	c.Assert(inspected.Stdout, qt.Contains, "PERIOD FOR SYSTEM_TIME ([vf], [vt])")
	c.Assert(inspected.Stdout, qt.Contains, "HISTORY_TABLE = [dbo].[price_history]")
	c.Assert(inspected.Stdout, qt.Not(qt.Contains), "CREATE TABLE [dbo].[price_history]")
	applied := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file", sqlServerSchemaFile(c, inspected.Stdout), "--auto-approve")
	c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
	c.Assert(applied.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n")
}

func TestSQLServerGraphColumnstoreAndSpatialRead(t *testing.T) {
	c := qt.New(t)
	database := sqlServerTableOf(c,
		"CREATE TABLE dbo.cities (id int NOT NULL PRIMARY KEY, location geography) AS NODE",
		"CREATE TABLE dbo.routes (distance int) AS EDGE",
		"CREATE TABLE dbo.facts (x int NOT NULL)",
		"CREATE CLUSTERED COLUMNSTORE INDEX cci ON dbo.facts",
		"CREATE SPATIAL INDEX si ON dbo.cities (location) USING GEOGRAPHY_AUTO_GRID")
	inspected := runPtahIn(c, "schema", "inspect", "--db-url", database, "--format", "sql")
	c.Assert(inspected.ExitCode, qt.Equals, 0, historyComment(inspected))
	for _, part := range []string{" AS NODE", " AS EDGE", "CREATE CLUSTERED COLUMNSTORE INDEX [cci]", "CREATE SPATIAL INDEX [si]"} {
		c.Check(inspected.Stdout, qt.Contains, part)
	}
	c.Assert(inspected.Stdout, qt.Not(qt.Contains), "graph_id_")
	c.Assert(inspected.Stdout, qt.Not(qt.Contains), "$node_id")
	applied := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file", sqlServerSchemaFile(c, inspected.Stdout), "--auto-approve")
	c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
	c.Assert(applied.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n")
}

func TestSQLServerTableAndAliasTypeRead(t *testing.T) {
	c := qt.New(t)
	database := sqlServerTableOf(c, "CREATE TYPE dbo.email FROM nvarchar(320) NULL", "CREATE TYPE dbo.id_list AS TABLE (id int NOT NULL PRIMARY KEY)")
	inspected := runPtahIn(c, "schema", "inspect", "--db-url", database, "--format", "sql")
	c.Assert(inspected.ExitCode, qt.Equals, 0, historyComment(inspected))
	c.Assert(inspected.Stdout, qt.Contains, "[email] FROM NVARCHAR(320) NULL")
	c.Assert(inspected.Stdout, qt.Contains, "[id_list] AS TABLE ([id] INT NOT NULL, PRIMARY KEY ([id]))")
	applied := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file", sqlServerSchemaFile(c, inspected.Stdout), "--auto-approve")
	c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
	c.Assert(applied.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n")
}

// TestSQLServerTemporalTable_HappyPath leaves both tables out of a run, which
// then plans the rest of the database, and empties the database with `schema
// clean`, which turns versioning off before it drops them.
func TestSQLServerTemporalTable_HappyPath(t *testing.T) {
	c := qt.New(t)
	database := sqlServerTemporalDatabase(c)
	file := sqlServerSchemaFile(c, "CREATE TABLE dbo.plain (id int, n int);\n")

	applied := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file", file, "--auto-approve",
		"--exclude", "price", "--exclude", "price_history")

	c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
	const tables = "SELECT CONCAT_WS(' ', name, temporal_type) FROM sys.tables WHERE name LIKE 'p[lr]%' ORDER BY name"
	c.Assert(sqlServerColumnTexts(c, database, tables), qt.DeepEquals, []string{"plain 0", "price 2", "price_history 1"})
	cleaned := clirun.Run(c, clirun.Compat, clirun.Options{Dir: c.TempDir()}, "schema", "clean", "-u", database, "--auto-approve")
	c.Assert(cleaned.ExitCode, qt.Equals, 0, historyComment(cleaned))
	c.Assert(sqlServerColumnTexts(c, database, tables), qt.HasLen, 0)
}
