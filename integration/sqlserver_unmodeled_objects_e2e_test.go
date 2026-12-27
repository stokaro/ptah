//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// TestSQLServerOtherIndexKindsE2E applies a schema that declares a table alone
// to a database that has a columnstore, an XML and a spatial index on it. The
// plan drops none, a description of the database reads back in sync, and both
// name the indexes. Read as an index with no key columns, the columnstore one
// was dropped, and no description could be written.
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
		c.Assert(applied.Stderr, qt.Contains, `nonclustered columnstore index "dbo.t.ix_cs"`)
	}

	c.Assert(inspected.Stderr, qt.Contains, `spatial index "dbo.t.ix_g"`)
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

// TestSQLServerTemporalTable_FailurePath plans against a system-versioned table
// under a schema that declares it as an ordinary one. The run names the table it
// keeps and changes nothing, also where only the history table is kept.
func TestSQLServerTemporalTable_FailurePath(t *testing.T) {
	const declared = "CREATE TABLE dbo.price (id int PRIMARY KEY, amount int, vf datetime2 NOT NULL, vt datetime2 NOT NULL);\nCREATE TABLE dbo.plain (id int);\n"
	tests := []struct {
		name    string
		exclude []string
		want    string
	}{
		{name: "nothing left out", want: `table "dbo.price" is system-versioned (SYSTEM_VERSIONING = ON), which Ptah does not model`},
		{name: "the table left out", exclude: []string{"--exclude", "price"}, want: `table "dbo.price_history" holds the history of the system-versioned table "dbo.price"`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := sqlServerTemporalDatabase(c)

			refused := runPtahIn(c, append([]string{"schema", "apply", "--db-url", database,
				"--schema-file", sqlServerSchemaFile(c, declared), "--auto-approve"}, test.exclude...)...)

			c.Assert(refused.ExitCode, qt.Equals, 2, historyComment(refused))
			c.Assert(refused.Stderr, qt.Contains, test.want)
			c.Assert(sqlServerColumnTexts(c, database, "SELECT CAST(amount AS varchar(10)) FROM dbo.price_history"), qt.DeepEquals, []string{"10"})
		})
	}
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
