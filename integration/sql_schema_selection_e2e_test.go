//go:build integration

package integration_test

import (
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// schemaSelectionApply applies schema to target twice and returns what the
// second apply printed, which is synced when the first apply created what the
// file declares.
func schemaSelectionApply(c *qt.C, target, schema string) string {
	c.Helper()
	file := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(file, []byte(schema), 0o600), qt.IsNil)
	args := []string{"schema", "apply", "--db-url", target, "--schema-file", file, "--auto-approve"}
	applied := runPtahIn(c, args...)
	c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
	again := runPtahIn(c, args...)
	c.Assert(again.ExitCode, qt.Equals, 0, historyComment(again))
	return again.Stdout
}

// TestSchemaApplyCreatesWhatFollowsSearchPathInItsSchemaE2E applies a
// PostgreSQL schema file that sets the search path and creates every object
// after it without a schema, then reads the catalog back. psql creates each
// object in the schema the path selects, and the foreign key finds its table
// along the path. Read without the path, every object went to public.
func TestSchemaApplyCreatesWhatFollowsSearchPathInItsSchemaE2E(t *testing.T) {
	c := qt.New(t)
	target := postgresScratchURLOn(c, dbtarget.PostgreSQL, "ptah_search_path")
	schema := "CREATE SCHEMA app;\nSET search_path TO app;\n" +
		"CREATE TABLE t (id int PRIMARY KEY);\n" +
		"CREATE TABLE u (id int PRIMARY KEY, t_id int REFERENCES t (id));\n" +
		"CREATE VIEW v AS SELECT 1 AS x;\nCREATE SEQUENCE s;\n" +
		"CREATE FUNCTION f() RETURNS int LANGUAGE sql AS $$ SELECT 1 $$;\n"

	again := schemaSelectionApply(c, target, schema)

	c.Assert(again, qt.Contains, "Schema is synced")
	c.Assert(catalogReadBack(c, target, []string{
		"SELECT n.nspname || '.' || c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace " +
			"WHERE c.relname IN ('t', 'u', 'v', 's') ORDER BY 1",
		"SELECT confrelid::regclass::text FROM pg_constraint WHERE contype = 'f'",
		"SELECT n.nspname || '.' || p.proname FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace WHERE p.proname = 'f'",
	}), qt.DeepEquals, [][]string{{"app.s", "app.t", "app.u", "app.v"}, {"app.t"}, {"app.f"}})
}

// urlDatabase is the database target names: its path on ClickHouse, its
// database parameter on SQL Server.
func urlDatabase(c *qt.C, target string) string {
	c.Helper()
	parsed, err := url.Parse(target)
	c.Assert(err, qt.IsNil)
	return strings.TrimPrefix(parsed.Path, "/") + parsed.Query().Get("database")
}

// TestSchemaApplyReadsAClickHouseUseOfTheConnectedDatabaseE2E applies a
// ClickHouse schema file that selects the connected database with USE before
// every object. USE selects the database the names after it are in, so the
// objects land in the connected database and the next apply plans nothing.
func TestSchemaApplyReadsAClickHouseUseOfTheConnectedDatabaseE2E(t *testing.T) {
	c := qt.New(t)
	target := createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.ClickHouse), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
	schema := fmt.Sprintf("USE %s;\nCREATE TABLE t (id Int32) ENGINE = MergeTree ORDER BY id;\n"+
		"CREATE VIEW v AS SELECT 1 AS x;\n", urlDatabase(c, target))

	again := schemaSelectionApply(c, target, schema)

	c.Assert(again, qt.Contains, "Schema is synced")
	c.Assert(catalogReadBack(c, target, []string{
		"SELECT name FROM system.tables WHERE database = currentDatabase() AND name IN ('t', 'v') ORDER BY name",
	}), qt.DeepEquals, [][]string{{"t", "v"}})
}

// TestSchemaApplyReadsTheBatchesAfterASQLServerUseE2E applies a SQL Server
// schema file that selects the connected database with USE and writes its
// batches without semicolons. A USE ends with its name, so the batches after
// it are read and created. Read to the next semicolon, the USE took every
// batch after it with it, and the apply created nothing.
func TestSchemaApplyReadsTheBatchesAfterASQLServerUseE2E(t *testing.T) {
	c := qt.New(t)
	target := createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.SQLServer),
		"ALTER DATABASE %[1]s SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE %[1]s", replaceSQLServerDatabase)
	schema := fmt.Sprintf("USE [%s]\nGO\nCREATE TABLE t (id int)\nGO\nCREATE TABLE u (id int)\nGO\n",
		urlDatabase(c, target))

	again := schemaSelectionApply(c, target, schema)

	c.Assert(again, qt.Contains, "Schema is synced")
	c.Assert(catalogReadBack(c, target, []string{
		"SELECT name FROM sys.tables WHERE name IN ('t', 'u') ORDER BY name",
	}), qt.DeepEquals, [][]string{{"t", "u"}})
}

// TestSchemaApplyRefusesAClickHouseUseOfAnotherDatabaseE2E applies a
// ClickHouse schema file whose USE moves a view into another database. The
// server creates the view there, beside the table, measured on ClickHouse
// 26.11; the URL reaches one database, so the apply refuses the file before it
// runs anything. Read as nothing, the USE put the view and the table in one
// database, and the server refused the view with TABLE_ALREADY_EXISTS after
// the table was created.
func TestSchemaApplyRefusesAClickHouseUseOfAnotherDatabaseE2E(t *testing.T) {
	c := qt.New(t)
	target := createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.ClickHouse), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
	file := filepath.Join(c.TempDir(), "schema.sql")
	schema := "CREATE TABLE t (id Int32) ENGINE = MergeTree ORDER BY id;\nUSE ptah_other;\nCREATE VIEW t AS SELECT 1 AS x;\n"
	c.Assert(os.WriteFile(file, []byte(schema), 0o600), qt.IsNil)

	applied := runPtahIn(c, "schema", "apply", "--db-url", target, "--schema-file", file, "--auto-approve")

	c.Assert(applied.ExitCode, qt.Not(qt.Equals), 0, historyComment(applied))
	c.Assert(applied.Stderr, qt.Contains, `view "ptah_other.t" is in database "ptah_other"`, historyComment(applied))
	c.Assert(catalogReadBack(c, target, []string{
		"SELECT count() FROM system.tables WHERE database = currentDatabase() AND name = 't'",
	}), qt.DeepEquals, [][]string{{"0"}})
}

// TestSchemaApplyBindsAViewBodyAlongTheSearchPathE2E applies a file whose
// view reads a table by a name of one part after `SET search_path TO app`,
// beside a table of that name in public. psql binds the view to app.t2,
// measured on PostgreSQL 19. Kept as written, the view was created in a
// session with the default path and read public.t2.
func TestSchemaApplyBindsAViewBodyAlongTheSearchPathE2E(t *testing.T) {
	c := qt.New(t)
	target := postgresScratchURLOn(c, dbtarget.PostgreSQL, "ptah_search_path_body")
	schema := "CREATE SCHEMA app;\nCREATE TABLE public.t2 (id int PRIMARY KEY, secret text);\n" +
		"SET search_path TO app;\nCREATE TABLE t2 (id int PRIMARY KEY);\n" +
		"CREATE VIEW v AS SELECT id FROM t2;\nCREATE MATERIALIZED VIEW mv AS SELECT id FROM t2;\n"

	again := schemaSelectionApply(c, target, schema)

	c.Assert(again, qt.Contains, "Schema is synced")
	c.Assert(catalogReadBack(c, target, []string{
		"SELECT DISTINCT v.relname || ' ' || n.nspname || '.' || c.relname FROM pg_rewrite r " +
			"JOIN pg_class v ON v.oid = r.ev_class JOIN pg_depend d ON d.objid = r.oid " +
			"JOIN pg_class c ON c.oid = d.refobjid JOIN pg_namespace n ON n.oid = c.relnamespace " +
			"WHERE v.relname IN ('v', 'mv') AND c.relname = 't2' ORDER BY 1",
	}), qt.DeepEquals, [][]string{{"mv app.t2", "v app.t2"}})
}

// TestSchemaApplyReadsEveryBatchOfAnSSMSScriptE2E applies a SQL Server
// script in the shape SQL Server Management Studio writes: SET statements and
// batches that GO ends with no semicolon, and a closing `USE [master]`. Read
// past its GO line, the first SET took every batch along and the file read no
// table; refused at once, the closing USE refused a script that puts nothing in
// master.
func TestSchemaApplyReadsEveryBatchOfAnSSMSScriptE2E(t *testing.T) {
	c := qt.New(t)
	target := createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.SQLServer),
		"ALTER DATABASE %[1]s SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE %[1]s", replaceSQLServerDatabase)
	schema := "SET ANSI_NULLS ON\nGO\nSET QUOTED_IDENTIFIER ON\nGO\n" +
		"CREATE TABLE [dbo].[t] ([id] int NOT NULL PRIMARY KEY, [name] nvarchar(50) NULL)\nGO\n" +
		"CREATE TABLE [dbo].[u] ([id] int NULL)\nGO\nUSE [master]\nGO\n"

	again := schemaSelectionApply(c, target, schema)

	c.Assert(again, qt.Contains, "Schema is synced")
	c.Assert(catalogReadBack(c, target, []string{
		"SELECT name FROM sys.tables WHERE name IN ('t', 'u') ORDER BY name",
	}), qt.DeepEquals, [][]string{{"t", "u"}})
}
