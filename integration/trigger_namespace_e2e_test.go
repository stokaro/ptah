//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// Where a server keeps trigger names decides whether a schema may declare one
// name on two tables. Measured with the statements in one session: sqlite3
// 3.54.0, MySQL 26.10 and MariaDB 12.3 keep one namespace per schema and
// refuse a trigger h on u after a trigger h on t; PostgreSQL 18.7, CockroachDB
// v26.4.2 and YugabyteDB 2026.1.2 keep one per table and create both. MariaDB
// 12.3 under lower_case_table_names 0 creates a trigger G beside a trigger g on
// one table.

// writeTriggerNamespaceSchema writes schema to a file of its own and returns its path.
func writeTriggerNamespaceSchema(c *qt.C, schema string) string {
	c.Helper()
	path := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(path, []byte(schema), 0o600), qt.IsNil)
	return path
}

// TestApplyRefusesATriggerNameTheSchemaHoldsE2E applies a schema with a
// trigger h on two tables to a server that keeps one trigger namespace per
// schema, and reads the catalog back. Read with both triggers, the plan
// created the tables and the first trigger and failed on the second.
func TestApplyRefusesATriggerNameTheSchemaHoldsE2E(t *testing.T) {
	mysqlSchema := "CREATE TABLE t (a int);\nCREATE TABLE u (a int);\n" +
		"CREATE TRIGGER h BEFORE INSERT ON t FOR EACH ROW SET NEW.a = 1;\n" +
		"CREATE TRIGGER h BEFORE INSERT ON u FOR EACH ROW SET NEW.a = 1;\n"
	mysqlRead := "SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE()"

	t.Run("SQLite", func(t *testing.T) {
		c := qt.New(t)
		applyRefusedTriggerSchema(c, sqliteScratchURL(c),
			"CREATE TABLE t (a INTEGER);\nCREATE TABLE u (a INTEGER);\n"+
				"CREATE TRIGGER h AFTER INSERT ON t BEGIN SELECT 1; END;\n"+
				"CREATE TRIGGER h AFTER INSERT ON u BEGIN SELECT 1; END;\n",
			"SELECT type || ' ' || name FROM sqlite_schema")
	})
	t.Run("MySQL", func(t *testing.T) {
		c := qt.New(t)
		applyRefusedTriggerSchema(c, mysqlFamilyScratchURL(c, dbtarget.MySQLAdmin, "trg_ns"), mysqlSchema, mysqlRead)
	})
	t.Run("MariaDB", func(t *testing.T) {
		c := qt.New(t)
		applyRefusedTriggerSchema(c, mysqlFamilyScratchURL(c, dbtarget.MariaDBAdmin, "trg_ns"),
			"CREATE TABLE t (a int);\nCREATE TABLE u (a int);\n"+
				"CREATE TRIGGER h BEFORE INSERT ON t FOR EACH ROW SET NEW.a = 1;\n"+
				"CREATE TRIGGER H BEFORE INSERT ON u FOR EACH ROW SET NEW.a = 1;\n"+
				"CREATE TRIGGER h BEFORE UPDATE ON u FOR EACH ROW SET NEW.a = 1;\n",
			mysqlRead)
	})
}

// applyRefusedTriggerSchema applies schema to target, asserts that the apply
// refuses the second trigger h before any statement runs, and asserts that
// read finds nothing in the catalog.
func applyRefusedTriggerSchema(c *qt.C, target, schema, read string) {
	c.Helper()
	applied := runPtahIn(c, "schema", "apply", "--db-url", target, "--schema-file", writeTriggerNamespaceSchema(c, schema), "--auto-approve")

	c.Assert(applied.ExitCode, qt.Equals, 2, historyComment(applied))
	c.Assert(applied.Stderr, qt.Contains, `trigger "h" in `, historyComment(applied))
	c.Assert(applied.Stderr, qt.Contains, `takes the name of trigger "h", and the server refuses the second declaration`, historyComment(applied))
	c.Assert(catalogReadBack(c, target, []string{read}), qt.DeepEquals, [][]string{{}})
}

// TestApplyKeepsTriggersOfOneNameTheServerKeepsE2E applies a schema with two
// triggers the server keeps apart, applies it again and reads the catalog
// back: the first apply creates both, and the second has nothing to do.
func TestApplyKeepsTriggersOfOneNameTheServerKeepsE2E(t *testing.T) {
	postgresSchema := "CREATE TABLE t (a int);\nCREATE TABLE u (a int);\n" +
		"CREATE FUNCTION f() RETURNS trigger LANGUAGE plpgsql AS $$BEGIN RETURN NEW; END$$;\n" +
		"CREATE TRIGGER h BEFORE INSERT ON t FOR EACH ROW EXECUTE FUNCTION f();\n" +
		"CREATE TRIGGER h BEFORE INSERT ON u FOR EACH ROW EXECUTE FUNCTION f();\n"
	postgresRead := "SELECT tgname || ' ' || tgrelid::regclass::text FROM pg_trigger WHERE NOT tgisinternal"

	t.Run("PostgreSQL", func(t *testing.T) {
		c := qt.New(t)
		applyKeptTriggerSchema(c, postgresScratchDevURL(c, "ptah_trg_ns"), postgresSchema, postgresRead, []string{"h t", "h u"})
	})
	t.Run("CockroachDB", func(t *testing.T) {
		c := qt.New(t)
		applyKeptTriggerSchema(c, cockroachDevDatabase(c).url, postgresSchema,
			"SELECT trigger_name || ' ' || event_object_table FROM information_schema.triggers WHERE event_manipulation = 'INSERT'",
			[]string{"h t", "h u"})
	})
	t.Run("YugabyteDB", func(t *testing.T) {
		c := qt.New(t)
		applyKeptTriggerSchema(c, yugabyteDevDatabase(c).url, postgresSchema, postgresRead, []string{"h t", "h u"})
	})
	t.Run("MariaDB, two names that differ in case", func(t *testing.T) {
		c := qt.New(t)
		applyKeptTriggerSchema(c, mysqlFamilyScratchURL(c, dbtarget.MariaDBAdmin, "trg_case"),
			"CREATE TABLE t (a int);\n"+
				"CREATE TRIGGER g BEFORE INSERT ON t FOR EACH ROW SET NEW.a = 1;\n"+
				"CREATE TRIGGER G BEFORE UPDATE ON t FOR EACH ROW SET NEW.a = 2;\n",
			"SELECT CONCAT(TRIGGER_NAME, ' ', EVENT_OBJECT_TABLE) FROM information_schema.TRIGGERS WHERE TRIGGER_SCHEMA = DATABASE()",
			[]string{"G t", "g t"})
	})
}

// applyKeptTriggerSchema applies schema to target twice, asserts that the
// second apply has nothing to do, and asserts that read finds want.
func applyKeptTriggerSchema(c *qt.C, target, schema, read string, want []string) {
	c.Helper()
	file := writeTriggerNamespaceSchema(c, schema)

	applied := runPtahIn(c, "schema", "apply", "--db-url", target, "--schema-file", file, "--auto-approve")
	again := runPtahIn(c, "schema", "apply", "--db-url", target, "--schema-file", file, "--auto-approve")

	c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
	c.Assert(again.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n", historyComment(again))
	c.Assert(catalogReadBack(c, target, []string{read}), qt.DeepEquals, [][]string{want})
}
