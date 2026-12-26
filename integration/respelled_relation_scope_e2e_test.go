//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// SQLite, and a SQL Server database under a case-insensitive collation, read
// t and T as one name, so a file may write CREATE TRIGGER tt ... ON T for the
// table t. These tests apply such a file, unchanged, with a selector, and read
// the triggers and the indexes back. A child whose relation is not found under
// the name it writes leaves the declared side alone, and the plan drops it.
//
// view_children_scope_e2e_test.go writes every name in one case.

// respelledPrograms are the two binaries, how each applies a file to a database,
// and its flags for the target and for the schemas a run reads.
var respelledPrograms = []struct {
	name             string
	program          clirun.Target
	urlFlag, schemas string
	args             func(database, dev, file string) []string
}{
	{name: "ptah", program: clirun.Ptah, urlFlag: "--db-url", schemas: "--schemas", args: func(database, _, file string) []string {
		return []string{"schema", "apply", "--db-url", database, "--schema-file", file, "--auto-approve"}
	}},
	{name: "ptah-compat", program: clirun.Compat, urlFlag: "--url", schemas: "--schema", args: func(database, dev, file string) []string {
		return []string{"schema", "apply", "--url", database, "--to", "file://" + filepath.ToSlash(file), "--dev-url", dev, "--auto-approve"}
	}},
}

const (
	respelledSQLiteTables = `CREATE TABLE t (id INTEGER PRIMARY KEY, n TEXT);
CREATE TABLE audit (id INTEGER PRIMARY KEY);
CREATE VIEW v AS SELECT id, n FROM t;
`
	respelledSQLiteChildren = `CREATE INDEX t_n ON {t} (n);
CREATE TRIGGER tt AFTER INSERT ON {t} BEGIN INSERT INTO audit (id) VALUES (NEW.id); END;
CREATE TRIGGER tv INSTEAD OF INSERT ON {v} BEGIN INSERT INTO t (id, n) VALUES (NEW.id, NEW.n); END;
`
)

// respelledNames is text with the table and the view it names written as table
// and view.
func respelledNames(table, view, text string) string {
	return strings.NewReplacer("{t}", table, "{v}", view).Replace(text)
}

// respelledSQLite is a SQLite database built from live, and a file that writes
// the relation of each child in capitals.
func respelledSQLite(c *qt.C, live string) (path, file string) {
	c.Helper()
	dir := c.TempDir()
	path, file = filepath.Join(dir, "live.db"), filepath.Join(dir, "schema.sql")
	sqliteExec(c, path, live)
	c.Assert(os.WriteFile(file, []byte(respelledSQLiteTables+respelledNames("T", "V", respelledSQLiteChildren)), 0o600), qt.IsNil)
	return path, file
}

// TestSelectionKeepsSQLiteChildrenWrittenInAnotherCaseE2E holds each selector
// to an unchanged database.
func TestSelectionKeepsSQLiteChildrenWrittenInAnotherCaseE2E(t *testing.T) {
	selections := []struct {
		name  string
		flags func(schemas string) []string
	}{
		{name: "the schema", flags: func(schemas string) []string { return []string{schemas, "main"} }},
		{name: "include everything", flags: func(string) []string { return []string{"--include", "*"} }},
		{name: "include the view and what it reads", flags: func(string) []string { return []string{"--include", "v", "--include", "t", "--include", "audit"} }},
		{name: "include the tables", flags: func(string) []string { return []string{"--include", "t", "--include", "audit"} }},
		{name: "exclude another table", flags: func(string) []string { return []string{"--exclude", "audit"} }},
	}
	for _, binary := range respelledPrograms {
		for _, selection := range selections {
			t.Run(binary.name+"/"+selection.name, func(t *testing.T) {
				c := qt.New(t)
				path, file := respelledSQLite(c, respelledSQLiteTables+respelledNames("t", "v", respelledSQLiteChildren))
				database := "sqlite://" + filepath.ToSlash(path)

				applied := clirun.Run(c, binary.program, clirun.Options{Dir: c.TempDir()},
					append(binary.args(database, "sqlite://dev?mode=memory", file), selection.flags(binary.schemas)...)...)

				c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
				c.Assert(applied.Stdout, qt.Contains, "Schema is synced, no changes to be made")
				c.Assert(countIn(c, database, "SELECT count(*) FROM sqlite_master WHERE name IN ('t_n', 'tt', 'tv')"), qt.Equals, 3)
				sqliteExec(c, path, "INSERT INTO v (id, n) VALUES (7, 'x')")
				c.Assert(countIn(c, database, "SELECT count(*) FROM audit WHERE id = 7"), qt.Equals, 1)
			})
		}
	}
}

// TestExcludeLeavesTheChildrenOfASQLiteViewOutE2E excludes the view from a
// database that lacks its trigger. The trigger is the view's, so the run does
// not create it either, and the children of the table arrive.
func TestExcludeLeavesTheChildrenOfASQLiteViewOutE2E(t *testing.T) {
	for _, binary := range respelledPrograms {
		t.Run(binary.name, func(t *testing.T) {
			c := qt.New(t)
			path, file := respelledSQLite(c, respelledSQLiteTables)
			database := "sqlite://" + filepath.ToSlash(path)

			applied := clirun.Run(c, binary.program, clirun.Options{Dir: c.TempDir()},
				append(binary.args(database, "sqlite://dev?mode=memory", file), "--exclude", "v")...)

			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			c.Assert(countIn(c, database, "SELECT count(*) FROM sqlite_master WHERE name IN ('t_n', 'tt')"), qt.Equals, 2)
			c.Assert(countIn(c, database, "SELECT count(*) FROM sqlite_master WHERE name = 'tv'"), qt.Equals, 0)
		})
	}
}

// respelledSQLServer is an indexed view, a trigger on it and one on its table,
// each child writing its relation as the names a row gives.
var respelledSQLServer = []string{
	"CREATE TABLE dbo.t (id int NOT NULL CONSTRAINT pk_t PRIMARY KEY, n int NOT NULL)",
	"CREATE TABLE dbo.audit (id int NOT NULL CONSTRAINT pk_audit PRIMARY KEY)",
	"CREATE VIEW dbo.v WITH SCHEMABINDING AS SELECT id, n FROM dbo.t",
	"CREATE UNIQUE CLUSTERED INDEX v_id ON dbo.{v} (id)",
	"CREATE TRIGGER tt ON dbo.{t} AFTER INSERT AS BEGIN SET NOCOUNT ON; END",
	"CREATE TRIGGER tv ON dbo.{v} INSTEAD OF INSERT AS BEGIN INSERT INTO dbo.t (id, n) SELECT id, n FROM inserted; END",
}

// TestSelectionKeepsSQLServerChildrenWrittenInAnotherCaseE2E is
// [TestSelectionKeepsSQLiteChildrenWrittenInAnotherCaseE2E] on SQL Server,
// whose view holds a clustered index as well.
func TestSelectionKeepsSQLServerChildrenWrittenInAnotherCaseE2E(t *testing.T) {
	selections := []struct {
		name  string
		flags func(schemas string) []string
	}{
		{name: "the schema", flags: func(schemas string) []string { return []string{schemas, "dbo"} }},
		{name: "include the view and what it reads", flags: func(string) []string { return []string{"--include", "v", "--include", "t"} }},
		{name: "exclude another table", flags: func(string) []string { return []string{"--exclude", "audit"} }},
	}
	for _, binary := range respelledPrograms {
		for _, selection := range selections {
			t.Run(binary.name+"/"+selection.name, func(t *testing.T) {
				c := qt.New(t)
				database, db := declaredSQLServerDatabase(c)
				dev, _ := declaredSQLServerDatabase(c)
				var document string
				for _, statement := range respelledSQLServer {
					declaredSQLServerExec(c, db, respelledNames("t", "v", statement))
					document += respelledNames("T", "V", statement) + ";\nGO\n"
				}
				held := sqlServerTriggerParents(c, database)
				file := writeDeclaredSchemaFile(c, "schema.sql", document)

				applied := clirun.Run(c, binary.program, clirun.Options{Dir: c.TempDir()},
					append(binary.args(database, dev, file), selection.flags(binary.schemas)...)...)

				c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
				c.Assert(applied.Stdout, qt.Contains, "Schema is synced, no changes to be made")
				c.Assert(held, qt.DeepEquals, []string{"tt ON t USER_TABLE AFTER", "tv ON v VIEW INSTEAD OF"})
				c.Assert(sqlServerTriggerParents(c, database), qt.DeepEquals, held)
				var indexes int
				c.Assert(db.QueryRowContext(c.Context(), "SELECT COUNT(*) FROM sys.indexes WHERE name = 'v_id'").Scan(&indexes), qt.IsNil)
				c.Assert(indexes, qt.Equals, 1)
			})
		}
	}
}

// TestExcludeTellsPostgreSQLNamesOfTwoCasesApartE2E excludes the view v beside
// a view "V". PostgreSQL holds both, so the trigger of "V" is still the run's
// to create, and the one of v is not.
func TestExcludeTellsPostgreSQLNamesOfTwoCasesApartE2E(t *testing.T) {
	const views = `CREATE TABLE users (id int PRIMARY KEY);
CREATE FUNCTION f() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$;
CREATE VIEW v AS SELECT id FROM users;
CREATE VIEW "V" AS SELECT id FROM users;
`
	const triggers = `CREATE TRIGGER lower_ins INSTEAD OF INSERT ON v FOR EACH ROW EXECUTE FUNCTION f();
CREATE TRIGGER upper_ins INSTEAD OF INSERT ON "V" FOR EACH ROW EXECUTE FUNCTION f();
`
	c := qt.New(t)
	database := declaredSchemaTarget(c, dbtarget.PostgreSQL)
	declaredSchemaExec(c, database, views)
	file := writeDeclaredSchemaFile(c, "schema.sql", views+triggers)

	applied := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file", file, "--auto-approve", "--exclude", "v")

	c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
	c.Assert(readScopeValue(c, database, "SELECT string_agg(tgname || ' ' || tgrelid::regclass, ',') FROM pg_trigger WHERE NOT tgisinternal"),
		qt.Equals, `upper_ins "V"`)
}
