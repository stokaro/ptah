//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// javaScriptRoutines creates a function and a procedure written in
// JavaScript, as the server reads them. The function's source holds a
// semicolon, a quote, a backslash and `$$`, so it is quoted with a tag; the
// procedure's source starts and ends with a space.
const javaScriptRoutines = "CREATE FUNCTION f_js(x INT) RETURNS INT DETERMINISTIC LANGUAGE JAVASCRIPT " +
	"AS $js$let y = x; return y + 1 /* it's \\n $$ */;$js$;\n" +
	"CREATE PROCEDURE p_js(IN x INT) LANGUAGE JAVASCRIPT AS $$ let y = x; $$;\n"

// routineSources answers the routines of database as name, language and
// source, in name order and separated by a bar, as information_schema
// reports them.
func (s mysqlScratch) routineSources(c *qt.C, database string) string {
	c.Helper()
	var routines string
	c.Assert(s.admin.QueryRowContext(c.Context(),
		"SELECT COALESCE(GROUP_CONCAT(CONCAT_WS(' ', ROUTINE_NAME, EXTERNAL_LANGUAGE, ROUTINE_DEFINITION) "+
			"ORDER BY ROUTINE_NAME SEPARATOR '|'), '') FROM information_schema.ROUTINES WHERE ROUTINE_SCHEMA = ?",
		database,
	).Scan(&routines), qt.IsNil)
	return routines
}

// TestSchemaApplyRecreatesAJavaScriptRoutineE2E applies a database holding
// routines in JavaScript to an empty one and plans the same apply again. The
// apply creates each routine in JavaScript with its source as stored, and the
// second plan is empty. Read as SQL routines, they were written again with the
// source as an SQL body, and MySQL refused the statement with Error 1064. MySQL
// alone runs JavaScript; the community image stores a routine in it and has no
// component to run one, so the test reads the source back rather than calling
// the routine.
func TestSchemaApplyRecreatesAJavaScriptRoutineE2E(t *testing.T) {
	c := qt.New(t)
	scratch := newMySQLFamilyScratch(c, dbtarget.MySQLAdmin)
	sourceName, source := scratch.builtAs(c, "jssource", javaScriptRoutines)
	targetName, target := scratch.database(c, "jstarget")
	const want = "f_js JAVASCRIPT let y = x; return y + 1 /* it's \\n $$ */;|p_js JAVASCRIPT  let y = x; "

	applied := runPtahIn(c, "schema", "apply", "--db-url", target, "--to", source, "--auto-approve")
	planned := runPtahIn(c, "schema", "apply", "--db-url", target, "--to", source, "--dry-run")

	c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
	c.Assert(applied.Stdout, qt.Contains, "LANGUAGE JAVASCRIPT AS", historyComment(applied))
	c.Assert(planned.ExitCode, qt.Equals, 0, historyComment(planned))
	c.Assert(planned.Stdout, qt.Contains, "Schema is synced, no changes to be made.", historyComment(planned))
	c.Assert(scratch.routineSources(c, sourceName), qt.Equals, want)
	c.Assert(scratch.routineSources(c, targetName), qt.Equals, want)
}

// javaScriptMigrations are a table, then a function in JavaScript, then its
// removal. The function's source stands between dollar quotes and holds
// semicolons, which belong to the source: the file is split into statements
// before it runs, and a semicolon read as a statement boundary sends MySQL the
// head of the routine alone, which it refuses with Error 1064. The source of
// the function the rollback creates is a string literal, the other spelling
// MySQL takes.
var javaScriptMigrations = map[string]string{
	"0000000001_base.up.sql":   "CREATE TABLE t (id int PRIMARY KEY);\n",
	"0000000001_base.down.sql": "DROP TABLE t;\n",
	"0000000002_js.up.sql": "-- atlas:txmode none\n\n" +
		"CREATE FUNCTION f_js(x INT) RETURNS INT DETERMINISTIC LANGUAGE JAVASCRIPT AS $$let y = x; return y + 1;$$;\n" +
		"CREATE TABLE t_after (id int PRIMARY KEY);\n",
	"0000000002_js.down.sql": "DROP TABLE t_after;\nDROP FUNCTION f_js;\n",
	"0000000003_drop.up.sql": "DROP FUNCTION f_js;\n",
	"0000000003_drop.down.sql": "-- atlas:txmode none\n\n" +
		"CREATE FUNCTION f_js(x INT) RETURNS INT DETERMINISTIC LANGUAGE JAVASCRIPT AS 'let y = x; return y + 1;';\n",
}

// TestMigrationsDownPlanRecreatesAJavaScriptRoutineE2E rolls the target back
// from version 3 to version 2 with a rollback derived on a shadow database of
// another server. Version 3 dropped a function written in JavaScript, so the
// rollback creates it from the shadow's read, in JavaScript and with its
// source as stored. Read as an SQL routine, the rollback wrote the source as
// an SQL body and MySQL refused it. The up run and the shadow's replay both
// split version 2, whose source is dollar-quoted, so each runs the function
// whole and the table after it.
func TestMigrationsDownPlanRecreatesAJavaScriptRoutineE2E(t *testing.T) {
	c := qt.New(t)
	scratch := newMySQLFamilyScratch(c, dbtarget.MySQLAdmin)
	targetName, target := scratch.database(c, "jsrb_target")
	_, shadow := newMySQLFamilyScratch(c, dbtarget.MySQLDevServer).database(c, "jsrb_shadow")
	dir := c.TempDir()
	for name, body := range javaScriptMigrations {
		c.Assert(os.WriteFile(filepath.Join(dir, name), []byte(body), 0o600), qt.IsNil)
	}
	options := clirun.Options{
		Dir: c.TempDir(), Timeout: 2 * time.Minute,
		Env: append(clirun.WithoutPtahVariables(os.Environ()), "PTAH_TRUST_REPLAY_SQL=1"),
	}
	up := clirun.Run(c, clirun.Ptah, options, "migrations", "up", "--db-url", target, "--migrations-dir", dir,
		"--allow-destructive")
	c.Assert(up.ExitCode, qt.Equals, 0, historyComment(up))
	c.Assert(scratch.routineSources(c, targetName), qt.Equals, "")

	got := clirun.Run(c, clirun.Ptah, options, "migrations", "down", "--db-url", target, "--migrations-dir", dir,
		"--shadow-db", shadow, "--target", "2", "--plan", "--confirm")

	c.Assert(got.ExitCode, qt.Equals, 0, historyComment(got))
	c.Assert(got.Stdout, qt.Contains, "LANGUAGE JAVASCRIPT AS 'let y = x; return y + 1;'", historyComment(got))
	c.Assert(scratch.routineSources(c, targetName), qt.Equals, "f_js JAVASCRIPT let y = x; return y + 1;")
}

// javaScriptRoutineSQL is an SQL schema file holding routines in JavaScript:
// one source in a string literal and two in dollar quotes, each holding
// semicolons, with a characteristic before or after the language.
const javaScriptRoutineSQL = "CREATE TABLE t (id int PRIMARY KEY);\n" +
	"CREATE FUNCTION f_lit(x INT) RETURNS INT DETERMINISTIC LANGUAGE JAVASCRIPT AS 'let y = x; return y + 1;';\n" +
	"CREATE FUNCTION f_dq(x INT) RETURNS INT LANGUAGE JAVASCRIPT DETERMINISTIC AS $$ let y = x; return y + 2; $$;\n" +
	"CREATE PROCEDURE p_js(IN x INT) LANGUAGE JAVASCRIPT AS $js$ let y = x; $js$;\n"

// TestSchemaApplyCreatesAJavaScriptRoutineFromAnSQLFileE2E applies an SQL
// schema file holding routines in JavaScript and plans it again. The apply
// creates each routine in JavaScript with its source as the file writes it,
// spaces included, and the second plan is empty. Kept as text, such a routine
// refused the whole file.
func TestSchemaApplyCreatesAJavaScriptRoutineFromAnSQLFileE2E(t *testing.T) {
	c := qt.New(t)
	scratch := newMySQLFamilyScratch(c, dbtarget.MySQLAdmin)
	name, target := scratch.database(c, "jssql")
	file := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(file, []byte(javaScriptRoutineSQL), 0o600), qt.IsNil)

	applied := runPtahIn(c, "schema", "apply", "--db-url", target, "--schema-file", file, "--auto-approve")
	planned := runPtahIn(c, "schema", "apply", "--db-url", target, "--schema-file", file, "--dry-run")

	c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
	c.Assert(planned.ExitCode, qt.Equals, 0, historyComment(planned))
	c.Assert(planned.Stdout, qt.Contains, "Schema is synced, no changes to be made.", historyComment(planned))
	c.Assert(scratch.routineSources(c, name), qt.Equals,
		"f_dq JAVASCRIPT  let y = x; return y + 2; |f_lit JAVASCRIPT let y = x; return y + 1;|p_js JAVASCRIPT  let y = x; ")
}

// javaScriptRoutineYAML declares a function written in JavaScript.
const javaScriptRoutineYAML = `functions:
  f_js:
    parameters: "x INT"
    returns: INT
    language: JAVASCRIPT
    volatility: IMMUTABLE
    body: "return x + 1;"
`

// TestSchemaApplyCreatesAJavaScriptRoutineOnEachMySQLLineE2E applies a
// declared function in JavaScript to each certified MySQL line CI runs, and
// plans it again. MySQL 8.4 stores the routine as 26.10 does, so the
// capability that refuses one on an older server holds on both, the apply
// creates the routine in JavaScript, and the second plan is empty.
func TestSchemaApplyCreatesAJavaScriptRoutineOnEachMySQLLineE2E(t *testing.T) {
	servers := []struct {
		name   string
		server dbtarget.Engine
	}{
		{name: "MySQL 26.10", server: dbtarget.MySQLAdmin},
		{name: "MySQL 8.4", server: dbtarget.MySQL84FoldedServer},
	}
	for _, server := range servers {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, server.server)
			name, target := scratch.database(c, "jsline")
			file := filepath.Join(c.TempDir(), "schema.yaml")
			c.Assert(os.WriteFile(file, []byte(javaScriptRoutineYAML), 0o600), qt.IsNil)

			applied := runPtahIn(c, "schema", "apply", "--db-url", target, "--schema-file", file, "--auto-approve")
			planned := runPtahIn(c, "schema", "apply", "--db-url", target, "--schema-file", file, "--dry-run")

			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			c.Assert(applied.Stdout, qt.Contains, "LANGUAGE JAVASCRIPT AS 'return x + 1;'", historyComment(applied))
			c.Assert(planned.ExitCode, qt.Equals, 0, historyComment(planned))
			c.Assert(planned.Stdout, qt.Contains, "Schema is synced, no changes to be made.", historyComment(planned))
			c.Assert(scratch.routineSources(c, name), qt.Equals, "f_js JAVASCRIPT return x + 1;")
		})
	}
}
