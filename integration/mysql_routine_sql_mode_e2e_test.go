//go:build integration

package integration_test

import (
	"database/sql"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"
)

// modedObjects creates, on one session, a function and a trigger under a mode
// that names no strict mode and a procedure under no mode at all. Each body
// stores 200 or 300 in a TINYINT: under its held mode the value is cut to
// 127, under a strict mode the statement fails.
var modedObjects = []string{
	"CREATE TABLE t (id int PRIMARY KEY, v tinyint)",
	"SET SESSION sql_mode = 'NO_ENGINE_SUBSTITUTION'",
	"CREATE FUNCTION f_loose() RETURNS tinyint DETERMINISTIC RETURN 200",
	"CREATE TRIGGER t_bi BEFORE INSERT ON t FOR EACH ROW SET NEW.v = 300",
	"SET SESSION sql_mode = ''",
	"CREATE PROCEDURE p_empty() DETERMINISTIC BEGIN SELECT 1; END",
}

// heldModes is what the server holds for [modedObjects].
var heldModes = []string{"f_loose=NO_ENGINE_SUBSTITUTION", "p_empty=", "t_bi=NO_ENGINE_SUBSTITUTION"}

// TestSchemaApplyKeepsTheRoutineSQLModeE2E applies objects created under a
// loose mode and under no mode from a read of their database, on a strict
// session and on a loose one, and plans again. The target holds the modes the
// source does, the function answers 127 and the trigger stores 127, and the
// next plan is empty. Without the carried mode, the window that makes a
// session strict creates the objects under its own mode: the function fails,
// and the next plan reports nothing.
func TestSchemaApplyKeepsTheRoutineSQLModeE2E(t *testing.T) {
	targets := []struct {
		name   string
		target []string
	}{
		{name: "into an empty database", target: []string{"CREATE TABLE t (id int PRIMARY KEY, v tinyint)"}},
		{name: "over the server's mode", target: []string{
			"CREATE TABLE t (id int PRIMARY KEY, v tinyint)",
			"CREATE FUNCTION f_loose() RETURNS tinyint DETERMINISTIC RETURN 200",
			"CREATE TRIGGER t_bi BEFORE INSERT ON t FOR EACH ROW SET NEW.v = 300",
			"CREATE PROCEDURE p_empty() DETERMINISTIC BEGIN SELECT 1; END",
		}},
	}
	sessions := []struct {
		name, sqlMode string
	}{
		{name: "a strict session", sqlMode: "@@GLOBAL.sql_mode"},
		{name: "a loose session", sqlMode: "'ALLOW_INVALID_DATES'"},
	}
	for _, engine := range storedValueEngines {
		for _, target := range targets {
			for _, session := range sessions {
				t.Run(engine.name+"/"+target.name+"/"+session.name, func(t *testing.T) {
					c := qt.New(t)
					scratch := newMySQLFamilyScratch(c, engine.engine)
					_, source := scratch.builtOnOneSession(c, "modesrc", modedObjects...)
					targetName, built := scratch.builtOneByOne(c, "modedst", target.target...)
					url := withSQLMode(c, built, session.sqlMode)

					applied := runPtahIn(c, "schema", "apply", "--db-url", url, "--to", source, "--auto-approve")
					planned := runPtahIn(c, "schema", "apply", "--db-url", url, "--to", source, "--dry-run")

					c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
					c.Assert(applied.Stdout, qt.Contains, "SET SESSION sql_mode = 'NO_ENGINE_SUBSTITUTION';", historyComment(applied))
					c.Assert(planned.ExitCode, qt.Equals, 0, historyComment(planned))
					c.Assert(planned.Stdout, qt.Contains, "Schema is synced, no changes to be made.", historyComment(planned))
					c.Assert(scratch.objectModes(c, targetName), qt.DeepEquals, heldModes)
					c.Assert(scratch.loosenedValues(c, targetName), qt.DeepEquals, []int{127, 127})
				})
			}
		}
	}
}

// modedModels declares the objects of [modedObjects] with the modes they are
// created under.
const modedModels = `package models

//ptah:schema:table name="t"
type T struct {
	//ptah:schema:field name="id" type="INT" primary="true"
	ID int
	//ptah:schema:field name="v" type="TINYINT"
	V int
}

//ptah:schema:function name="f_loose" returns="tinyint" volatility="IMMUTABLE" body="RETURN 200" sql_mode="NO_ENGINE_SUBSTITUTION"
//ptah:schema:procedure name="p_empty" body="BEGIN SELECT 1; END" sql_mode=""
//ptah:schema:trigger name="t_bi" table="t" timing="BEFORE" event="INSERT" body="SET NEW.v = 300" sql_mode="NO_ENGINE_SUBSTITUTION"
type Routines struct{}
`

// TestMigrationsCarryTheRoutineSQLModeE2E generates a migration from models
// that declare the modes against a database holding the function under the
// server's mode, runs it up, plans again and rolls it back. The up file
// creates each object under its declared mode, the next plan writes no
// migration, and the down file creates the function under the mode the
// database held. Without the statements that carry the mode, the migrator
// creates each object under its own session's mode.
func TestMigrationsCarryTheRoutineSQLModeE2E(t *testing.T) {
	for _, engine := range storedValueEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, engine.engine)
			targetName, target := scratch.builtOneByOne(c, "modemig",
				"CREATE TABLE t (id int PRIMARY KEY, v tinyint)",
				"CREATE FUNCTION f_loose() RETURNS tinyint DETERMINISTIC RETURN 200",
			)
			before := scratch.objectModes(c, targetName)
			models := filepath.Join(c.TempDir(), "models")
			migrations := filepath.Join(c.TempDir(), "migrations")
			c.Assert(os.MkdirAll(models, 0o750), qt.IsNil)
			c.Assert(os.WriteFile(filepath.Join(models, "models.go"), []byte(modedModels), 0o600), qt.IsNil)

			generated := runPtahIn(c, "migrations", "generate", "--db-url", target, "--root-dir", models,
				"--migrations-dir", migrations, "--name", "modes")
			up := runPtahIn(c, "migrations", "up", "--db-url", target, "--migrations-dir", migrations, "--allow-destructive")
			afterUp := scratch.objectModes(c, targetName)
			values := scratch.loosenedValues(c, targetName)
			again := runPtahIn(c, "migrations", "generate", "--db-url", target, "--root-dir", models,
				"--migrations-dir", migrations, "--name", "again")
			down := runPtahIn(c, "migrations", "down", "--db-url", target, "--migrations-dir", migrations, "--confirm", "--limit", "1")

			c.Assert(generated.ExitCode, qt.Equals, 0, historyComment(generated))
			c.Assert(up.ExitCode, qt.Equals, 0, historyComment(up))
			c.Assert(afterUp, qt.DeepEquals, heldModes)
			c.Assert(values, qt.DeepEquals, []int{127, 127})
			c.Assert(again.ExitCode, qt.Equals, 0, historyComment(again))
			c.Assert(again.Stdout, qt.Contains, "no migration files generated", historyComment(again))
			c.Assert(down.ExitCode, qt.Equals, 0, historyComment(down))
			c.Assert(scratch.objectModes(c, targetName), qt.DeepEquals, before)
		})
	}
}

// changedBodies declares the objects of [heldStateObjects] with other bodies
// and with no sql_mode or data access.
const changedBodies = "CREATE TABLE t (id int PRIMARY KEY, v tinyint);\n" +
	"CREATE FUNCTION f_loose() RETURNS tinyint DETERMINISTIC RETURN 201;\n" +
	"CREATE TRIGGER t_bi BEFORE INSERT ON t FOR EACH ROW SET NEW.v = 301;\n" +
	"CREATE PROCEDURE p_bare() BEGIN SELECT 2; END;\n"

// heldStateObjects creates a function, a trigger and a procedure under a
// loose mode. The procedure states no data access, which the server holds as
// CONTAINS SQL.
var heldStateObjects = []string{
	"CREATE TABLE t (id int PRIMARY KEY, v tinyint)",
	"SET SESSION sql_mode = 'NO_ENGINE_SUBSTITUTION'",
	"CREATE FUNCTION f_loose() RETURNS tinyint DETERMINISTIC RETURN 200",
	"CREATE TRIGGER t_bi BEFORE INSERT ON t FOR EACH ROW SET NEW.v = 300",
	"CREATE PROCEDURE p_bare() BEGIN SELECT 1; END",
}

// TestSchemaApplyKeepsTheHeldRoutineStateE2E changes the bodies of objects
// created under a loose mode from a declaration that states no mode and no
// data access, and plans again. Each object is created again under the mode
// the server held, the procedure keeps CONTAINS SQL, and the next plan is
// empty. Without the carry, the objects are created under the session's
// strict mode and the procedure as READS SQL DATA, the access its volatility
// implies.
func TestSchemaApplyKeepsTheHeldRoutineStateE2E(t *testing.T) {
	for _, engine := range storedValueEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, engine.engine)
			targetName, target := scratch.builtOnOneSession(c, "modeheld", heldStateObjects...)
			schema := quotedTextSchemaFile(c, changedBodies)

			applied := runPtahIn(c, "schema", "apply", "--db-url", target, "--schema-file", schema, "--auto-approve")
			planned := runPtahIn(c, "schema", "apply", "--db-url", target, "--schema-file", schema, "--dry-run")

			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			c.Assert(applied.Stdout, qt.Contains, "BEGIN SELECT 2; END", historyComment(applied))
			c.Assert(planned.ExitCode, qt.Equals, 0, historyComment(planned))
			c.Assert(planned.Stdout, qt.Contains, "Schema is synced, no changes to be made.", historyComment(planned))
			c.Assert(scratch.objectModes(c, targetName), qt.DeepEquals, []string{
				"f_loose=NO_ENGINE_SUBSTITUTION", "p_bare=NO_ENGINE_SUBSTITUTION", "t_bi=NO_ENGINE_SUBSTITUTION",
			})
			c.Assert(scratch.routineDataAccess(c, targetName, "p_bare"), qt.Equals, "CONTAINS SQL")
			c.Assert(scratch.loosenedValues(c, targetName), qt.DeepEquals, []int{127, 127})
		})
	}
}

// carriedModeMigrations are a directory whose version 1 creates t, f_loose
// and t_bi under a loose mode, between the statements a generated migration
// writes, and whose version 2 drops the function and the trigger.
var carriedModeMigrations = map[string]string{
	"0000000000001_init.up.sql": "-- +ptah no_transaction\n" +
		"CREATE TABLE t (id int PRIMARY KEY, v tinyint);\n" +
		"SET @ptah_sql_mode = @@SESSION.sql_mode;\n" +
		"SET SESSION sql_mode = 'NO_ENGINE_SUBSTITUTION';\n" +
		"CREATE FUNCTION f_loose() RETURNS tinyint DETERMINISTIC RETURN 200;\n" +
		"CREATE TRIGGER t_bi BEFORE INSERT ON t FOR EACH ROW SET NEW.v = 300;\n" +
		"SET SESSION sql_mode = @ptah_sql_mode;\n",
	"0000000000001_init.down.sql": "DROP TRIGGER t_bi;\nDROP FUNCTION f_loose;\nDROP TABLE t;\n",
	"0000000000002_drop.up.sql":   "-- +ptah no_transaction\nDROP TRIGGER t_bi;\nDROP FUNCTION f_loose;\n",
	"0000000000002_drop.down.sql": "SELECT 1;\n",
}

// TestMigrationsDownPlanRecreatesUnderTheHeldModeE2E rolls version 2 of
// [carriedModeMigrations] back with a plan derived on a shadow database, on
// a loose target session. The shadow database is a scratch database of the
// target's server, so the replay of a routine is trusted. The replay creates
// the objects under the carried mode, the plan carries it to the target, and
// the target holds it: the
// function returns 127 and the trigger stores 127. Without the carried mode
// the window that makes the session strict creates them under its own mode,
// and the function fails.
func TestMigrationsDownPlanRecreatesUnderTheHeldModeE2E(t *testing.T) {
	for _, engine := range storedValueEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, engine.engine)
			targetName, target := scratch.database(c, "modedown")
			_, shadow := scratch.database(c, "modeshadow")
			dir := filepath.Join(c.TempDir(), "migrations")
			c.Assert(os.MkdirAll(dir, 0o750), qt.IsNil)
			for name, body := range carriedModeMigrations {
				c.Assert(os.WriteFile(filepath.Join(dir, name), []byte(body), 0o600), qt.IsNil)
			}

			up := runPtahIn(c, "migrations", "up", "--db-url", target, "--migrations-dir", dir, "--allow-destructive")
			down := runPtahIn(c, "migrations", "down", "--db-url", withSQLMode(c, target, "'ALLOW_INVALID_DATES'"),
				"--migrations-dir", dir, "--target", "1", "--plan", "--shadow-db", shadow, "--trust-replay-sql", "--confirm")

			c.Assert(up.ExitCode, qt.Equals, 0, historyComment(up))
			c.Assert(down.ExitCode, qt.Equals, 0, historyComment(down))
			c.Assert(scratch.objectModes(c, targetName), qt.DeepEquals,
				[]string{"f_loose=NO_ENGINE_SUBSTITUTION", "t_bi=NO_ENGINE_SUBSTITUTION"})
			c.Assert(scratch.loosenedValues(c, targetName), qt.DeepEquals, []int{127, 127})
		})
	}
}

// sessionModeMigrations are a directory whose version 1 creates t, f_kept
// and t_bi under the mode of the session that runs it, and whose version 2
// creates table u.
var sessionModeMigrations = map[string]string{
	"0000000000001_init.up.sql": "-- +ptah no_transaction\n" +
		"CREATE TABLE t (id int PRIMARY KEY, v tinyint);\n" +
		"CREATE FUNCTION f_kept() RETURNS tinyint DETERMINISTIC RETURN 200;\n" +
		"CREATE TRIGGER t_bi BEFORE INSERT ON t FOR EACH ROW SET NEW.v = 300;\n",
	"0000000000001_init.down.sql": "DROP TRIGGER t_bi;\nDROP FUNCTION f_kept;\nDROP TABLE t;\n",
	"0000000000002_more.up.sql":   "CREATE TABLE u (id int PRIMARY KEY);\n",
	"0000000000002_more.down.sql": "DROP TABLE u;\n",
}

// TestMigrationsDownPlanLeavesTheModeOfTheSessionAloneE2E applies
// [sessionModeMigrations] on a loose session and rolls version 2 back with a
// plan derived on a shadow database whose session has the server's strict
// default. The replay creates f_kept and t_bi under the shadow session's
// mode, which no file states, so the plan reads them with none: it drops u
// and leaves the routine and the trigger as the target holds them. Read with
// the shadow session's mode, both would differ from the target's and the plan
// would create them again under the strict mode. The shadow database is on a
// second server: on the target's, the replay refuses to empty it while the
// target holds a function.
func TestMigrationsDownPlanLeavesTheModeOfTheSessionAloneE2E(t *testing.T) {
	for _, engine := range mysqlDevServerEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, engine.admin)
			targetName, target := scratch.database(c, "modekeep")
			_, shadow := newMySQLFamilyScratch(c, engine.dev).database(c, "modekeepshadow")
			dir := filepath.Join(c.TempDir(), "migrations")
			c.Assert(os.MkdirAll(dir, 0o750), qt.IsNil)
			for name, body := range sessionModeMigrations {
				c.Assert(os.WriteFile(filepath.Join(dir, name), []byte(body), 0o600), qt.IsNil)
			}
			loose := withSQLMode(c, target, looseSQLMode)

			up := runPtahIn(c, "migrations", "up", "--db-url", loose, "--migrations-dir", dir, "--tx-mode", "none")
			down := runPtahIn(c, "migrations", "down", "--db-url", loose, "--migrations-dir", dir,
				"--target", "1", "--plan", "--shadow-db", shadow, "--trust-replay-sql", "--confirm")

			c.Assert(up.ExitCode, qt.Equals, 0, historyComment(up))
			c.Assert(down.ExitCode, qt.Equals, 0, historyComment(down))
			c.Assert(down.Stdout, qt.Contains, "Derived rollback plan: 1 statements")
			c.Assert(scratch.objectModes(c, targetName), qt.DeepEquals,
				[]string{"f_kept=NO_ENGINE_SUBSTITUTION", "t_bi=NO_ENGINE_SUBSTITUTION"})
		})
	}
}

// builtOnOneSession creates a database and sends it each statement on one
// session, so a SET SESSION reaches the statements after it.
func (s mysqlScratch) builtOnOneSession(c *qt.C, prefix string, statements ...string) (name, url string) {
	c.Helper()
	name, url = s.database(c, prefix)
	db, err := sql.Open("mysql", mySQLDSNForDatabase(c, s.adminDSN, name))
	c.Assert(err, qt.IsNil)
	defer func() { c.Check(db.Close(), qt.IsNil) }()
	conn, err := db.Conn(c.Context())
	c.Assert(err, qt.IsNil)
	defer func() { c.Check(conn.Close(), qt.IsNil) }()
	for _, statement := range statements {
		_, err = conn.ExecContext(c.Context(), statement)
		c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
	}
	return name, url
}

// objectModes answers `name=mode` for each routine and trigger of database,
// in name order, with the mode the server holds for it.
func (s mysqlScratch) objectModes(c *qt.C, database string) []string {
	c.Helper()
	rows, err := s.admin.QueryContext(c.Context(), `
		SELECT CONCAT(ROUTINE_NAME, '=', SQL_MODE) AS held FROM information_schema.ROUTINES WHERE ROUTINE_SCHEMA = ?
		UNION ALL
		SELECT CONCAT(TRIGGER_NAME, '=', SQL_MODE) FROM information_schema.TRIGGERS WHERE TRIGGER_SCHEMA = ?
		ORDER BY held`, database, database)
	c.Assert(err, qt.IsNil)
	defer func() { c.Check(rows.Close(), qt.IsNil) }()
	var modes []string
	for rows.Next() {
		var held string
		c.Assert(rows.Scan(&held), qt.IsNil)
		modes = append(modes, held)
	}
	c.Assert(rows.Err(), qt.IsNil)
	return modes
}

// loosenedValues calls f_loose and inserts a row through t_bi on a strict
// session, and answers the value the function returns and the value the
// trigger stores.
func (s mysqlScratch) loosenedValues(c *qt.C, database string) []int {
	c.Helper()
	db, err := sql.Open("mysql", mySQLDSNForDatabase(c, s.adminDSN, database))
	c.Assert(err, qt.IsNil)
	defer func() { c.Check(db.Close(), qt.IsNil) }()
	var returned, stored int
	c.Assert(db.QueryRowContext(c.Context(), "SELECT f_loose()").Scan(&returned), qt.IsNil)
	_, err = db.ExecContext(c.Context(), "INSERT INTO t (id) VALUES (1)")
	c.Assert(err, qt.IsNil)
	c.Assert(db.QueryRowContext(c.Context(), "SELECT v FROM t WHERE id = 1").Scan(&stored), qt.IsNil)
	return []int{returned, stored}
}
