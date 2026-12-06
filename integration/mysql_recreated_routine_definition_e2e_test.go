//go:build integration

package integration_test

import (
	"database/sql"
	"regexp"
	"testing"

	qt "github.com/frankban/quicktest"
)

// recreatedRoutines are routines whose definitions information_schema reports
// in parts: a comment, a result and a parameter in a character set other than
// the database's, parameter names a statement takes only quoted, and data
// access characteristics no volatility implies. Each
// parameter is written in the spelling the reader writes it in, since SHOW
// CREATE prints a parameter list as it was written.
var recreatedRoutines = []string{
	"CREATE FUNCTION f_charset(x varchar(5) charset latin1 collate latin1_bin) " +
		"RETURNS VARCHAR(10) CHARSET latin1 DETERMINISTIC RETURN CONCAT(x, 'a')",
	"CREATE FUNCTION f_comment(x int) RETURNS INT DETERMINISTIC COMMENT 'it''s the count' RETURN x + 1",
	"CREATE FUNCTION f_names(`p``q` int, `select` int) RETURNS INT DETERMINISTIC RETURN `p``q` + `select`",
	"CREATE PROCEDURE p_names(OUT `order` int) DETERMINISTIC SET `order` = 1",
	"CREATE FUNCTION f_no_sql(x int) RETURNS INT DETERMINISTIC NO SQL RETURN x",
	"CREATE FUNCTION f_reads(x int) RETURNS INT DETERMINISTIC READS SQL DATA SQL SECURITY INVOKER RETURN x",
	"CREATE PROCEDURE p_modifies() MODIFIES SQL DATA SELECT 1",
	"CREATE PROCEDURE p_contains() NOT DETERMINISTIC CONTAINS SQL SELECT 1",
}

// builtOneByOne creates a database and sends it each statement on its own.
func (s mysqlScratch) builtOneByOne(c *qt.C, prefix string, statements ...string) (name, url string) {
	c.Helper()
	name, url = s.database(c, prefix)
	conn, err := sql.Open("mysql", mySQLDSNForDatabase(c, s.adminDSN, name))
	c.Assert(err, qt.IsNil)
	defer func() { c.Check(conn.Close(), qt.IsNil) }()
	for _, statement := range statements {
		_, err = conn.ExecContext(c.Context(), statement)
		c.Assert(err, qt.IsNil)
	}
	return name, url
}

// routineDefinitions answers the SHOW CREATE statement of each routine in
// database, in name order, without the definer, which the creating account
// sets.
func (s mysqlScratch) routineDefinitions(c *qt.C, database string, routines ...string) []string {
	c.Helper()
	definer := regexp.MustCompile(" DEFINER=`[^`]*`@`[^`]*`")
	definitions := make([]string, 0, len(routines))
	for _, routine := range routines {
		kind := "FUNCTION"
		if routine[0] == 'p' {
			kind = "PROCEDURE"
		}
		var name, mode, definition, client, connection, collation string
		c.Assert(s.admin.QueryRowContext(c.Context(), "SHOW CREATE "+kind+" `"+database+"`.`"+routine+"`").
			Scan(&name, &mode, &definition, &client, &connection, &collation), qt.IsNil)
		definitions = append(definitions, definer.ReplaceAllString(definition, ""))
	}
	return definitions
}

// TestSchemaApplyRecreatesARoutineAsStoredE2E creates routines by hand, plans
// them into an empty database from a read of the first, and compares SHOW
// CREATE of the two. A routine Ptah created again lost its comment, returned
// the database's character set, named its parameters bare, which the server
// refuses for a name holding a backquote and for select, and stated the data
// access its volatility implies rather than the one the server held.
func TestSchemaApplyRecreatesARoutineAsStoredE2E(t *testing.T) {
	routines := []string{"f_charset", "f_comment", "f_names", "p_names", "f_no_sql", "f_reads", "p_modifies", "p_contains"}
	for _, engine := range storedValueEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, engine.engine)
			sourceName, source := scratch.builtOneByOne(c, "rrsource", recreatedRoutines...)
			targetName, target := scratch.database(c, "rrtarget")

			applied := runPtahIn(c, "schema", "apply", "--db-url", target, "--to", source, "--auto-approve")
			planned := runPtahIn(c, "schema", "apply", "--db-url", target, "--to", source, "--dry-run")

			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			c.Assert(planned.ExitCode, qt.Equals, 0, historyComment(planned))
			c.Assert(planned.Stdout, qt.Contains, "Schema is synced, no changes to be made.", historyComment(planned))
			c.Assert(scratch.routineDefinitions(c, targetName, routines...), qt.DeepEquals,
				scratch.routineDefinitions(c, sourceName, routines...))
		})
	}
}

// TestSchemaApplyChangesARoutineCommentE2E changes only a routine's comment
// and plans again. The comment is part of the CREATE statement on MySQL and
// MariaDB, so the plan creates the routine again with the comment the source
// holds; compared nowhere, the change planned nothing.
func TestSchemaApplyChangesARoutineCommentE2E(t *testing.T) {
	for _, engine := range storedValueEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, engine.engine)
			_, source := scratch.builtOneByOne(c, "rcsource",
				"CREATE FUNCTION f_c() RETURNS INT DETERMINISTIC COMMENT 'new note' RETURN 1")
			targetName, target := scratch.builtOneByOne(c, "rctarget",
				"CREATE FUNCTION f_c() RETURNS INT DETERMINISTIC COMMENT 'old note' RETURN 1")

			applied := runPtahIn(c, "schema", "apply", "--db-url", target, "--to", source, "--auto-approve")
			planned := runPtahIn(c, "schema", "apply", "--db-url", target, "--to", source, "--dry-run")

			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			c.Assert(applied.Stdout, qt.Contains, "COMMENT 'new note'", historyComment(applied))
			c.Assert(planned.Stdout, qt.Contains, "Schema is synced, no changes to be made.", historyComment(planned))
			c.Assert(scratch.routineComment(c, targetName, "f_c"), qt.Equals, "new note")
		})
	}
}

// TestSchemaApplyChangesARoutineDataAccessE2E changes only a procedure's data
// access and plans again. The data access is part of the CREATE statement, so
// the plan creates the procedure again with the one the source holds; compared
// nowhere, the change planned nothing.
func TestSchemaApplyChangesARoutineDataAccessE2E(t *testing.T) {
	for _, engine := range storedValueEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, engine.engine)
			_, source := scratch.builtOneByOne(c, "rdsource", "CREATE PROCEDURE p_d() MODIFIES SQL DATA SELECT 1")
			targetName, target := scratch.builtOneByOne(c, "rdtarget", "CREATE PROCEDURE p_d() READS SQL DATA SELECT 1")

			applied := runPtahIn(c, "schema", "apply", "--db-url", target, "--to", source, "--auto-approve")
			planned := runPtahIn(c, "schema", "apply", "--db-url", target, "--to", source, "--dry-run")

			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			c.Assert(applied.Stdout, qt.Contains, "MODIFIES SQL DATA", historyComment(applied))
			c.Assert(planned.Stdout, qt.Contains, "Schema is synced, no changes to be made.", historyComment(planned))
			c.Assert(scratch.routineDataAccess(c, targetName, "p_d"), qt.Equals, "MODIFIES SQL DATA")
		})
	}
}

// routineDataAccess answers the data access information_schema reports for
// routine in database.
func (s mysqlScratch) routineDataAccess(c *qt.C, database, routine string) string {
	c.Helper()
	var access string
	c.Assert(s.admin.QueryRowContext(c.Context(),
		"SELECT SQL_DATA_ACCESS FROM information_schema.ROUTINES WHERE ROUTINE_SCHEMA = ? AND ROUTINE_NAME = ?",
		database, routine,
	).Scan(&access), qt.IsNil)
	return access
}

// routineComment answers the comment information_schema reports for routine
// in database.
func (s mysqlScratch) routineComment(c *qt.C, database, routine string) string {
	c.Helper()
	var comment string
	c.Assert(s.admin.QueryRowContext(c.Context(),
		"SELECT ROUTINE_COMMENT FROM information_schema.ROUTINES WHERE ROUTINE_SCHEMA = ? AND ROUTINE_NAME = ?",
		database, routine,
	).Scan(&comment), qt.IsNil)
	return comment
}

// TestSchemaApplyRecreatesARoutineCreatedInABatchE2E creates two routines in
// one batch of statements, applies them into an empty database from a read of
// the first, and plans again. MySQL stores the semicolon that ends the first
// statement in the first routine's body, and the routine Ptah creates is
// stored without it; read with it, the routine is planned again on every
// run. MariaDB stores neither semicolon and is the control.
func TestSchemaApplyRecreatesARoutineCreatedInABatchE2E(t *testing.T) {
	for _, engine := range storedValueEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, engine.engine)
			sourceName, source := scratch.database(c, "rbsource")
			_, target := scratch.database(c, "rbtarget")
			conn, err := sql.Open("mysql", mySQLDSNForDatabase(c, scratch.adminDSN, sourceName)+"?multiStatements=true")
			c.Assert(err, qt.IsNil)
			defer func() { c.Check(conn.Close(), qt.IsNil) }()
			_, err = conn.ExecContext(c.Context(), "CREATE FUNCTION f1() RETURNS INT DETERMINISTIC RETURN 1;\n"+
				"CREATE PROCEDURE p1() BEGIN SELECT 1; END;\nCREATE FUNCTION f2() RETURNS INT DETERMINISTIC RETURN 2;\n")
			c.Assert(err, qt.IsNil)

			applied := runPtahIn(c, "schema", "apply", "--db-url", target, "--to", source, "--auto-approve")
			planned := runPtahIn(c, "schema", "apply", "--db-url", target, "--to", source, "--dry-run")

			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			c.Assert(planned.ExitCode, qt.Equals, 0, historyComment(planned))
			c.Assert(planned.Stdout, qt.Contains, "Schema is synced, no changes to be made.", historyComment(planned))
		})
	}
}
