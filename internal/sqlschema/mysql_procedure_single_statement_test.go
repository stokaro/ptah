package sqlschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/sqlschema"
)

// TestRead_MySQLSingleStatementProcedure_HappyPath reads a procedure whose
// body is one statement rather than a BEGIN ... END block. MySQL 26.10 and
// MariaDB 12.3 run `CREATE PROCEDURE p() SELECT id FROM t` and store
// `SELECT id FROM t` as its body; the body starts after the characteristics,
// whichever of them the header writes.
func TestRead_MySQLSingleStatementProcedure_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		sql      string
		wantBody string
		wantNote string
	}{
		{
			name:     "no characteristics",
			sql:      "CREATE TABLE t (id int PRIMARY KEY);\nCREATE PROCEDURE p() SELECT id FROM t;",
			wantBody: "SELECT id FROM t",
		},
		{
			name: "characteristics before the statement",
			sql: "CREATE TABLE t (id int PRIMARY KEY);\n" +
				"CREATE PROCEDURE p(IN v int) COMMENT 'adds' LANGUAGE SQL NOT DETERMINISTIC MODIFIES SQL DATA " +
				"SQL SECURITY INVOKER INSERT INTO t VALUES (v);",
			wantBody: "INSERT INTO t VALUES (v)",
			wantNote: "adds",
		},
		{
			name:     "a statement a mysqldump file closes with its own delimiter",
			sql:      "CREATE TABLE t (id int PRIMARY KEY);\nDELIMITER ;;\nCREATE PROCEDURE p()\nSELECT id FROM t ;;\nDELIMITER ;\n",
			wantBody: "SELECT id FROM t",
		},
	}
	for _, dialect := range []string{"mysql", "mariadb"} {
		for _, test := range tests {
			t.Run(dialect+" "+test.name, func(t *testing.T) {
				c := qt.New(t)

				database, _, err := sqlschema.Read([]byte(test.sql), dialect)

				c.Assert(err, qt.IsNil)
				c.Assert(database.Functions, qt.HasLen, 1)
				c.Assert(database.Functions[0].Kind, qt.Equals, "procedure")
				c.Assert(database.Functions[0].Body, qt.Equals, test.wantBody)
				c.Assert(database.Functions[0].Comment, qt.Equals, test.wantNote)
			})
		}
	}
}

// TestRead_MySQLSingleStatementProcedure_FailurePath refuses a procedure whose
// header ends without a body: nothing after the characteristics is a
// statement, and the server refuses it with a syntax error.
func TestRead_MySQLSingleStatementProcedure_FailurePath(t *testing.T) {
	for _, dialect := range []string{"mysql", "mariadb"} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)

			database, _, err := sqlschema.Read([]byte("CREATE PROCEDURE p() COMMENT 'x' DETERMINISTIC;"), dialect)

			c.Assert(err, qt.ErrorIs, sqlschema.ErrUnmodeledStatement)
			c.Assert(err, qt.ErrorMatches, `(?s).*procedure whose body was kept as text rather than parsed.*`)
			c.Assert(database.Functions, qt.HasLen, 0)
		})
	}
}

// TestRead_MySQLFlowControlRoutineBody_HappyPath keeps a function whose
// RETURN calls IF, and a procedure whose single statement does, read as
// before: an IF that is a call opens no flow-control statement.
func TestRead_MySQLFlowControlRoutineBody_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		sql      string
		wantBody string
	}{
		{name: "function", sql: "CREATE FUNCTION f(x int) RETURNS int DETERMINISTIC RETURN IF(x > 0, 1, 0);",
			wantBody: "RETURN IF(x > 0, 1, 0)"},
		{name: "procedure", sql: "CREATE PROCEDURE p(x int) SELECT IF(x > 0, 1, 0);", wantBody: "SELECT IF(x > 0, 1, 0)"},
	}
	for _, dialect := range []string{"mysql", "mariadb"} {
		for _, test := range tests {
			t.Run(dialect+" "+test.name, func(t *testing.T) {
				c := qt.New(t)

				database, _, err := sqlschema.Read([]byte(test.sql), dialect)

				c.Assert(err, qt.IsNil)
				c.Assert(database.Functions, qt.HasLen, 1)
				c.Assert(database.Functions[0].Body, qt.Equals, test.wantBody)
			})
		}
	}
}

// TestRead_MySQLFlowControlRoutineBody_FailurePath refuses a routine whose
// body is one flow-control statement rather than a BEGIN ... END block. MySQL
// 26.10 stores `IF x > 0 THEN RETURN 1; ELSE RETURN 0; END IF` as the body of
// such a function, and a plan that creates it is cut into statements at the
// semicolons inside it. Read from its first RETURN to the first semicolon, the
// body was `RETURN 1`, and a plan created the function with that body.
func TestRead_MySQLFlowControlRoutineBody_FailurePath(t *testing.T) {
	tests := []struct {
		name string
		head string
		body string
		want string
	}{
		{name: "function IF", head: "FUNCTION f(x int) RETURNS int DETERMINISTIC",
			body: "IF x > 0 THEN RETURN 1; ELSE RETURN 0; END IF", want: "function"},
		{name: "function CASE", head: "FUNCTION f(x int) RETURNS int DETERMINISTIC",
			body: "CASE WHEN x > 0 THEN RETURN 1; ELSE RETURN 0; END CASE", want: "function"},
		{name: "function labeled LOOP", head: "FUNCTION f(x int) RETURNS int DETERMINISTIC",
			body: "l: LOOP RETURN x; END LOOP l", want: "function"},
		{name: "procedure IF", head: "PROCEDURE p(x int)", body: "IF x > 0 THEN SELECT 1; END IF", want: "procedure"},
	}
	for _, dialect := range []string{"mysql", "mariadb"} {
		for _, test := range tests {
			t.Run(dialect+" "+test.name, func(t *testing.T) {
				c := qt.New(t)
				sql := "DELIMITER //\nCREATE " + test.head + "\n" + test.body + "//\nDELIMITER ;\n"

				database, _, err := sqlschema.Read([]byte(sql), dialect)

				c.Assert(err, qt.ErrorIs, sqlschema.ErrUnmodeledStatement)
				c.Assert(err, qt.ErrorMatches, `(?s).*a `+dialect+` `+test.want+` whose body was kept as text.*`)
				c.Assert(database.Functions, qt.HasLen, 0)
			})
		}
	}
}
