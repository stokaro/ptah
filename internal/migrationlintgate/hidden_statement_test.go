package migrationlintgate_test

import (
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"
)

// pendingDirectory is a directory of one migration and no lint policy, as
// `ptah migrations up` finds one by default. Oracle, which lint refuses to
// name in a policy, is gated without one too.
func pendingDirectory(up string) fstest.MapFS {
	return fstest.MapFS{
		"0000000001_change.up.sql":   {Data: []byte(up)},
		"0000000001_change.down.sql": {Data: []byte("SELECT 1;\n")},
	}
}

// TestAnalyze_RefusesAStatementBesideTextOnlyItsEngineReads puts a DROP TABLE,
// or a DROP COLUMN, beside text whose reading differs between engines: a
// comment, a quoted name, white space or an executable comment. The server
// runs the drop in each, so `ptah migrations up` refuses the file as it
// refuses the plain statement.
func TestAnalyze_RefusesAStatementBesideTextOnlyItsEngineReads(t *testing.T) {
	table, column := []string{"destructive/drop-table"}, []string{"destructive/drop-column"}
	for _, test := range []struct {
		name, dialect, sql string
		want               []string
	}{
		{"two dashes before a digit on MySQL", "mysql", "UPDATE users SET id = id--1 ORDER BY id DESC; DROP TABLE users;", table},
		{"two dashes before a digit on MariaDB", "mariadb", "SELECT 5--1; DROP TABLE users;", table},
		{"an apostrophe in a bracketed name on SQLite", "sqlite", "CREATE TABLE notes ([author's note] TEXT);\nDROP TABLE users;", table},
		{"a comment marker in a bracketed name on SQLite", "sqlite", "CREATE TABLE notes ([x/*y] TEXT);\nDROP TABLE users;", table},
		{"a bracketed table on SQLite", "sqlite", "DROP TABLE [users];", table},
		{"a bracketed column on SQLite", "sqlite", "ALTER TABLE [users] DROP COLUMN [email];", column},
		{"a carriage return after a comment on PostgreSQL", "postgres", "-- note\rDROP TABLE users;", table},
		{"a carriage return after a trailing comment on PostgreSQL", "postgres", "SELECT 1; -- note\rDROP TABLE users;", table},
		{"a form feed on PostgreSQL", "postgres", "DROP\fTABLE users;", table},
		{"a form feed on MySQL", "mysql", "DROP\fTABLE users;", table},
		{"a form feed on SQLite", "sqlite", "DROP\fTABLE users;", table},
		{"a dump restriction line on PostgreSQL", "postgres", "\\restrict k\nDROP TABLE users;", table},
		{"a terminator line on Oracle", "oracle", "SELECT 1 FROM dual\n/\nDROP TABLE users\n/\n", table},
		{"an executable comment closed after DROP on MySQL", "mysql", "/*!50000 DROP */ TABLE users;", table},
		{"an executable comment closed after DROP on MariaDB", "mariadb", "/*M! DROP */ TABLE users;", table},
		{"an executable comment closed before a clause on MySQL", "mysql", "/*!50000 ALTER TABLE users */ DROP COLUMN email;", column},
		{"an executable comment closed before a clause on MariaDB", "mariadb", "/*M!100100 ALTER TABLE users */ DROP COLUMN email;", column},
		{"a backslash before the quote that ends a string on MySQL", "mysql", `ALTER TABLE users COMMENT = 'x\', DROP COLUMN email;`, column},
		{"a backslash before the quote that ends a string on MariaDB", "mariadb", `ALTER TABLE users COMMENT = 'x\', DROP COLUMN email;`, column},
		{"a drop in front of a string with a backslash", "mysql", `ALTER TABLE users DROP COLUMN email, COMMENT = 'x\', ADD INDEX i (id);`, column},
		{"a body that opens in an executable comment", "mysql", "/*!99999 CREATE PROCEDURE p() BEGIN */ SELECT 1; DROP TABLE users;", table},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(codesIn(gatePass(t, pendingDirectory(test.sql), test.dialect)), qt.DeepEquals, test.want)
		})
	}
}

// TestAnalyze_RefusesAStatementAfterANameSpelledBegin ends a CREATE where the
// server ends it, so the DROP TABLE after it is a statement of its own.
func TestAnalyze_RefusesAStatementAfterANameSpelledBegin(t *testing.T) {
	for _, test := range []struct{ name, dialect, sql string }{
		{"a parameter on PostgreSQL", "postgres",
			"CREATE FUNCTION overlaps_now(begin timestamptz, finish timestamptz) RETURNS boolean LANGUAGE sql AS $$ SELECT now() BETWEEN $1 AND $2 $$;\nDROP TABLE users;"},
		{"a parameter on CockroachDB", "cockroachdb",
			"CREATE FUNCTION overlaps_now(begin timestamptz, finish timestamptz) RETURNS boolean LANGUAGE sql AS $$ SELECT now() BETWEEN $1 AND $2 $$;\nDROP TABLE users;"},
		{"a trigger's column on PostgreSQL", "postgres",
			"CREATE TRIGGER t AFTER UPDATE OF begin ON bookings FOR EACH ROW EXECUTE FUNCTION tf(); DROP TABLE users;"},
		{"a trigger's column on SQLite", "sqlite",
			"CREATE TRIGGER t2 AFTER UPDATE OF begin ON shifts BEGIN SELECT 1; END; DROP TABLE users;"},
		{"a lambda's parameter on ClickHouse", "clickhouse",
			"CREATE FUNCTION dur AS (begin, finish) -> dateDiff('second', begin, finish); DROP TABLE users;"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(codesIn(gatePass(t, pendingDirectory(test.sql), test.dialect)),
				qt.DeepEquals, []string{"destructive/drop-table"})
		})
	}
}

// TestAnalyze_PassesTextTheServerDoesNotRun is the control: the same words in
// a comment, a string, a quoted name or a stored body destroy nothing.
func TestAnalyze_PassesTextTheServerDoesNotRun(t *testing.T) {
	for _, test := range []struct{ name, dialect, sql string }{
		{"a nested comment on CockroachDB", "cockroachdb", "SELECT 1; /* a /* b */ DROP TABLE users; */ SELECT 2;"},
		{"a nested comment on YugabyteDB", "yugabytedb", "SELECT 1; /* a /* b */ DROP TABLE users; */ SELECT 2;"},
		{"a line comment on MySQL", "mysql", "SELECT 1; -- DROP TABLE users;\nSELECT 2;"},
		{"a bracketed name on SQLite", "sqlite", "CREATE TABLE notes ([a; DROP TABLE users;] TEXT);"},
		{"a string on MySQL", "mysql", "INSERT INTO notes VALUES ('it\\'s; DROP TABLE users;');"},
		{"an escaped quote on MySQL", "mysql", `ALTER TABLE users COMMENT = 'it\'s, DROP COLUMN email';`},
		{"two escaped quotes on MySQL", "mysql", `INSERT INTO notes VALUES ('it\'s', 'DROP TABLE users', 'she\'s');`},
		{"a backslash before the quote that ends a string on SQLite", "sqlite", `INSERT INTO notes VALUES ('x\', 'DROP TABLE users');`},
		{"a trigger's body on SQLite", "sqlite", "CREATE TRIGGER t AFTER INSERT ON shifts BEGIN SELECT NEW.end; DELETE FROM users; END;"},
		{"a standard body on PostgreSQL", "postgres", "CREATE PROCEDURE p(begin int) LANGUAGE sql BEGIN ATOMIC DELETE FROM users; DELETE FROM logs; END;"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(gatePass(t, pendingDirectory(test.sql), test.dialect), qt.HasLen, 0)
		})
	}
}
