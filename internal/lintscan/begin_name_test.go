package lintscan_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/core/sqlutil"
)

// TestSplit_BeginAndEndAsNames ends a CREATE that names something begin or end
// where the server ends it. Neither word is reserved on SQLite or ClickHouse,
// and begin is not on PostgreSQL. Read as the start of a body, the name takes
// every statement after the CREATE into it: lint does not see a DROP TABLE
// there, and the migrator sends it with the CREATE.
func TestSplit_BeginAndEndAsNames(t *testing.T) {
	for _, test := range []struct {
		name     string
		dialects []string
		sql      string
	}{
		{"a routine's parameter", []string{platform.Postgres, platform.CockroachDB, platform.YugabyteDB, ""},
			"CREATE FUNCTION overlaps_now(begin timestamptz, finish timestamptz) RETURNS boolean LANGUAGE sql AS $$ SELECT now() BETWEEN $1 AND $2 $$"},
		{"a routine", []string{platform.Postgres, ""}, "CREATE FUNCTION begin() RETURNS int LANGUAGE sql AS $$ SELECT 1 $$"},
		{"a column a PostgreSQL trigger watches", []string{platform.Postgres, ""},
			"CREATE TRIGGER t AFTER UPDATE OF a, begin ON bookings FOR EACH ROW EXECUTE FUNCTION tf()"},
		{"a lambda's parameter", []string{platform.ClickHouse, ""},
			"CREATE FUNCTION dur AS (begin, finish) -> dateDiff('second', begin, finish)"},
		{"a parameter of a routine with a standard body", []string{platform.Postgres, ""},
			"CREATE FUNCTION f(begin int) RETURNS int LANGUAGE sql BEGIN ATOMIC SELECT begin; SELECT CASE WHEN true THEN 1 END; END"},
		{"a parameter in a CASE of a standard body", []string{platform.Postgres},
			"CREATE FUNCTION f(begin int) RETURNS int LANGUAGE sql BEGIN ATOMIC SELECT CASE WHEN true THEN begin END; END"},
		{"a column a SQLite trigger watches", []string{platform.SQLite, ""},
			"CREATE TRIGGER t2 AFTER UPDATE OF begin ON shifts BEGIN SELECT 1; END"},
		{"the table of a SQLite trigger", []string{platform.SQLite, ""}, "CREATE TRIGGER t AFTER INSERT ON begin BEGIN SELECT 1; SELECT 2; END"},
		{"a row's columns in a SQLite trigger", []string{platform.SQLite, ""},
			"CREATE TRIGGER t1 AFTER INSERT ON shifts WHEN NEW.begin > 0 BEGIN INSERT INTO log(n) VALUES (NEW.end); INSERT INTO log(n) VALUES (NEW.begin); END"},
		{"columns in a SQLite trigger", []string{platform.SQLite, ""},
			"CREATE TRIGGER t AFTER INSERT ON shifts BEGIN UPDATE shifts SET begin = 1, end = 2 WHERE begin < 0; SELECT begin, end FROM shifts; END"},
		{"a temporary SQLite trigger", []string{platform.SQLite, ""}, "CREATE TEMP TRIGGER t AFTER INSERT ON shifts BEGIN SELECT 1; SELECT 2; END"},
	} {
		for _, dialect := range test.dialects {
			t.Run(test.name+" on "+dialect, func(t *testing.T) {
				c := qt.New(t)
				want := []string{test.sql, "DROP TABLE users"}
				script := test.sql + ";\nDROP TABLE users;\n"

				c.Check(lintedStatements(script, dialect), qt.DeepEquals, want)
				c.Check(sqlutil.SplitStatementsWithCommentsForDialect(script, dialect), qt.DeepEquals, want)
			})
		}
	}
}

// TestSplit_BodyKeepsItsStatements is the control: a statement inside a body
// is not one the migration runs.
func TestSplit_BodyKeepsItsStatements(t *testing.T) {
	for _, test := range []struct{ name, dialect, sql string }{
		{"a PostgreSQL standard body", platform.Postgres, "CREATE PROCEDURE p() LANGUAGE sql BEGIN ATOMIC DELETE FROM users; DELETE FROM logs; END"},
		{"a quoted routine's standard body", platform.Postgres, `CREATE PROCEDURE "p"() BEGIN ATOMIC DELETE FROM users; DELETE FROM logs; END`},
		{"a SQLite trigger on every update", platform.SQLite, `CREATE TRIGGER "t" AFTER UPDATE ON "a" FOR EACH ROW BEGIN DELETE FROM users; DELETE FROM logs; END`},
		{"a SQLite trigger in place of an update", platform.SQLite, "CREATE TRIGGER t INSTEAD OF UPDATE ON a BEGIN DELETE FROM users; DELETE FROM logs; END"},
		{"a SQLite trigger", platform.SQLite, "CREATE TRIGGER t AFTER INSERT ON a BEGIN DELETE FROM users; DELETE FROM logs; END"},
		{"a SQLite trigger with a quoted table", platform.SQLite, `CREATE TRIGGER "t" AFTER INSERT ON "a" FOR EACH ROW WHEN NEW.x = 1 BEGIN DELETE FROM users; DELETE FROM logs; END`},
		{"a SQLite trigger with a bracketed table", platform.SQLite, "CREATE TRIGGER [t] AFTER INSERT ON [a] BEGIN DELETE FROM users; DELETE FROM logs; END"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Check(lintedStatements(test.sql+";", test.dialect), qt.DeepEquals, []string{test.sql})
			c.Check(sqlutil.SplitStatementsWithCommentsForDialect(test.sql+";", test.dialect), qt.DeepEquals, []string{test.sql})
		})
	}
}
