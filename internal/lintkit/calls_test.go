package lintkit_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/lintkit"
)

// A statement that calls a function nobody described may run anything. The
// rows cover each way to write the function's name.
func TestCallsUnknownFunction_HappyPath(t *testing.T) {
	for _, test := range []struct{ dialect, sql string }{
		{"postgres", "UPDATE t SET n = f(n)"},
		{"postgres", "UPDATE t SET n = f2(n)"},
		{"postgres", "UPDATE t SET n = _f(n)"},
		{"postgres", "UPDATE t SET n = f$g(n)"},
		{"postgres", "UPDATE t SET n = größe(n)"},
		{"postgres", `UPDATE t SET n = "f"(n)`},
		{"mysql", "UPDATE t SET n = `f`(n)"},
		{"sqlserver", "UPDATE t SET n = [f](n)"},
		{"postgres", "UPDATE t SET n = app.length(n)"},
		{"postgres", "UPDATE t SET n = db.pg_catalog.length(n)"},
		{"postgres", "UPDATE t SET n = pg_catalog.app.length(n)"},
		{"postgres", "SELECT 1 FROM t JOIN u ON f(u.n)"},
		{"postgres", "ALTER TABLE t ALTER COLUMN n TYPE text USING f(n)"},
	} {
		t.Run(test.sql, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(lintkit.CallsUnknownFunction(written(test.dialect, test.sql)[0].Words), qt.IsTrue)
		})
	}
}

// A parenthesis that follows a sign, a number, a keyword, a type or an object a
// list belongs to is no call, and a built-in does what its name says.
func TestCallsUnknownFunction_OrdinaryStatement(t *testing.T) {
	for _, test := range []struct{ dialect, sql string }{
		{"postgres", "UPDATE t SET n = (n) + (1) || (2) | (3) ^ (4)"},
		{"postgres", "INSERT INTO t VALUES (1), (2)"},
		{"sqlserver", "SELECT TOP 5 (n) FROM t"},
		{"sqlserver", "SELECT TOP 9 (n) FROM t"},
		{"sqlserver", "SELECT TOP 0 (n) FROM t"},
		{"postgres", "UPDATE t SET n = length(n)"},
		{"postgres", "UPDATE t SET n = pg_catalog.length(n)"},
		{"postgres", "ALTER TABLE t ADD CONSTRAINT fk FOREIGN KEY (a) REFERENCES u (id)"},
		{"postgres", "CREATE INDEX i ON t USING btree (n)"},
		{"postgres", "ALTER TABLE t ADD CONSTRAINT x EXCLUDE USING gist (c WITH &&)"},
		{"postgres", "(SELECT 1)"},
	} {
		t.Run(test.sql, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(lintkit.CallsUnknownFunction(written(test.dialect, test.sql)[0].Words), qt.IsFalse)
		})
	}
}

// RunsUnread names a statement whose effect its text does not show.
func TestRunsUnread(t *testing.T) {
	const (
		procedure = "calls a procedure, whose body is not read"
		prepared  = "runs a procedure or a prepared statement, whose text is not read"
	)
	for _, test := range []struct{ dialect, sql, want string }{
		{"postgres", "CALL p()", procedure},
		{"sqlserver", "EXEC p", prepared},
		{"sqlserver", "EXEC dbo.p 1", prepared},
		{"sqlserver", "EXEC [app].[dbo].[p] 1", prepared},
		{"sqlserver", "EXEC @result = dbo.p", prepared},
		{"mysql", "EXECUTE stmt", prepared},

		{"sqlserver", "EXEC", ""},
		{"postgres", "CALL", ""},
		{"sqlserver", "EXEC @result =", ""},
		{"sqlserver", "EXEC @name @x = y", ""},
		{"sqlserver", "EXEC ('DROP TABLE t')", ""},
		{"sqlserver", "EXEC sys.sp_rename 'a', 'b'", ""},
		{"mariadb", "EXECUTE IMMEDIATE 'DROP TABLE t'", ""},
		{"postgres", "SELECT 1", ""},
	} {
		t.Run(test.sql, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(lintkit.RunsUnread(written(test.dialect, test.sql)[0].Words), qt.Equals, test.want)
		})
	}
}

// CreatesIndex reads the kind of index between CREATE and INDEX.
func TestCreatesIndex(t *testing.T) {
	for _, test := range []struct {
		dialect, sql string
		want         bool
	}{
		{"postgres", "CREATE INDEX i ON t (n)", true},
		{"sqlserver", "CREATE UNIQUE NONCLUSTERED INDEX i ON t (n)", true},
		{"mysql", "CREATE FULLTEXT INDEX i ON t (n)", true},
		{"oracle", "CREATE BITMAP INDEX i ON t (n)", true},
		{"mysql", "DROP INDEX i ON t", false},
		{"postgres", "CREATE TABLE t (index int)", false},
		{"postgres", "CREATE", false},
	} {
		t.Run(test.sql, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(lintkit.CreatesIndex(written(test.dialect, test.sql)[0].Words), qt.Equals, test.want)
		})
	}
}
