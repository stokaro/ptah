package lintkit_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/lintkit"
)

func tableName(dialect, name string) lintkit.TableName {
	return lintkit.TableNameOf(dialect, lintkit.TableReference{Name: name, Normalized: name})
}

// Same compares two names as the dialect does.
func TestTableName_Same(t *testing.T) {
	for _, test := range []struct {
		dialect, a, b string
		want          bool
	}{
		{"postgres", "users", "USERS", true},
		{"postgres", "users", `"users"`, true},
		{"postgres", "users", `"Users"`, false},
		{"postgres", "public.users", "users", true},
		{"postgres", "public.users", "audit.users", false},
		{"postgres", `"a.b"`, "b", false},
		{"postgres", `"a""b"`, `"a""b"`, true},
		{"oracle", "users", `"USERS"`, true},
		{"oracle", "users", `"users"`, false},
		{"mysql", "`Users`", "users", false},
		{"mysql", "`users`", "users", true},
		{"sqlserver", "[Users]", "users", true},
		{"sqlserver", "db..users", "db.dbo.users", true},
		{"sqlserver", "db.dbo.users", "db..users", true},
		{"sqlserver", "[dbo].[users]", `"dbo"."users"`, true},
		{"", "Users", "users", true},
		{"postgres", "users", "", false},
		{"postgres", "", "", false},
		{"postgres", "", "users", false},
	} {
		t.Run(test.dialect+" "+test.a+" and "+test.b, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(tableName(test.dialect, test.a).Same(tableName(test.dialect, test.b)), qt.Equals, test.want)
		})
	}
}

// Temporary reads a name that only a table of the session can have.
func TestTableName_Temporary(t *testing.T) {
	for _, test := range []struct {
		dialect, name string
		want          bool
	}{
		{"sqlserver", "#t", true},
		{"sqlserver", "tempdb..t", true},
		{"sqlserver", "TempDB.dbo.t", true},
		{"postgres", "pg_temp.t", true},
		{"postgres", "pg_temp_3.t", true},
		{"sqlite", "temp.t", true},
		{"", "pg_temp.t", true},

		{"sqlserver", "dbo.t", false},
		{"mysql", "app..t", false},
		{"sqlserver", "tempdb.t", false},
		{"sqlserver", "app.dbo.t", false},
		{"postgres", "pg_temp", false},
		{"postgres", "public.t", false},
		{"postgres", "a.b.t", false},
		{"mysql", "temp.t", false},
	} {
		t.Run(test.dialect+" "+test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(tableName(test.dialect, test.name).Temporary(), qt.Equals, test.want)
		})
	}
}

// A dot inside the quotes of a name is part of it.
func TestTableName_Parts(t *testing.T) {
	for _, test := range []struct {
		dialect, name, last string
		qualified           bool
	}{
		{"postgres", "app.users", "users", true},
		{"postgres", `app."a.b"`, "a.b", true},
		{"postgres", `"a.b"`, "a.b", false},
		{"mysql", "`a.b`", "a.b", false},
		{"sqlserver", "[a.b]", "a.b", false},
	} {
		t.Run(test.dialect+" "+test.name, func(t *testing.T) {
			c := qt.New(t)
			name := tableName(test.dialect, test.name)
			c.Assert(name.Last(), qt.Equals, test.last)
			c.Assert(name.Qualified(), qt.Equals, test.qualified)
		})
	}
}

// InSchema puts a table where ALTER TABLE ... SET SCHEMA does.
func TestTableName_InSchema(t *testing.T) {
	c := qt.New(t)
	moved := tableName("postgres", "app.users").InSchema(tableName("postgres", "audit"))
	c.Assert(moved.Same(tableName("postgres", "audit.users")), qt.IsTrue)
	c.Assert(moved.Same(tableName("postgres", "app.users")), qt.IsFalse)
	c.Assert(moved.InSchema(lintkit.TableName{}).IsZero(), qt.IsTrue)
	c.Assert(lintkit.TableName{}.InSchema(moved).IsZero(), qt.IsTrue)
}

// Renamed keeps the schema of the table where the new name writes none.
func TestTableName_Renamed(t *testing.T) {
	for _, test := range []struct {
		from, to, same string
		other          string
	}{
		{"app.users", "people", "app.people", "public.people"},
		{"users", "app.people", "app.people", "public.people"},
		{"app.users", "audit.people", "audit.people", "app.people"},
		{"users", "people", "people", "users"},
	} {
		t.Run(test.from+" to "+test.to, func(t *testing.T) {
			c := qt.New(t)
			renamed := tableName("postgres", test.from).Renamed(tableName("postgres", test.to))
			c.Assert(renamed.Same(tableName("postgres", test.same)), qt.IsTrue)
			c.Assert(renamed.Same(tableName("postgres", test.other)), qt.IsFalse)
		})
	}
}

// CreatesTemporaryTable reads the words of a CREATE TABLE, and the name where
// that alone makes the table temporary.
func TestCreatesTemporaryTable(t *testing.T) {
	for _, test := range []struct {
		dialect, sql string
		want         bool
	}{
		{"postgres", "CREATE TEMP TABLE t (a int)", true},
		{"postgres", "CREATE TEMPORARY TABLE t (a int)", true},
		{"postgres", "CREATE GLOBAL TEMPORARY TABLE t (a int)", true},
		{"sqlserver", "CREATE TABLE #t (a int)", true},
		{"oracle", "CREATE GLOBAL TEMPORARY TABLE t (a int)", false},
		{"oracle", "CREATE PRIVATE TEMPORARY TABLE ora$ptt_t (a int)", true},
		{"postgres", "CREATE TABLE t (temporary int)", false},
		{"postgres", "CREATE TEMP VIEW t AS SELECT 1", false},
	} {
		t.Run(test.sql, func(t *testing.T) {
			c := qt.New(t)
			statement := written(test.dialect, test.sql)[0]
			name := lintkit.TableNameOf(test.dialect, lintkit.CreatedTable(statement.Words, statement.SourceWords))
			c.Assert(lintkit.CreatesTemporaryTable(test.dialect, statement.Words, name), qt.Equals, test.want)
		})
	}
}
