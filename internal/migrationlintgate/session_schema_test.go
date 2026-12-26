package migrationlintgate_test

import (
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/builtintest"
	"ptah.run/internal/migrationlintgate"
	"ptah.run/migration/lint"
)

// connectionPass is [gatePass] of the files of fsys, versions 1 to pending, for
// a connection that creates a table written without a schema in schema.
func connectionPass(c *qt.C, fsys fstest.MapFS, dialect, schema string, pending ...int64) []lint.Finding {
	policy, err := migrationlintgate.LoadPolicy(builtintest.Runtime(), fsys, dialect)
	c.Assert(err, qt.IsNil)
	findings, err := migrationlintgate.AnalyzeWithPolicy(c.Context(), builtintest.Runtime(), fsys,
		migrationlintgate.Pending{Versions: pending}, policy.WithSessionSchema(schema), "")
	c.Assert(err, qt.IsNil)
	return findings
}

// TestAnalyzeWithPolicy_PassesATableOfTheConnectionsSchema creates and empties a
// table of the schema the connection is in.
func TestAnalyzeWithPolicy_PassesATableOfTheConnectionsSchema(t *testing.T) {
	for _, test := range []struct{ name, dialect, schema, sql string }{
		{"the default schema", "postgres", "public", "CREATE TABLE t (a int); TRUNCATE public.t;"},
		{"another schema", "postgres", "app", "CREATE TABLE t (a int); TRUNCATE app.t;"},
		{"another schema, both bare", "postgres", "app", "CREATE TABLE t (a int); TRUNCATE t;"},
		{"another schema, both written", "postgres", "app", "CREATE TABLE public.t (a int); TRUNCATE public.t;"},
		{"the schema of an account", "sqlserver", "app", "CREATE TABLE t (a int); TRUNCATE TABLE app.t;"},
		{"a database", "mysql", "app", "CREATE TABLE t (a int); TRUNCATE t;"},
		{"a view", "postgres", "app", "DROP VIEW app.v; CREATE VIEW v AS SELECT 1 AS a;"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(connectionPass(c, pendingDirectory(test.sql), test.dialect, test.schema, 1), qt.HasLen, 0)
		})
	}
}

// TestAnalyzeWithPolicy_RefusesATableOutsideTheConnectionsSchema is the control:
// the file creates `users` in the schema of the connection and empties the table
// of the engine's default one.
func TestAnalyzeWithPolicy_RefusesATableOutsideTheConnectionsSchema(t *testing.T) {
	for _, test := range []struct{ name, dialect, schema, sql, want string }{
		{"the default schema", "postgres", "app",
			"CREATE TABLE users (id int); INSERT INTO users SELECT * FROM public.users; TRUNCATE public.users;", "destructive/truncate-table"},
		{"the default schema in a block", "postgres", "app",
			"CREATE TABLE users (id int); DO $$ BEGIN TRUNCATE public.users; END $$;", "destructive/truncate-table"},
		{"the schema of the connection", "postgres", "app", "CREATE TABLE public.y (id int); TRUNCATE y;", "destructive/truncate-table"},
		{"a function of the default schema", "postgres", "app",
			"DROP FUNCTION public.f(); CREATE FUNCTION f() RETURNS int LANGUAGE sql AS 'SELECT 1';", "destructive/drop-object"},
		{"the default schema beside the one of an account", "sqlserver", "app",
			"CREATE TABLE users (id int); TRUNCATE TABLE dbo.users;", "destructive/truncate-table"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(codesIn(connectionPass(c, pendingDirectory(test.sql), test.dialect, test.schema, 1)), qt.DeepEquals, []string{test.want})
		})
	}
}

// twoVersions is a directory of two migrations.
func twoVersions(first, second string) fstest.MapFS {
	fsys := pendingDirectory(first)
	fsys["0000000002_next.up.sql"] = &fstest.MapFile{Data: []byte(second)}
	fsys["0000000002_next.down.sql"] = &fstest.MapFile{Data: []byte("SELECT 1;\n")}
	return fsys
}

// TestAnalyzeWithPolicy_AFileMovesTheSessionOfTheNext runs two files in one
// session: the second creates `users` where the first left the session.
func TestAnalyzeWithPolicy_AFileMovesTheSessionOfTheNext(t *testing.T) {
	const second = "CREATE TABLE users (id int); TRUNCATE public.users;"
	for _, test := range []struct{ name, first string }{
		{"a search path", "SET search_path TO app;"},
		{"a search path in a block", "DO $$ BEGIN SET search_path TO app; END $$;"},
		{"a schema the search path may name", "CREATE SCHEMA app;"},
		{"a search path of the database", "ALTER DATABASE app SET search_path TO app;"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			fsys := twoVersions(test.first, second)

			c.Check(codesIn(connectionPass(c, fsys, "postgres", "public", 1, 2)), qt.DeepEquals, []string{"destructive/truncate-table"})
			// Applied before, the first file ran in another session.
			c.Check(connectionPass(c, fsys, "postgres", "public", 2), qt.HasLen, 0)
		})
	}
}

// TestAnalyzeWithPolicy_AFileLeavesTheSessionOfTheNext is the control: the first
// file moves nothing, or stands behind the second in the run.
func TestAnalyzeWithPolicy_AFileLeavesTheSessionOfTheNext(t *testing.T) {
	const own = "CREATE TABLE users (id int); TRUNCATE public.users;"
	for _, test := range []struct{ name, first, second string }{
		{"another setting", "SET lock_timeout = '1s';", own},
		{"a search path behind", own, "SET search_path TO app;"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(connectionPass(c, twoVersions(test.first, test.second), "postgres", "public", 1, 2), qt.HasLen, 0)
		})
	}
}
