package lintkit_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/lintkit"
)

// oneTable reports whether the name a in the first statement of sql and the
// name b in the last one are surely one table's, in a session that starts in
// schema.
func oneTable(dialect, schema, a, sql, b string) bool {
	statements := written(dialect, sql)
	read := make([]lintkit.ObjectStatement, 0, len(statements))
	for i := range statements {
		read = append(read, lintkit.ObjectStatement{Statement: &statements[i]})
	}
	sessions := lintkit.SessionsOf(dialect, lintkit.SessionIn(dialect, schema), read)
	return tableName(dialect, a).In(sessions[0]).Is(tableName(dialect, b).In(sessions[len(sessions)-1]))
}

// The first and the last statement stand in one place, or the names say where
// their tables stand.
func TestSessionsOf_OneTable(t *testing.T) {
	for _, test := range []struct{ name, dialect, schema, a, sql, b string }{
		{"no change", "postgres", "", "users", "SELECT 1; SELECT 2", "public.users"},
		{"the default schema of the connection", "postgres", "public", "users", "SELECT 1; SELECT 2", "public.users"},
		{"another schema of the connection", "postgres", "app", "users", "SELECT 1; SELECT 2", "app.users"},
		{"a schema of the connection in capitals", "postgres", "App", "users", "SELECT 1; SELECT 2", `"App".users`},
		{"the schema of a SQL Server account", "sqlserver", "App", "users", "SELECT 1; SELECT 2", "app.users"},
		{"a schema on an engine without a default one", "mysql", "app", "users", "SELECT 1; SELECT 2", "users"},
		{"a schema that is written", "postgres", "", "public.users", "SET search_path TO app; SELECT 1", "public.users"},
		{"one search path set twice", "postgres", "", "users", "SET search_path TO app; SELECT 1; SET search_path TO app", "users"},
		{"one schema set twice", "postgres", "", "users", "SET SCHEMA 'app'; SELECT 1; SET SCHEMA 'app'", "users"},
		{"one database used twice", "mysql", "", "users", "USE app; SELECT 1; USE app", "users"},
		{"one database used twice with quotes", "sqlserver", "", "dbo.users", "USE app;\nGO\nSELECT 1;\nGO\nUSE [App];", "dbo.users"},
		{"one Oracle schema set twice", "oracle", "", "users",
			"ALTER SESSION SET CURRENT_SCHEMA = app; SELECT 1 FROM dual; ALTER SESSION SET CURRENT_SCHEMA = app", "users"},
		{"a database that is written", "sqlserver", "", "app.dbo.users", "USE a;\nGO\nUSE b;", "app.dbo.users"},
		{"a database on an engine where it is the schema", "mysql", "", "app.users", "USE a; USE b", "app.users"},
		{"another setting by its function", "postgres", "", "public.users", "SELECT 1; SELECT set_config('app.tenant', '1', false)", "users"},
		{"another setting", "postgres", "", "public.users", "SELECT 1; RESET lock_timeout", "users"},
		{"another setting of a role", "postgres", "", "users", "SELECT 1; ALTER ROLE app SET lock_timeout = '1s'", "public.users"},
		{"the settings of an engine without a search path", "mysql", "", "users", "SELECT 1; SET ROLE admin", "users"},
		{"a block that sets another setting", "postgres", "", "public.users",
			"SELECT 1; DO $$ BEGIN PERFORM set_config('app.tenant', '1', true); END $$", "users"},
		{"a quoted block that sets another setting", "postgres", "", "public.users",
			"SELECT 1; DO 'BEGIN PERFORM set_config(''app.tenant'', ''1'', true); END'", "users"},
		{"a block that names the function in a string", "postgres", "", "public.users",
			"SELECT 1; DO $$ BEGIN RAISE NOTICE 'set_config is called'; END $$", "users"},
		{"a block that calls another function behind a quoted name", "postgres", "", "public.users",
			`SELECT 1; DO $$ BEGIN PERFORM "app"."set_configs"('search_path'); END $$`, "users"},
		{"a block that sets another setting behind a quoted name", "postgres", "", "public.users",
			`SELECT 1; DO $$ BEGIN PERFORM 1 AS "--", set_config('app.tenant', '1', true); END $$`, "users"},
		{"a new schema, both bare", "postgres", "", "users", "SELECT 1; CREATE SCHEMA app", "users"},
		{"a new schema on SQL Server", "sqlserver", "", "users", "SELECT 1;\nGO\nCREATE SCHEMA app;", "dbo.users"},
		{"a transaction that ends behind no change", "postgres", "", "public.users", "SELECT 1; COMMIT", "users"},
		{"a transaction that ends behind USE", "mysql", "", "users", "USE app; COMMIT", "users"},
		{"a database an EXEC selects for its own text", "sqlserver", "", "dbo.users", "SELECT 1;\nEXEC('USE arch; SELECT 1');\nSELECT 2;", "dbo.users"},
		{"a database an EXEC names for its text", "sqlserver", "", "dbo.users",
			"SELECT 1;\nEXEC arch.sys.sp_executesql N'SELECT 1';\nSELECT 2;", "dbo.users"},
		{"a server and a database that two EXECs name", "sqlserver", "", "dbo.users",
			"EXEC srv.app.sys.sp_executesql N'SELECT 1';\nEXEC srv.app..sp_executesql N'SELECT 2';", "dbo.users"},
		{"a database that a USE and an EXEC name", "sqlserver", "", "dbo.users",
			"USE arch;\nGO\nUSE app;\nGO\nEXEC [Arch].sys.sp_executesql N'SELECT 1';", "dbo.users"},
		{"a text in the text of an EXEC that names a database", "sqlserver", "", "dbo.users",
			"USE arch;\nGO\nUSE app;\nGO\nEXEC arch.sys.sp_executesql N'EXEC(''SELECT 1'')';", "dbo.users"},
		{"a database that the text of an EXEC names for a text of its own", "sqlserver", "", "dbo.users",
			"USE app;\nGO\nUSE x;\nGO\nEXEC arch.sys.sp_executesql N'EXEC app.sys.sp_executesql N''SELECT 1''';", "dbo.users"},
		{"a text behind the one of a named database", "sqlserver", "", "dbo.users",
			"EXEC('SELECT 1');\nEXEC arch.sys.sp_executesql N'SELECT 2';\nEXEC('SELECT 3');", "dbo.users"},
		{"a block that names the search path in a comment", "postgres", "", "public.users",
			"SELECT 1; DO $$ BEGIN /* not search_path */ PERFORM set_config('app.tenant', '1', true); -- set_config('search_path', '', true)\nEND $$", "users"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(oneTable(test.dialect, test.schema, test.a, test.sql, test.b), qt.IsTrue)
		})
	}
}

// A statement between the two names, or the connection, may have given the
// second one another table.
func TestSessionsOf_PerhapsAnotherTable(t *testing.T) {
	for _, test := range []struct{ name, dialect, schema, a, sql, b string }{
		{"another schema of the connection", "postgres", "app", "users", "SELECT 1; SELECT 2", "public.users"},
		{"another schema of a SQL Server account", "sqlserver", "app", "users", "SELECT 1; SELECT 2", "dbo.users"},
		{"a new search path", "postgres", "", "users", "SELECT 1; SET search_path TO app", "users"},
		{"a new search path and the old schema", "postgres", "", "public.users", "SELECT 1; SET search_path TO app", "users"},
		{"a search path of the session", "postgres", "", "users", "SELECT 1; SET SESSION search_path TO app", "users"},
		{"a search path of the transaction", "postgres", "", "users", "SELECT 1; SET LOCAL search_path TO app", "users"},
		{"a quoted search path", "postgres", "", "users", `SELECT 1; SET "search_path" TO app`, "users"},
		{"a schema of the transaction", "postgres", "", "users", "SELECT 1; SET LOCAL SCHEMA 'app'", "users"},
		{"a search path set and reset", "postgres", "", "users", "SET search_path TO app; RESET search_path", "users"},
		{"RESET ALL", "postgres", "", "users", "SET search_path TO app; RESET ALL", "users"},
		{"DISCARD ALL", "postgres", "", "users", "SET search_path TO app; DISCARD ALL", "users"},
		{"a search path that ends with the transaction", "postgres", "", "users", "SET LOCAL search_path TO app; COMMIT", "users"},
		{"a search path that is rolled back", "postgres", "", "users", "SET search_path TO app; ROLLBACK", "users"},
		{"a search path by its function", "postgres", "", "users", "SELECT 1; SELECT pg_catalog.set_config('search_path', 'app', false)", "users"},
		{"a search path of the role that changed", "postgres", "", "users",
			`SET search_path TO "$user"; SET ROLE app; SET search_path TO "$user"`, "users"},
		{"a database by the function of CockroachDB", "cockroachdb", "", "public.users",
			"SELECT 1; SELECT set_config('database', 'app', false)", "public.users"},
		{"a database a block of CockroachDB sets", "cockroachdb", "", "public.users",
			"SELECT 1; DO $$ BEGIN PERFORM set_config('database', 'app', false); END $$; SELECT 2", "public.users"},
		{"a search path by its quoted function", "postgres", "", "users",
			`SELECT 1; SELECT "pg_catalog"."set_config"('search_path', 'app', false)`, "users"},
		{"a search path whose name stands on two lines", "postgres", "", "users",
			"SELECT 1; SELECT set_config('search_'\n'path', 'app', false)", "users"},
		{"a role by its function", "postgres", "", "users", "SELECT 1; SELECT set_config('role', 'app', false)", "users"},
		{"a user by its function", "postgres", "", "users", "SELECT 1; SELECT set_config('session_authorization', 'app', false)", "users"},
		{"a setting that a column names", "postgres", "", "users", "SELECT 1; SELECT set_config(name, 'app', false) FROM s", "users"},
		{"a search path a block sets", "postgres", "", "users",
			"SELECT 1; DO $$ BEGIN PERFORM set_config('search_path', 'app', false); END $$; SELECT 2", "users"},
		{"a search path a quoted block sets", "postgres", "", "users",
			"SELECT 1; DO 'BEGIN PERFORM set_config(''search_path'', ''app'', false); END'; SELECT 2", "users"},
		{"a search path a block sets behind a string like a comment", "postgres", "", "users",
			"SELECT 1; DO $$ BEGIN RAISE NOTICE '--'; PERFORM set_config('role', 'app', false); END $$; SELECT 2", "users"},
		{"a search path a block sets by a quoted function", "postgres", "", "users",
			`SELECT 1; DO $$ BEGIN PERFORM "pg_catalog"."set_config"('search_path', 'app', false); END $$; SELECT 2`, "users"},
		{"a search path a block sets behind an escaped quote", "postgres", "", "users",
			`SELECT 1; DO $$ DECLARE x text; BEGIN x := E'\'--'; PERFORM set_config('search_path', 'app', false); END $$; SELECT 2`, "users"},
		{"a search path a block sets behind a name like a comment", "postgres", "", "users",
			`SELECT 1; DO $$ BEGIN PERFORM 1 AS "--", set_config('search_path', 'app', false); END $$; SELECT 2`, "users"},
		{"a search path a block sets behind a dollar quote like a comment", "postgres", "", "users",
			"SELECT 1; DO $a$ BEGIN PERFORM $q$ -- $q$, set_config('search_path', 'app', false); END $a$; SELECT 2", "users"},
		{"a search path a block sets behind a comment in a comment", "postgres", "", "users",
			"SELECT 1; DO $$ BEGIN /* a /* b */ -- */ PERFORM set_config('search_path', 'app', false);\nEND $$; SELECT 2", "users"},
		{"a search path a block sets behind a comment in the call", "postgres", "", "users",
			`SELECT 1; DO $$ BEGIN PERFORM 1 AS "a", set_config/**/('search_path', 'app', false); END $$; SELECT 2`, "users"},
		{"a database a block sets in front of a schema", "cockroachdb", "", "public.users",
			"SELECT 1; DO $$ BEGIN PERFORM set_config('database', 'app', false); END $$;" +
				" DO $$ BEGIN PERFORM set_config('search_path', 'app', false); END $$", "public.users"},
		{"a setting a variable of a block names", "postgres", "", "users",
			"SELECT 1; DO $$ BEGIN PERFORM set_config(setting, 'app', false); END $$; SELECT 2", "users"},
		{"another role", "postgres", "", "users", "SELECT 1; SET ROLE app", "users"},
		{"another user", "postgres", "", "users", "SELECT 1; SET SESSION AUTHORIZATION app", "users"},
		{"the role of the session again", "cockroachdb", "", "users", "SELECT 1; RESET ROLE", "users"},
		{"a new schema that the search path may name", "postgres", "", "users", "SELECT 1; CREATE SCHEMA app", "public.users"},
		{"a dropped schema that the search path may name", "yugabytedb", "", "users", "SELECT 1; DROP SCHEMA app", "public.users"},
		{"a schema with a name that the search path may hold", "postgres", "", "users", "SELECT 1; ALTER SCHEMA a RENAME TO app", "public.users"},
		{"a search path of the role", "postgres", "", "users", "SELECT 1; ALTER ROLE app SET search_path TO app", "public.users"},
		{"another database", "sqlserver", "", "dbo.users", "USE arch;\nGO\nUSE app;", "dbo.users"},
		{"another database behind the first statement", "sqlserver", "", "dbo.users", "SELECT 1;\nGO\nUSE app;", "dbo.users"},
		{"a bare name in another database", "sqlserver", "", "users", "USE app;\nGO\nSELECT 1;", "dbo.users"},
		{"another database of CockroachDB", "cockroachdb", "", "public.users", "SELECT 1; SET database = app", "public.users"},
		{"the first database of CockroachDB again", "cockroachdb", "", "public.users", "USE app; RESET ALL", "public.users"},
		{"another database where no engine is named", "", "", "dbo.users", "USE arch; USE app", "dbo.users"},
		{"another database of MySQL", "mysql", "", "users", "USE a; USE b", "users"},
		{"another container of Oracle", "oracle", "", "app.users", "SELECT 1 FROM dual; ALTER SESSION SET CONTAINER = pdb2", "app.users"},
		{"another user of SQL Server", "sqlserver", "", "users", "SELECT 1; EXECUTE AS USER = 'app'", "users"},
		{"the first user of SQL Server again", "sqlserver", "", "users", "EXECUTE AS USER = 'app'; REVERT", "users"},
		{"another schema of a SQL Server user", "sqlserver", "", "users", "SELECT 1; ALTER USER app WITH DEFAULT_SCHEMA = app", "dbo.users"},
		{"a database that an EXEC selected for its own text", "sqlserver", "", "dbo.users", "EXEC('USE arch; SELECT 1');\nEXEC('SELECT 2');", "dbo.users"},
		{"a database an EXEC names for its text", "sqlserver", "", "dbo.users", "SELECT 1;\nEXEC arch.sys.sp_executesql N'SELECT 2';", "dbo.users"},
		{"a database behind the one an EXEC names", "sqlserver", "", "dbo.users", "EXEC arch..sp_executesql N'SELECT 1';\nSELECT 2;", "dbo.users"},
		{"two databases that two EXECs name", "sqlserver", "", "dbo.users",
			"EXEC arch.sys.sp_executesql N'SELECT 1';\nEXEC app.sys.sp_executesql N'SELECT 2';", "dbo.users"},
		{"a server an EXEC names for its text", "sqlserver", "", "dbo.users", "SELECT 1;\nEXEC srv.app.sys.sp_executesql N'SELECT 2';", "dbo.users"},
		{"a server with no database", "sqlserver", "", "dbo.users", "SELECT 1;\nEXEC srv...sp_executesql N'SELECT 2';", "dbo.users"},
		{"one database of two servers", "sqlserver", "", "dbo.users",
			"EXEC arch.sys.sp_executesql N'SELECT 1';\nEXEC srv.app.sys.sp_executesql N'EXEC arch.sys.sp_executesql N''SELECT 2''';", "dbo.users"},
		{"a database behind a USE in the text of an EXEC that names one", "sqlserver", "", "dbo.users",
			"USE arch;\nGO\nEXEC arch.sys.sp_executesql N'USE app; EXEC(''SELECT 1'')';", "dbo.users"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(oneTable(test.dialect, test.schema, test.a, test.sql, test.b), qt.IsFalse)
		})
	}
}

// A statement whose words are known in part names no place, so the same words
// twice are two places.
func TestSessionsOf_APartlyReadStatement(t *testing.T) {
	c := qt.New(t)
	statements := written("postgres", "SET search_path TO _; SET search_path TO _")
	sessions := lintkit.SessionsOf("postgres", lintkit.Session{}, []lintkit.ObjectStatement{
		{Statement: &statements[0], Partial: true}, {Statement: &statements[1], Partial: true},
	})
	users := tableName("postgres", "users")

	c.Assert(users.In(sessions[0]).Is(users.In(sessions[1])), qt.IsFalse)
}

// A table in a session nothing names is the table of no schema.
func TestUnknownSession(t *testing.T) {
	c := qt.New(t)
	bare, full := tableName("postgres", "users"), tableName("postgres", "public.users")

	c.Check(bare.In(lintkit.UnknownSession()).Is(bare.In(lintkit.UnknownSession())), qt.IsTrue)
	c.Check(bare.In(lintkit.UnknownSession()).Is(full), qt.IsFalse)
	c.Check(lintkit.TableName{}.In(lintkit.UnknownSession()).IsZero(), qt.IsTrue)
}
