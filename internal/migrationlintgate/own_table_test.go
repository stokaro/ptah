package migrationlintgate_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
)

// TestAnalyze_PassesARemovalFromTheFilesOwnTable removes rows from a table the
// file created, or drops it: nothing the table holds was there before the file
// ran, whichever way the statement names it.
func TestAnalyze_PassesARemovalFromTheFilesOwnTable(t *testing.T) {
	for _, test := range []struct{ name, dialect, sql string }{
		{"DELETE", "postgres", "CREATE TABLE t (a int); DELETE FROM t;"},
		{"TRUNCATE", "postgres", "CREATE TABLE t (a int); TRUNCATE TABLE ONLY t;"},
		{"TRUNCATE of two", "postgres", "CREATE TABLE t (a int); CREATE TABLE s (a int); TRUNCATE t, s;"},
		{"DROP COLUMN", "postgres", "CREATE TABLE t (a int, b int); ALTER TABLE t DROP COLUMN b;"},
		{"DELETE through an alias", "postgres", "CREATE TABLE t (a int); DELETE FROM t x;"},
		{"DELETE through an alias with AS", "postgres", "CREATE TABLE t (a int); DELETE FROM ONLY t AS x;"},
		{"DELETE in a common table expression", "postgres",
			"CREATE TABLE t (a int); WITH d AS (DELETE FROM t RETURNING *) INSERT INTO z SELECT * FROM d;"},
		{"MERGE", "postgres", "CREATE TABLE t (a int); MERGE INTO t USING s ON t.a = s.a WHEN MATCHED THEN DELETE;"},
		{"DELETE of an alias on MySQL", "mysql", "CREATE TABLE t (a int); DELETE x FROM t x;"},
		{"DELETE with USING on MySQL", "mysql", "CREATE TABLE t (a int); DELETE FROM x USING t x;"},
		{"DELETE of an alias on SQL Server", "sqlserver", "CREATE TABLE t (a int); DELETE x FROM t x;"},
		{"DELETE through a common table expression on SQL Server", "sqlserver",
			"CREATE TABLE t (a int);\nGO\nWITH x AS (SELECT a FROM t) DELETE FROM x;"},
		{"a schema written on one side", "postgres", "CREATE TABLE public.t (a int); DELETE FROM t;"},
		{"another case", "postgres", "CREATE TABLE Totals (a int); DELETE FROM TOTALS;"},
		{"a table a SELECT makes", "sqlserver", "SELECT id INTO dbo.fresh FROM dbo.users; DELETE FROM dbo.fresh;"},
		{"a table a SELECT makes behind an INSERT", "postgres",
			"WITH x AS (INSERT INTO log VALUES (1) RETURNING a) SELECT a INTO fresh FROM x; DELETE FROM fresh;"},
		{"an unlogged table a SELECT makes", "postgres", "SELECT 1 AS a INTO UNLOGGED fresh; DELETE FROM public.fresh;"},
		{"a table a SELECT makes with a name like TEMP", "postgres", "SELECT 1 AS a INTO tempest; DELETE FROM public.tempest;"},
		{"a table a SELECT makes behind WITH", "postgres", "WITH x AS (SELECT 1 AS a) SELECT a INTO fresh FROM x; DELETE FROM fresh;"},
		{"a table of a DO block", "postgres", "DO $$ BEGIN CREATE TABLE t (a int); DELETE FROM t; DROP TABLE t; END $$;"},
		{"a table a DO block uses", "postgres", "CREATE TABLE t (a int); DO $$ BEGIN DELETE FROM t; END $$; DROP TABLE t;"},
		{"a table behind a label with no jump to it", "sqlserver", "BEGIN again: CREATE TABLE t (a int); DROP TABLE t; IF 1 = 0 GOTO again; END;"},
		{"a renamed table", "postgres", "CREATE TABLE t (a int); ALTER TABLE t RENAME TO s; DELETE FROM s;"},
		{"a renamed table on SQL Server", "sqlserver", "CREATE TABLE dbo.t (a int); EXEC sp_rename 'dbo.t', 's'; DELETE FROM dbo.s;"},
		{"a table of another schema", "postgres", "CREATE TABLE t (a int); ALTER TABLE t SET SCHEMA archive; DELETE FROM archive.t;"},
		{"a table renamed with AS", "mysql", "CREATE TABLE t (a int); ALTER TABLE t RENAME AS s; DELETE FROM s;"},
		{"a table renamed with no TO", "mysql", "CREATE TABLE t (a int); ALTER TABLE t RENAME s; DELETE FROM s;"},
		{"a table renamed by RENAME TABLE", "mysql", "CREATE TABLE t (a int); RENAME TABLE t TO s; DELETE FROM s;"},
		{"a table renamed by RENAME", "oracle", "CREATE TABLE t (a NUMBER); RENAME t TO s; DELETE FROM s;"},
		{"a renamed table by its schema", "postgres", "CREATE TABLE t (a int); ALTER TABLE t RENAME TO s; DELETE FROM public.s;"},
		{"a table with a new column", "mysql", "CREATE TABLE t (a int); ALTER TABLE t ADD b int; DELETE FROM t;"},
		{"a table moved out of the schema it was made in", "postgres",
			"CREATE TABLE public.t (a int); ALTER TABLE public.t SET SCHEMA archive; DELETE FROM archive.t;"},
		{"a renamed column", "postgres", "CREATE TABLE t (a int); ALTER TABLE t RENAME a TO b; DELETE FROM t;"},
		{"a renamed index", "mysql", "CREATE TABLE t (a int, KEY i (a)); ALTER TABLE t RENAME INDEX i TO t; DELETE FROM t;"},
		{"a table renamed as an object on SQL Server", "sqlserver",
			"CREATE TABLE dbo.t (a int); EXEC sp_rename N'dbo.t', N's', N'OBJECT'; DELETE FROM dbo.s;"},
		{"a column renamed by sp_rename", "sqlserver", "CREATE TABLE dbo.t (a int); EXEC sp_rename 'dbo.t.a', 'b', 'COLUMN'; DELETE FROM dbo.t;"},
		{"a table with the name of a renamed column", "sqlserver",
			"CREATE TABLE t (a int); CREATE TABLE a (b int); EXEC sp_rename 't.a', 'c', 'COLUMN'; DELETE FROM a;"},
		{"a table behind the call of another procedure", "sqlserver", "CREATE TABLE dbo.t (a int); EXEC sys.sp_updatestats; DELETE FROM dbo.t;"},
		{"a table transferred to another schema", "sqlserver",
			"CREATE TABLE dbo.t (a int);\nGO\nALTER SCHEMA archive TRANSFER dbo.t;\nGO\nDELETE FROM archive.t;"},
		{"a table transferred with its class", "sqlserver",
			"CREATE TABLE dbo.t (a int);\nGO\nALTER SCHEMA archive TRANSFER OBJECT::dbo.t;\nGO\nDELETE FROM archive.t;"},
		{"a renamed table of another schema with the same name", "postgres",
			"CREATE TABLE public.t (a int); ALTER TABLE archive.t RENAME TO s; DELETE FROM public.t;"},
		{"a schema with another owner", "postgres", "CREATE TABLE t (a int); ALTER SCHEMA public OWNER TO joe; DELETE FROM t;"},
		{"a schema written behind a new search path", "postgres", "CREATE TABLE public.t (a int); SET search_path = archive; DELETE FROM public.t;"},
		{"another setting of the session", "postgres", "CREATE TABLE t (a int); SET lock_timeout = '1s'; DELETE FROM t;"},
		{"another setting of an Oracle session", "oracle",
			"CREATE TABLE t (a NUMBER); ALTER SESSION SET NLS_DATE_FORMAT = 'YYYY'; DELETE FROM t;"},
		{"an own partition attached", "postgres",
			"CREATE TABLE t (a int) PARTITION BY LIST (a); CREATE TABLE p (a int); ALTER TABLE t ATTACH PARTITION p FOR VALUES IN (1); DELETE FROM t;"},
		{"a statement a block builds", "postgres",
			"CREATE TABLE t (a int); DO $$ BEGIN EXECUTE format('ANALYZE %I', n); END $$; DELETE FROM t;"},
		{"a table dropped twice", "mysql", "CREATE TABLE t (a int); DROP TABLE t; DROP TABLE IF EXISTS t;"},
		{"a table created again", "mysql", "CREATE TABLE t (a int); DROP TABLE t; CREATE TABLE t (b int); DROP TABLE t;"},

		{"a table variable", "sqlserver", "DECLARE @t TABLE(a int); INSERT INTO @t VALUES (1); DELETE FROM @t;"},
		{"a table variable through an alias", "sqlserver", "DECLARE @t TABLE(a int); DELETE x FROM @t x;"},
		{"a local temporary table", "sqlserver", "SELECT id INTO #t FROM users; DELETE FROM #t; DROP TABLE #t;"},
		{"a local temporary table in tempdb", "sqlserver", "SELECT id INTO #t FROM users; DROP TABLE tempdb..#t;"},
		{"a global temporary table", "sqlserver", "CREATE TABLE ##t (a int); TRUNCATE TABLE ##t;"},
		{"a temporary table", "postgres", "CREATE TEMP TABLE t (a int); DELETE FROM t; TRUNCATE t; DROP TABLE t;"},
		{"a temporary table a SELECT makes", "postgres", "SELECT 1 AS a INTO TEMPORARY TABLE t; DELETE FROM t; DROP TABLE t;"},
		{"a temporary table by its schema", "postgres", "CREATE TEMP TABLE t (a int); DROP TABLE pg_temp.t;"},
		{"a temporary table no statement creates", "sqlserver", "DROP TABLE #t;"},
		{"a temporary table that ends with the transaction", "postgres", "CREATE TEMP TABLE users (a int) ON COMMIT DROP; DELETE FROM users;"},
		{"a temporary table with no transaction", "postgres", "-- +ptah no_transaction\nCREATE TEMP TABLE users (a int); DELETE FROM users;"},
		{"a temporary table behind a new search path", "postgres", "CREATE TEMP TABLE t (a int); SET search_path = archive; DELETE FROM t;"},
		{"a temporary table of a database on MySQL", "mysql", "CREATE TEMPORARY TABLE app.t (a int); DELETE FROM app.t;"},
		{"a temporary table behind the drop of an index with its name", "postgres",
			"CREATE TEMP TABLE users (a int); DROP INDEX users; DELETE FROM users;"},
		{"a temporary table on MySQL", "mysql", "CREATE TEMPORARY TABLE t (a int); DELETE FROM t; DROP TABLE t;"},
		{"a temporary table on SQLite", "sqlite", "CREATE TEMP TABLE t (a int); DELETE FROM t; DROP TABLE temp.t;"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(gatePass(t, pendingDirectory(test.sql), test.dialect), qt.HasLen, 0)
		})
	}
}

// TestAnalyze_RefusesARemovalUnderTheNameOfTheFilesOwnTable is the control: the
// name the file gave to a table of its own means another table where the removal
// runs, or may do so.
func TestAnalyze_RefusesARemovalUnderTheNameOfTheFilesOwnTable(t *testing.T) {
	const (
		table    = "destructive/drop-table"
		rows     = "destructive/delete-rows"
		truncate = "destructive/truncate-table"
	)
	for _, test := range []struct{ name, dialect, sql, want string }{
		{"names moved in a circle", "mysql", "CREATE TABLE n (id int); RENAME TABLE users TO o, n TO users, o TO n; DROP TABLE n;", table},
		{"names moved in a circle one by one", "mariadb",
			"CREATE TABLE n (id int); ALTER TABLE users RENAME TO o; ALTER TABLE n RENAME TO users; ALTER TABLE o RENAME TO n; DELETE FROM n;", rows},
		{"names swapped on ClickHouse", "clickhouse",
			"CREATE TABLE n (id Int8) ENGINE=Log; EXCHANGE TABLES users AND n; ALTER TABLE n DELETE WHERE 1;", rows},
		{"names swapped by sp_rename", "sqlserver",
			"CREATE TABLE dbo.n (id int); EXEC sp_rename 'dbo.n', 'm'; EXEC sp_rename 'dbo.users', 'n'; DROP TABLE dbo.n;", table},
		{"a table of the schema beside a temporary one", "postgres",
			"CREATE TEMP TABLE users (a int); DROP TABLE public.users; DELETE FROM users;", table},
		{"a table of the schema beside a renamed temporary one", "postgres",
			"CREATE TEMP TABLE t (a int); ALTER TABLE t RENAME TO users; DELETE FROM public.users;", rows},
		{"a table of the schema behind a temporary one dropped by its schema", "postgres",
			"CREATE TEMP TABLE users (a int); DROP TABLE pg_temp.users; DELETE FROM users;", rows},
		{"a table of the schema behind a temporary one each statement ends", "postgres",
			"-- +ptah no_transaction\nCREATE TEMP TABLE users (a int) ON COMMIT DROP; DELETE FROM users;", rows},
		{"a table a WITH query inserts into", "postgres",
			"WITH x AS (SELECT 1 AS a) INSERT INTO users SELECT a FROM x; DELETE FROM users;", rows},
		{"a table a part of a WITH query inserts into", "postgres",
			"WITH x AS (INSERT INTO log VALUES (1) RETURNING a) SELECT a INTO fresh FROM x; DELETE FROM log;", rows},
		{"a table a rebuild replaced", "sqlite",
			"CREATE TABLE new_users (id INTEGER); INSERT INTO new_users SELECT id FROM users; DROP TABLE users; " +
				"ALTER TABLE new_users RENAME TO users; DELETE FROM users;", rows},
		{"a table a transfer brings", "sqlserver",
			"CREATE TABLE dbo.n (id int);\nGO\nALTER SCHEMA s TRANSFER dbo.n;\nGO\nALTER SCHEMA dbo TRANSFER old.n;\nGO\nDELETE FROM dbo.n;", rows},
		{"a table a change of schema brings", "postgres",
			"CREATE TABLE public.t (a int); ALTER TABLE public.t SET SCHEMA archive; ALTER TABLE old.t SET SCHEMA public; DELETE FROM public.t;", rows},
		{"a rename whose new name a variable holds", "sqlserver",
			"CREATE TABLE dbo.t (a int); DROP TABLE dbo.t; EXEC sp_rename 'dbo.users', @new, 'OBJECT'; DELETE FROM dbo.t;", rows},
		{"a rename whose names a variable holds", "sqlserver",
			"CREATE TABLE dbo.t (a int); EXEC sp_rename @old, 't'; DELETE FROM dbo.t;", rows},
		{"a rename whose name a block builds", "postgres",
			"CREATE TABLE t (a int); DO $$ BEGIN EXECUTE format('ALTER TABLE %I RENAME TO t', n); END $$; DELETE FROM t;", rows},
		{"a table of a schema the block builds", "postgres",
			"DO $$ BEGIN EXECUTE format('CREATE TABLE %I.users (a int)', s); END $$; DELETE FROM users;", rows},
		{"a removal from a schema the block builds", "postgres",
			"CREATE TABLE t (a int); DO $$ BEGIN EXECUTE format('DELETE FROM %I.t', s); END $$;", rows},
		{"a renamed database", "clickhouse",
			"CREATE TABLE a.n (id Int8) ENGINE=Log; RENAME DATABASE a TO c, b TO a; ALTER TABLE a.n DELETE WHERE 1;", rows},
		{"a table of the schema beside a temporary one a SELECT makes", "postgres",
			"SELECT 1 AS a INTO TEMP users; DELETE FROM public.users;", rows},
		{"a table of the schema behind a dropped temporary one", "postgres",
			"CREATE TEMP TABLE users (a int); DROP TABLE users; DROP TABLE users;", table},
		{"a table of the schema behind a dropped temporary one on MySQL", "mysql",
			"CREATE TEMPORARY TABLE users (a int); DROP TEMPORARY TABLE users; DELETE FROM users;", rows},
		{"a table of another schema", "postgres", "CREATE TABLE archive.t (a int); DELETE FROM public.t;", rows},
		{"a quoted name of another case", "postgres", `CREATE TABLE Totals (a int); DELETE FROM "Totals";`, rows},
		{"another search path", "postgres", "CREATE TABLE t (a int); SET search_path = archive; DELETE FROM t;", rows},
		{"another schema of the session", "postgres", "CREATE TABLE t (a int); SET SCHEMA 'archive'; DELETE FROM t;", rows},
		{"another schema of an Oracle session", "oracle",
			"CREATE TABLE t (a NUMBER); ALTER SESSION SET CURRENT_SCHEMA = archive; DELETE FROM t;", rows},
		{"another search path by its function", "postgres",
			"CREATE TABLE t (a int); SELECT set_config('search_path', 'archive', false); DELETE FROM t;", rows},
		{"another database", "mysql", "CREATE TABLE t (a int); USE archive; TRUNCATE t;", truncate},
		{"a schema that took the name of another", "postgres",
			"CREATE TABLE s.t (a int); ALTER SCHEMA s RENAME TO r; ALTER SCHEMA q RENAME TO s; DELETE FROM s.t;", rows},
		{"a table the engine may have found", "postgres", "CREATE TABLE IF NOT EXISTS t (a int); DELETE FROM t;", rows},
		{"a partition of old rows attached", "postgres",
			"CREATE TABLE t (a int) PARTITION BY LIST (a); ALTER TABLE t ATTACH PARTITION users FOR VALUES IN (1); DELETE FROM t;", rows},
		{"a partition exchanged with an old table", "mysql",
			"CREATE TABLE t (a int) PARTITION BY HASH (a); ALTER TABLE t EXCHANGE PARTITION p0 WITH TABLE users;", "destructive/drop-partition"},
		{"a default partition of old rows attached", "postgres",
			"CREATE TABLE t (a int) PARTITION BY LIST (a); ALTER TABLE t ATTACH PARTITION users DEFAULT; DELETE FROM t;", rows},
		{"a table a statement replaced", "mariadb", "CREATE OR REPLACE TABLE users (a int); DELETE FROM users;", table},
		{"TRUNCATE that cascades", "postgres", "CREATE TABLE t (a int); TRUNCATE t CASCADE;", truncate},
		{"TRUNCATE of an old table behind an own one", "postgres", "CREATE TABLE t (a int); TRUNCATE t, users;", truncate},
		{"DELETE of two tables", "mysql", "CREATE TABLE t (a int); DELETE t, u FROM t JOIN users u;", rows},
		{"the alias of an old table spelled as an own one", "mysql", "CREATE TABLE t (a int); DELETE t FROM users t;", rows},
		{"MERGE into an old table from an own one", "postgres",
			"CREATE TABLE t (a int); MERGE INTO users USING t ON t.a = users.id WHEN MATCHED THEN DELETE;", rows},
		{"DELETE USING an own table", "postgres", "CREATE TABLE t (a int); DELETE FROM users USING t;", rows},
		{"a table a handler may leave out", "postgres",
			"DO $$ BEGIN CREATE TABLE users (a int); EXCEPTION WHEN duplicate_table THEN NULL; END $$; DELETE FROM users;", rows},
		{"a table a RETURN of another block may leave out", "sqlserver",
			"BEGIN IF OBJECT_ID('users') IS NOT NULL RETURN; CREATE TABLE users (a int); END; BEGIN IF 1 = 0 RETURN; DROP TABLE users; END;", table},
		{"a table a GOTO may leave out", "sqlserver",
			"BEGIN IF OBJECT_ID('users') IS NOT NULL GOTO wipe; CREATE TABLE users (a int); wipe: DROP TABLE users; END;", table},
		{"a table a GOTO of PL/SQL may leave out", "oracle",
			"BEGIN IF n = 1 THEN GOTO wipe; END IF; EXECUTE IMMEDIATE 'CREATE TABLE users (a int)'; <<wipe>> DELETE FROM users; END;\n/", rows},
		{"a variable a block selects into", "postgres",
			"DO $$ DECLARE users int; BEGIN SELECT 1 INTO users; DELETE FROM users; END $$;", rows},
		{"a table whose name the block builds", "postgres",
			"DO $$ BEGIN EXECUTE format('CREATE TABLE %I (a int)', n); END $$; DELETE FROM users;", rows},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(codesIn(gatePass(t, pendingDirectory(test.sql), test.dialect)), qt.DeepEquals, []string{test.want})
		})
	}
}
