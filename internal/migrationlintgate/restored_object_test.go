package migrationlintgate_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/migration/safety"
)

// TestAnalyze_PassesADropTheFileMakesUpFor drops an object that stores nothing
// of its own and creates it again, or drops one the file created. Nothing from
// before the file is lost, so neither the gate nor the safety rating refuses it.
func TestAnalyze_PassesADropTheFileMakesUpFor(t *testing.T) {
	for _, test := range []struct{ name, dialect, sql string }{
		{"a view quoted on one side", "postgres", "DROP VIEW \"v\";\nCREATE VIEW V AS SELECT 1 AS a"},
		{"two views in one statement", "postgres", "DROP VIEW IF EXISTS v, w;\nCREATE VIEW w AS SELECT 1 AS a;\nCREATE VIEW v AS SELECT 1 AS a"},
		{"a view in brackets", "sqlserver", "DROP VIEW IF EXISTS dbo.v;\nCREATE VIEW [dbo].[V] AS SELECT 1 AS a"},
		{"a view replaced in place behind its drop", "postgres", "DROP VIEW v;\nCREATE OR REPLACE VIEW v AS SELECT 1 AS a"},
		{"a view in a DO block", "postgres", "DO $$ BEGIN DROP VIEW IF EXISTS v; CREATE VIEW v AS SELECT 1 AS a; END $$"},
		{"a view in a block of its own", "mariadb", "BEGIN NOT ATOMIC DROP VIEW v; CREATE VIEW v AS SELECT 1 AS a; END"},
		{"a view with one database on both sides", "mysql", "DROP VIEW app.v;\nCREATE VIEW app.v AS SELECT 1 AS a"},
		{"a view behind a new search path", "postgres", "SET search_path = audit;\nDROP VIEW v;\nCREATE VIEW v AS SELECT 1 AS a"},
		{"a synonym", "sqlserver", "DROP SYNONYM IF EXISTS [dbo].[sy];\nCREATE SYNONYM [dbo].[sy] FOR [dbo].[users]"},
		{"a public synonym", "oracle", "DROP PUBLIC SYNONYM sy;\nCREATE PUBLIC SYNONYM sy FOR app.users"},
		{"a function", "postgres", "DROP FUNCTION f(int);\nCREATE FUNCTION f(a integer) RETURNS int LANGUAGE sql AS $$ SELECT 1 $$"},
		{"a procedure", "mysql", "DROP PROCEDURE IF EXISTS p;\nCREATE PROCEDURE p() SELECT 1"},
		{"a procedure of another case", "mysql", "DROP PROCEDURE IF EXISTS Refresh;\nCREATE PROCEDURE refresh() SELECT 1"},
		{"a trigger", "postgres", "DROP TRIGGER t ON users;\nCREATE TRIGGER t AFTER INSERT ON users FOR EACH ROW EXECUTE FUNCTION f()"},
		{"a trigger of SQL Server", "sqlserver", "DROP TRIGGER dbo.t;\nCREATE TRIGGER dbo.t ON dbo.users AFTER INSERT AS SELECT 1"},
		{"an aggregate", "postgres", "DROP AGGREGATE total(int);\nCREATE AGGREGATE total(int) (SFUNC = int4pl, STYPE = int)"},
		{"a rule", "postgres", "DROP RULE r ON users;\nCREATE RULE r AS ON INSERT TO users DO ALSO SELECT 1"},
		{"a policy", "postgres", "DROP POLICY p ON users;\nCREATE POLICY p ON users USING (id > 0)"},
		{"a publication", "postgres", "DROP PUBLICATION pub;\nCREATE PUBLICATION pub FOR TABLE users"},
		{"an event", "mysql", "DROP EVENT e;\nCREATE EVENT e ON SCHEDULE EVERY 1 DAY DO SELECT 1"},
		{"an event trigger", "postgres", "DROP EVENT TRIGGER et;\nCREATE EVENT TRIGGER et ON ddl_command_end EXECUTE FUNCTION f()"},
		{"a text search configuration", "postgres", "DROP TEXT SEARCH CONFIGURATION c;\nCREATE TEXT SEARCH CONFIGURATION c (COPY = pg_catalog.simple)"},
		{"a type", "postgres", "DROP TYPE mood;\nCREATE TYPE mood AS ENUM ('sad')"},
		{"a domain", "postgres", "DROP DOMAIN IF EXISTS qty;\nCREATE DOMAIN qty AS bigint"},
		{"a dictionary", "clickhouse", "DROP DICTIONARY d;\nCREATE DICTIONARY d (id UInt64) PRIMARY KEY id SOURCE(NULL()) LAYOUT(FLAT()) LIFETIME(0)"},
		{"a materialized view that writes to a table", "clickhouse",
			"DROP VIEW IF EXISTS mv;\nCREATE MATERIALIZED VIEW mv TO tgt AS SELECT 1 AS id"},

		{"a view the file created", "postgres", "CREATE VIEW tmp_v AS SELECT 1 AS a;\nDROP VIEW tmp_v"},
		{"a materialized view the file created", "postgres", "CREATE MATERIALIZED VIEW mv AS SELECT 1 AS a;\nDROP MATERIALIZED VIEW mv"},
		{"a sequence the file created", "postgres", "CREATE SEQUENCE s;\nDROP SEQUENCE s"},
		{"a type the file created", "postgres", "CREATE TYPE mood AS ENUM ('sad');\nDROP TYPE mood"},
		{"a function the file created", "postgres", "CREATE FUNCTION pg_temp.f() RETURNS int LANGUAGE sql AS $$ SELECT 1 $$;\nDROP FUNCTION pg_temp.f()"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Check(gatePass(t, pendingDirectory(test.sql+";\n"), test.dialect), qt.HasLen, 0)
			c.Check(highestSeverity(c, test.dialect, test.sql), qt.Not(qt.Equals), safety.Destructive)
		})
	}
}

// TestAnalyze_PassesADropWithTheDefaultSchemaOnOneSide writes the schema of one
// object once. The gate knows the schema of its connection, here the default
// one. The safety rating reads a plan with no connection, where the bare name
// may be one of another schema.
func TestAnalyze_PassesADropWithTheDefaultSchemaOnOneSide(t *testing.T) {
	for _, test := range []struct{ name, dialect, sql string }{
		{"a view", "postgres", "DROP VIEW IF EXISTS public.v;\nCREATE VIEW v AS SELECT 1 AS a"},
		{"a view of SQL Server", "sqlserver", "DROP VIEW v;\nCREATE VIEW dbo.v AS SELECT 1 AS a"},
		{"a view of SQLite", "sqlite", "DROP VIEW main.v;\nCREATE VIEW v AS SELECT 1 AS a"},
		{"a trigger", "postgres", "DROP TRIGGER t ON users;\nCREATE TRIGGER t AFTER INSERT ON public.users FOR EACH ROW EXECUTE FUNCTION f()"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Check(gatePass(t, pendingDirectory(test.sql+";\n"), test.dialect), qt.HasLen, 0)
			c.Check(highestSeverity(c, test.dialect, test.sql), qt.Equals, safety.Destructive)
		})
	}
}

// TestAnalyze_RefusesADropTheFileDoesNotMakeUpFor is the control: the object
// holds something a new one starts without, or what the file creates is not the
// object it dropped.
func TestAnalyze_RefusesADropTheFileDoesNotMakeUpFor(t *testing.T) {
	for _, test := range []struct{ name, dialect, sql string }{
		{"a sequence starts again", "postgres", "DROP SEQUENCE s;\nCREATE SEQUENCE s"},
		{"a materialized view with rows of its own", "postgres", "DROP MATERIALIZED VIEW mv;\nCREATE MATERIALIZED VIEW mv AS SELECT 1 AS a"},
		{"a materialized view with rows of its own on ClickHouse", "clickhouse",
			"DROP VIEW mv;\nCREATE MATERIALIZED VIEW mv ENGINE = Memory AS SELECT 1 AS a"},
		{"a view that becomes a materialized view", "postgres", "DROP VIEW v;\nCREATE MATERIALIZED VIEW v AS SELECT 1 AS a"},
		{"a type and the columns of it", "postgres", "DROP TYPE mood CASCADE;\nCREATE TYPE mood AS ENUM ('sad')"},
		{"a type and the columns of it on Oracle", "oracle", "DROP TYPE mood FORCE;\nCREATE TYPE mood AS OBJECT (n NUMBER)"},
		{"the old values of a type", "postgres",
			"ALTER TYPE mood RENAME TO old_mood;\nCREATE TYPE mood AS ENUM ('sad');\nDROP TYPE old_mood"},
		{"a role", "postgres", "DROP ROLE app;\nCREATE ROLE app"},
		{"the second of two views", "postgres", "DROP VIEW v, w;\nCREATE VIEW v AS SELECT 1 AS a"},
		{"a view of another schema", "postgres", "DROP VIEW public.v;\nCREATE VIEW audit.v AS SELECT 1 AS a"},
		{"a view of another schema on one side", "postgres", "DROP VIEW v;\nCREATE VIEW audit.v AS SELECT 1 AS a"},
		{"a function of another schema", "postgres", "DROP FUNCTION q();\nCREATE FUNCTION s2.q() RETURNS int LANGUAGE sql AS $$ SELECT 1 $$"},
		{"a type beside one of another schema", "postgres", "CREATE TYPE s2.q AS ENUM ('sad');\nDROP TYPE q"},
		{"a view that may be of another database", "mysql", "DROP VIEW app.v;\nCREATE VIEW v AS SELECT 1 AS a"},
		{"a dictionary that may be of another database", "clickhouse",
			"DROP DICTIONARY d;\nCREATE DICTIONARY app.d (id UInt64) PRIMARY KEY id SOURCE(NULL()) LAYOUT(FLAT()) LIFETIME(0)"},
		{"a procedure of another schema", "sqlserver", "DROP PROCEDURE p;\nGO\nCREATE PROCEDURE archive.p AS SELECT 1"},
		{"a procedure of another database", "sqlserver",
			"USE app;\nDROP PROCEDURE dbo.p;\nUSE arch;\nEXEC('CREATE PROCEDURE dbo.p AS SELECT 1 AS a')"},
		{"a procedure of the database an EXEC selects for its own text", "sqlserver",
			"EXEC('USE arch; DROP PROCEDURE dbo.p');\nEXEC('CREATE PROCEDURE dbo.p AS SELECT 1 AS a')"},
		{"a procedure of the database an EXEC names", "sqlserver",
			"DROP PROCEDURE dbo.p;\nEXEC arch.sys.sp_executesql N'CREATE PROCEDURE dbo.p AS SELECT 1 AS a'"},
		{"a view behind a new search path", "postgres", "DROP VIEW v;\nSET search_path = audit;\nCREATE VIEW v AS SELECT 1 AS a"},
		{"a trigger of a table in another schema", "postgres",
			"DROP TRIGGER t ON users;\nCREATE TRIGGER t AFTER INSERT ON audit.users FOR EACH ROW EXECUTE FUNCTION f()"},
		{"a view of another case", "postgres", "DROP VIEW \"V\";\nCREATE VIEW v AS SELECT 1 AS a"},
		{"a view the session keeps", "postgres", "DROP VIEW public.v;\nCREATE TEMP VIEW v AS SELECT 1 AS a"},
		{"a view created before the drop in place", "postgres", "CREATE OR REPLACE VIEW v AS SELECT 1 AS a;\nDROP VIEW v"},
		{"a synonym a TRY block may fail to create again", "sqlserver",
			"BEGIN TRY DROP SYNONYM dbo.sy; CREATE SYNONYM dbo.sy FOR dbo.users; END TRY BEGIN CATCH SELECT 1; END CATCH"},
		{"a synonym a BREAK may keep from being created again", "sqlserver",
			"BEGIN WHILE 1 = 1 BEGIN DROP SYNONYM dbo.sy; IF 1 = 1 BREAK; CREATE SYNONYM dbo.sy FOR dbo.users; END; END"},
		{"a view a branch creates again", "sqlserver", "DROP VIEW dbo.v;\nIF 1 = 0 EXEC('CREATE VIEW dbo.v AS SELECT 1 AS a')"},
		{"a view dropped with CASCADE", "postgres", "DROP VIEW v CASCADE;\nCREATE VIEW v AS SELECT 1 AS a"},
		{"a new type dropped with CASCADE", "postgres",
			"CREATE TYPE mood AS ENUM ('sad');\nALTER TABLE users ALTER COLUMN m TYPE mood USING m::mood;\nDROP TYPE mood CASCADE"},
		{"one of two overloads", "postgres",
			"DROP FUNCTION f(int);\nDROP FUNCTION f(text);\nCREATE FUNCTION f(a integer) RETURNS int LANGUAGE sql AS $$ SELECT 1 $$"},
		{"a trigger of another table", "postgres",
			"DROP TRIGGER t ON users;\nCREATE TRIGGER t AFTER INSERT ON orders FOR EACH ROW EXECUTE FUNCTION f()"},
		{"a view whose CREATE is in a comment", "postgres", "DROP VIEW v;\n/* CREATE VIEW v AS SELECT 1 AS a */ SELECT 1"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Check(codesIn(gatePass(t, pendingDirectory(test.sql+";\n"), test.dialect)), qt.Contains, "destructive/drop-object")
			c.Check(highestSeverity(c, test.dialect, test.sql), qt.Equals, safety.Destructive)
		})
	}
}
