package migrationlintgate_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/builtintest"
	"ptah.run/migration/safety"
)

// highestSeverity is the most severe verdict the safety rating gives the
// statements of sql, which a row separates with `;` and a line break.
func highestSeverity(c *qt.C, dialect, sql string) safety.Severity {
	c.Helper()
	assessments, err := safety.AssessSQL(c.Context(), builtintest.Runtime(), dialect, strings.Split(sql, ";\n"))
	c.Assert(err, qt.IsNil)
	return safety.HighestAssessment(assessments)
}

// TestAnalyze_RefusesWhatTheSafetyRatingCallsDestructive runs every shape of
// statement that takes away data, an object or a protection through the apply
// gate and through the safety rating of the same text. The two give one answer:
// a plan rated destructive is not a migration `ptah migrations up` runs without
// a question.
func TestAnalyze_RefusesWhatTheSafetyRatingCallsDestructive(t *testing.T) {
	const (
		table     = "destructive/drop-table"
		column    = "destructive/drop-column"
		object    = "destructive/drop-object"
		rows      = "destructive/delete-rows"
		truncate  = "destructive/truncate-table"
		partition = "destructive/drop-partition"
		cleared   = "destructive/clear-column"
	)
	for _, test := range []struct{ name, dialect, sql, want string }{
		{"DROP TABLE", "postgres", "DROP TABLE users", table},
		{"DROP TABLE with a joined quoted name", "postgres", `DROP TABLE"users"`, table},
		{"DROP TABLE with a joined backtick", "mysql", "DROP TABLE`users`", table},
		{"DROP TABLES", "mysql", "DROP TABLES users, orders", table},
		{"CREATE OR REPLACE TABLE", "mariadb", "CREATE OR REPLACE TABLE users (id INT)", table},
		{"REPLACE TABLE", "clickhouse", "REPLACE TABLE users (id Int32) ENGINE = MergeTree ORDER BY id", table},
		{"DROP TABLE in the literal of an INSERT's EXEC", "sqlserver", "INSERT INTO dbo.log (v) EXEC ('DROP TABLE dbo.users; SELECT 1')", table},
		{"DROP TABLE after a CREATE TABLE an IF may skip", "sqlserver",
			"IF OBJECT_ID('dbo.users') IS NULL CREATE TABLE dbo.users (id INT);\nDROP TABLE dbo.users", table},
		{"DELETE after a CREATE TABLE a TRY may leave out", "sqlserver",
			"BEGIN TRY CREATE TABLE dbo.users (id INT); END TRY BEGIN CATCH SELECT 1; END CATCH;\nDELETE FROM dbo.users", rows},
		{"DROP VIEW before a CREATE VIEW an IF may skip", "sqlserver",
			"DROP VIEW dbo.v;\nIF 1 = 0 EXEC ('CREATE VIEW dbo.v AS SELECT 1 AS a')", object},
		{"DROP TABLE in the sp_executesql of an INSERT", "sqlserver", "INSERT INTO dbo.log (v) EXEC sp_executesql N'DROP TABLE dbo.users; SELECT 1'", table},
		{"DROP TABLE in the sp_executesql of a server", "sqlserver", "EXEC srv.app.sys.sp_executesql N'DROP TABLE dbo.users'", table},
		{"DROP TABLE in an sp_executesql with @statement", "sqlserver", "EXEC dbo.sp_executesql @statement = N'DROP TABLE dbo.users'", table},
		{"DROP TABLE in an sp_executesql behind dots with no EXEC", "sqlserver", "..sp_executesql N'DROP TABLE dbo.users'", table},
		{"DROP TABLE in an sp_executesql with no EXEC", "sqlserver", "sp_executesql N'DROP TABLE dbo.users'", table},
		{"DROP TABLE in an sp_executesql in double quotes", "sqlserver", `EXEC "sp_executesql" N'DROP TABLE dbo.users'`, table},
		{"DROP TABLE in a DO block", "postgres", "DO $$ BEGIN IF true THEN DROP TABLE users; END IF; END $$", table},
		{"DROP TABLE in the EXECUTE of a DO block", "cockroachdb", "DO $$ BEGIN EXECUTE 'DROP TABLE users'; END $$", table},
		{"DROP TABLE a DO block builds", "yugabytedb", "DO $$ BEGIN EXECUTE format('DROP TABLE %I', 'users'); END $$", table},
		{"TRUNCATE", "postgres", "TRUNCATE users", truncate},
		{"TRUNCATE with a joined quoted name", "postgres", `TRUNCATE"users"`, truncate},

		{"DROP COLUMN", "postgres", "ALTER TABLE users DROP COLUMN email", column},
		{"DROP COLUMN with a joined quoted name", "postgres", `ALTER TABLE users DROP COLUMN"email"`, column},
		{"DROP without COLUMN", "sqlite", "ALTER TABLE users DROP email", column},
		{"DROP of a column named period", "postgres", "ALTER TABLE users DROP period", column},
		{"DROP of a column named index with CASCADE", "postgres", "ALTER TABLE users DROP index CASCADE", column},
		{"Oracle's DROP list", "oracle", "ALTER TABLE users DROP (email, phone)", column},
		{"Oracle's SET UNUSED", "oracle", "ALTER TABLE users SET UNUSED (email)", column},
		{"Oracle's SET UNUSED COLUMN", "oracle", "ALTER TABLE users SET UNUSED COLUMN email", column},
		{"CLEAR COLUMN", "clickhouse", "ALTER TABLE events CLEAR COLUMN payload", cleared},
		{"CLEAR COLUMN in a partition", "clickhouse", "ALTER TABLE events CLEAR COLUMN payload IN PARTITION 202612", cleared},

		{"DROP PARTITION on MySQL", "mysql", "ALTER TABLE metrics DROP PARTITION p2024", partition},
		{"DROP PARTITION on MariaDB", "mariadb", "ALTER TABLE metrics DROP PARTITION IF EXISTS p2024", partition},
		{"TRUNCATE PARTITION on MySQL", "mysql", "ALTER TABLE metrics TRUNCATE PARTITION p2024", partition},
		{"TRUNCATE PARTITION on MariaDB", "mariadb", "ALTER TABLE metrics TRUNCATE PARTITION ALL", partition},
		{"DROP PARTITION on ClickHouse", "clickhouse", "ALTER TABLE events DROP PARTITION 202601", partition},
		{"DROP PART", "clickhouse", "ALTER TABLE events DROP PART 'all_1_1_0'", partition},
		{"DROP DETACHED PARTITION", "clickhouse", "ALTER TABLE events DROP DETACHED PARTITION 202601", partition},
		{"REPLACE PARTITION", "clickhouse", "ALTER TABLE events REPLACE PARTITION 202601 FROM staging", partition},
		{"DROP PARTITION on Oracle", "oracle", "ALTER TABLE metrics DROP PARTITION p2024", partition},
		{"TRUNCATE SUBPARTITION on Oracle", "oracle", "ALTER TABLE metrics TRUNCATE SUBPARTITION p2024_eu", partition},
		{"DROP SYSTEM VERSIONING", "mariadb", "ALTER TABLE prices DROP SYSTEM VERSIONING", "destructive/drop-system-versioning"},

		{"DELETE", "postgres", "DELETE FROM users", rows},
		{"DELETE with a condition true for every row", "mysql", "DELETE FROM users WHERE 1 = 1", rows},
		{"DELETE inside WITH", "postgres", "WITH gone AS (DELETE FROM users RETURNING *) SELECT count(*) FROM gone", rows},
		{"DELETE after WITH", "postgres", "WITH old AS (SELECT 1 WHERE false) DELETE FROM users", rows},
		{"a mutation that deletes", "clickhouse", "ALTER TABLE events DELETE WHERE 1", rows},
		{"MERGE with DELETE", "postgres", "MERGE INTO users u USING staging s ON u.id = s.id WHEN MATCHED THEN DELETE", rows},
		{"ALTER IGNORE TABLE with a new key", "mariadb", "ALTER IGNORE TABLE users ADD UNIQUE KEY uq (email)", rows},

		{"DROP DATABASE", "mysql", "DROP DATABASE archive", object},
		{"DROP SCHEMA", "postgres", `DROP SCHEMA"archive"CASCADE`, object},
		{"DROP OWNED", "postgres", "DROP OWNED BY reporting", object},
		{"DROP TYPE", "postgres", "DROP TYPE mood", object},
		{"DROP DOMAIN", "postgres", "DROP DOMAIN email CASCADE", object},
		{"DROP ATTRIBUTE", "postgres", "ALTER TYPE address DROP ATTRIBUTE zip CASCADE", object},
		{"DROP IDENTITY", "postgres", "ALTER TABLE users ALTER COLUMN id DROP IDENTITY", object},
		{"an enum value deleted from the catalog", "postgres", "DELETE FROM pg_enum WHERE enumlabel = 'sad'", "destructive/remove-enum-value"},
		{"REMOVE FILE", "sqlserver", "ALTER DATABASE app REMOVE FILE archive_1", object},
		{"DROP of a column named identity", "postgres", "ALTER TABLE users DROP identity", column},
		{"DROP EXTENSION", "postgres", "DROP EXTENSION hstore", object},
		{"DROP FUNCTION", "postgres", "DROP FUNCTION f()", object},
		{"DROP PROCEDURE", "mysql", "DROP PROCEDURE p", object},
		{"DROP PROC", "sqlserver", "DROP PROC dbo.p", object},
		{"DROP ROUTINE", "postgres", "DROP ROUTINE r()", object},
		{"DROP AGGREGATE", "postgres", "DROP AGGREGATE total(int)", object},
		{"DROP ROLE", "postgres", "DROP ROLE reporting", object},
		{"DROP USER", "mysql", "DROP USER reporting", object},
		{"DROP POLICY", "postgres", "DROP POLICY p ON users", object},
		{"DROP SEQUENCE", "postgres", "DROP SEQUENCE order_seq", object},
		{"DROP VIEW", "sqlite", "DROP VIEW active_users", object},
		{"DROP MATERIALIZED VIEW", "postgres", "DROP MATERIALIZED VIEW daily", object},
		{"DROP TRIGGER", "sqlite", "DROP TRIGGER audit", object},
		{"DROP FOREIGN TABLE", "postgres", "DROP FOREIGN TABLE remote_users", object},
		{"DROP SERVER", "postgres", "DROP SERVER remote CASCADE", object},
		{"DROP PACKAGE", "oracle", "DROP PACKAGE billing", object},
		{"DROP DICTIONARY", "clickhouse", "DROP DICTIONARY regions", object},
		{"DROP VIEW with CASCADE before its CREATE", "postgres",
			"DROP VIEW active_users CASCADE;\nCREATE VIEW active_users AS SELECT 1 AS id", object},

		{"DROP CONSTRAINT", "postgres", `ALTER TABLE users DROP CONSTRAINT"users_pkey"`, "integrity/drop-untyped-constraint"},
		{"DROP CONSTRAINT of a domain", "postgres", "ALTER DOMAIN email DROP CONSTRAINT email_check", "integrity/drop-untyped-constraint"},
		{"DROP NOT NULL", "postgres", "ALTER TABLE users ALTER COLUMN email DROP NOT NULL", "integrity/drop-not-null"},
		{"DROP NOT NULL of a domain", "postgres", "ALTER DOMAIN email DROP NOT NULL", "integrity/drop-not-null"},
		{"DISABLE ROW LEVEL SECURITY", "postgres", "ALTER TABLE users DISABLE ROW LEVEL SECURITY", "security/disable-row-level-security"},
		{"NO FORCE ROW LEVEL SECURITY", "postgres", "ALTER TABLE users NO FORCE ROW LEVEL SECURITY", "security/no-force-row-level-security"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Check(codesIn(gatePass(t, pendingDirectory(test.sql+";\n"), test.dialect)), qt.DeepEquals, []string{test.want})
			c.Check(highestSeverity(c, test.dialect, test.sql), qt.Equals, safety.Destructive)
		})
	}
}

// TestAnalyze_PassesWhatTheSafetyRatingDoesNot is the control of
// [TestAnalyze_RefusesWhatTheSafetyRatingCallsDestructive]: statements that hold
// the same words and take nothing away.
func TestAnalyze_PassesWhatTheSafetyRatingDoesNot(t *testing.T) {
	for _, test := range []struct{ name, dialect, sql string }{
		{"a drop in a comment", "postgres", "/* DROP TABLE users */ SELECT 1"},
		{"a drop in a line comment", "mysql", "SELECT 1 # DROP TABLE users"},
		{"a drop in a comment of an object", "postgres", "COMMENT ON TABLE users IS 'DROP COLUMN email'"},
		{"a drop in a default", "mysql", "ALTER TABLE users ALTER COLUMN note SET DEFAULT 'DROP COLUMN email'"},
		{"a drop in a quoted name", "postgres", `ALTER TABLE users ADD COLUMN "drop column email" text`},
		{"a drop in a dollar-quoted body", "postgres", "CREATE FUNCTION purge() RETURNS void LANGUAGE plpgsql AS $$ BEGIN DROP TABLE users; END $$"},
		{"a drop in a message of a DO block", "postgres", "DO $$ BEGIN /* DROP TABLE users; */ RAISE NOTICE 'DROP TABLE users'; END $$"},
		{"a built statement of a DO block", "postgres", "DO $$ BEGIN EXECUTE format('ALTER DATABASE %I SET search_path TO app', current_database()); END $$"},
		{"a drop in an atomic body", "postgres", "CREATE FUNCTION purge() RETURNS void LANGUAGE sql BEGIN ATOMIC DELETE FROM users; END"},
		{"a drop in a procedure", "mysql", "CREATE PROCEDURE purge() BEGIN ALTER TABLE users DROP COLUMN email; DELETE FROM users; END"},
		{"a drop in a trigger", "sqlite", "CREATE TRIGGER t AFTER DELETE ON users BEGIN DELETE FROM sessions; END"},
		{"DROP INDEX", "postgres", "DROP INDEX CONCURRENTLY idx"},
		{"DROP STATISTICS", "postgres", "DROP STATISTICS stx"},
		{"DROP WORKLOAD", "clickhouse", "DROP WORKLOAD nightly"},
		{"DROP RESOURCE GROUP", "mysql", "DROP RESOURCE GROUP batch"},
		{"a dropped index of a table", "mysql", "ALTER TABLE users DROP INDEX idx"},
		{"a dropped projection", "clickhouse", "ALTER TABLE events DROP PROJECTION by_day"},
		{"dropped column statistics", "clickhouse", "ALTER TABLE events DROP STATISTICS payload"},
		{"the space of unused columns", "oracle", "ALTER TABLE users DROP UNUSED COLUMNS"},
		{"partitioning removed", "mysql", "ALTER TABLE metrics REMOVE PARTITIONING"},
		{"a partition detached", "clickhouse", "ALTER TABLE events DETACH PARTITION 202601"},
		{"a partition added", "mysql", "ALTER TABLE metrics ADD PARTITION (PARTITION p2027 VALUES LESS THAN (2027))"},
		{"a temporary table", "mysql", "DROP TEMPORARY TABLE scratch"},
		{"a prepared statement", "mysql", "DROP PREPARE stmt"},
		{"a DELETE of named rows", "postgres", "DELETE FROM users WHERE id = 7"},
		{"a DELETE whose condition is no constant", "postgres", "DELETE FROM users WHERE disabled"},
		{"a mutation of named rows", "clickhouse", "ALTER TABLE events DELETE WHERE day < '2026-01-01'"},
		{"a MERGE that deletes nothing", "postgres", "MERGE INTO users u USING staging s ON u.id = s.id WHEN MATCHED THEN UPDATE SET email = s.email"},
		{"a new key without IGNORE", "mariadb", "ALTER TABLE users ADD UNIQUE KEY uq (email)"},
		{"IGNORE without a new key", "mariadb", "ALTER IGNORE TABLE users ADD COLUMN nick TEXT"},
		{"an identity mode changed", "postgres", "ALTER TABLE users ALTER COLUMN id SET GENERATED ALWAYS"},
		{"a file added", "sqlserver", "ALTER DATABASE app ADD FILE (NAME = archive_2, FILENAME = 'REMOVE FILE archive_1')"},
		{"a default dropped", "postgres", "ALTER TABLE users ALTER COLUMN email DROP DEFAULT"},
		{"a view replaced", "postgres", "DROP VIEW active_users;\nCREATE VIEW active_users AS SELECT 1 AS id"},
		{"CREATE OR REPLACE VIEW", "postgres", "CREATE OR REPLACE VIEW active_users AS SELECT 1 AS id"},
		{"an INSERT of the rows a literal selects", "sqlserver", "INSERT INTO dbo.log (v) EXEC ('SELECT 1')"},
		{"an INSERT of a value that spells an EXEC", "sqlserver", "INSERT INTO dbo.log (v) VALUES ('EXEC (''DROP TABLE dbo.users'')')"},
		{"an external table", "sqlserver", "DROP EXTERNAL TABLE dbo.remote_users"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Check(gatePass(t, pendingDirectory(test.sql+";\n"), test.dialect), qt.HasLen, 0)
			c.Check(highestSeverity(c, test.dialect, test.sql), qt.Not(qt.Equals), safety.Destructive)
		})
	}
}
