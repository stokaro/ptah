package migrationlintgate_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/migration/safety"
)

// TestAnalyze_RefusesWhatAStatementRunsBesideItsOwnWords puts a removal where
// the first words of a statement do not show it: behind an EXPLAIN that runs its
// statement, in a prepared or built text, in a common table expression, in a
// block outside a routine, in the parentheses of a clause. The gate and the
// safety rating give one answer.
func TestAnalyze_RefusesWhatAStatementRunsBesideItsOwnWords(t *testing.T) {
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
		{"EXPLAIN ANALYZE", "postgres", "EXPLAIN ANALYZE DELETE FROM users", rows},
		{"EXPLAIN with ANALYZE in its options", "postgres", "EXPLAIN (COSTS off, ANALYZE) DELETE FROM users", rows},
		{"EXPLAIN ANALYZE of a common table expression", "cockroachdb", "EXPLAIN ANALYZE WITH d AS (DELETE FROM users RETURNING *) SELECT * FROM d", rows},
		{"COPY of a DELETE", "postgres", "COPY (DELETE FROM users RETURNING *) TO '/dev/null'", rows},
		{"CREATE TABLE AS over a DELETE", "postgres", "CREATE TABLE a AS WITH d AS (DELETE FROM users RETURNING *) SELECT * FROM d", rows},
		{"INSERT over a DELETE", "postgres", "WITH d AS (DELETE FROM users RETURNING *) INSERT INTO archive SELECT * FROM d", rows},
		{"PREPARE AS", "postgres", "PREPARE p AS DELETE FROM users;\nEXECUTE p", rows},
		{"PREPARE with types", "postgres", "PREPARE p (int, text) AS DELETE FROM users;\nEXECUTE p(1, 'a')", rows},
		{"PREPARE FROM a literal", "mysql", "PREPARE x FROM 'DROP TABLE users';\nEXECUTE x", table},
		{"PREPARE FROM a double-quoted literal", "mariadb", `PREPARE x FROM "TRUNCATE users"`, truncate},
		{"EXECUTE IMMEDIATE", "mariadb", "EXECUTE IMMEDIATE 'DROP TABLE users'", table},
		{"EXECUTE IMMEDIATE of a double-quoted literal", "mariadb", `EXECUTE IMMEDIATE "DROP TABLE users"`, table},
		{"EXECUTE IMMEDIATE of a concatenation", "mariadb", "EXECUTE IMMEDIATE CONCAT('DROP TABLE ', @name)", table},
		{"SET STATEMENT", "mariadb", "SET STATEMENT max_statement_time=1 FOR DROP TABLE users", table},
		{"ANALYZE", "mariadb", "ANALYZE DELETE FROM users", rows},
		{"PARALLEL WITH", "clickhouse", "CREATE TABLE a (id Int8) ENGINE=Log PARALLEL WITH DROP TABLE users", table},
		{"EXEC of a concatenation of literals", "sqlserver", "EXEC('DROP ' + 'TABLE users')", table},
		{"EXEC as another user", "sqlserver", "EXEC('DROP TABLE users') AS USER = 'x'", table},
		{"a DELETE whose OUTPUT is selected", "sqlserver", "INSERT INTO archive SELECT id FROM (DELETE FROM users OUTPUT deleted.id) d", rows},

		{"BEGIN NOT ATOMIC", "mariadb", "BEGIN NOT ATOMIC SELECT 1; DROP TABLE users; END", table},
		{"IF outside a routine", "mariadb", "IF 1 = 1 THEN DROP TABLE users; END IF", table},
		{"a nested block outside a routine", "mariadb", "BEGIN NOT ATOMIC DECLARE i INT DEFAULT 0; WHILE i < 1 DO DELETE FROM users; SET i = i + 1; END WHILE; END", rows},
		{"EXECUTE IMMEDIATE in a block", "mariadb", "BEGIN NOT ATOMIC EXECUTE IMMEDIATE 'ALTER TABLE users DROP COLUMN email'; END", column},
		{"an anonymous block", "oracle", "BEGIN EXECUTE IMMEDIATE 'DROP TABLE users'; END;\n/", table},
		{"an anonymous block with declarations", "oracle", "DECLARE n NUMBER; BEGIN SELECT count(*) INTO n FROM users; DELETE FROM users; END;\n/", rows},
		{"an anonymous block that drops a sequence", "oracle", "BEGIN EXECUTE IMMEDIATE 'DROP SEQUENCE order_seq'; EXCEPTION WHEN OTHERS THEN NULL; END;\n/", object},
		{"a DO block with a compiler option", "postgres", "DO $$ #variable_conflict use_column\nBEGIN DROP TABLE users; END $$", table},
		{"a DO block with two compiler options", "postgres", "DO $$\n#print_strict_params on\n#variable_conflict error\nBEGIN DROP TABLE users; END $$", table},

		{"a DROP COLUMN in parentheses", "clickhouse", "ALTER TABLE events (DROP COLUMN email)", column},
		{"a DROP COLUMN in parentheses behind an ADD", "clickhouse", "ALTER TABLE events (ADD COLUMN x Int8), (DROP COLUMN email)", column},
		{"a DELETE in parentheses", "clickhouse", "ALTER TABLE events (DELETE WHERE 1)", rows},
		{"a DROP PARTITION in parentheses", "clickhouse", "ALTER TABLE events (DROP PARTITION 1)", partition},
		{"a CLEAR COLUMN in parentheses", "clickhouse", "ALTER TABLE events (CLEAR COLUMN payload)", cleared},

		{"a DELETE with a RETURNING behind a constant condition", "postgres", "DELETE FROM users WHERE true RETURNING id", rows},
		{"a constant condition in parentheses", "mysql", "DELETE FROM users WHERE (1 = 1)", rows},
		{"a constant condition before a LIMIT", "mysql", "DELETE FROM users WHERE 1 = 1 ORDER BY id LIMIT 10", rows},
		{"a DELETE of an alias", "mysql", "DELETE u FROM users u", rows},
		{"a DELETE with USING", "mysql", "DELETE FROM u USING users u", rows},
		{"a DELETE of an alias on SQL Server", "sqlserver", "DELETE TOP (100) PERCENT u OUTPUT deleted.id FROM dbo.users u", rows},
		{"a MERGE below a condition of its arm", "sqlserver",
			"MERGE dbo.users AS u USING dbo.staging AS s ON u.id = s.id WHEN NOT MATCHED BY SOURCE AND u.kind = 'x' THEN DELETE", rows},

		{"a table detached for good", "clickhouse", "DETACH TABLE users PERMANENTLY", table},
		{"a view detached for good", "clickhouse", "DETACH VIEW v PERMANENTLY", object},
		{"a table handed to another", "sqlserver", "ALTER TABLE dbo.users SWITCH TO dbo.archive", partition},
		{"a partition handed to another table", "sqlserver", "ALTER TABLE dbo.users SWITCH PARTITION 2 TO dbo.archive PARTITION 2", partition},
		{"a partition moved to another table", "clickhouse", "ALTER TABLE events MOVE PARTITION 1 TO TABLE archive", partition},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Check(codesIn(gatePass(t, pendingDirectory(test.sql+";\n"), test.dialect)), qt.DeepEquals, []string{test.want})
			c.Check(highestSeverity(c, test.dialect, test.sql), qt.Equals, safety.Destructive)
		})
	}
}

// TestAnalyze_PassesWhatAStatementOnlyMentions is the control of
// [TestAnalyze_RefusesWhatAStatementRunsBesideItsOwnWords]: the same words where
// the server runs no removal.
func TestAnalyze_PassesWhatAStatementOnlyMentions(t *testing.T) {
	for _, test := range []struct{ name, dialect, sql string }{
		{"EXPLAIN runs nothing", "postgres", "EXPLAIN DELETE FROM users"},
		{"EXPLAIN with ANALYZE switched off", "postgres", "EXPLAIN (ANALYZE false) DELETE FROM users"},
		{"EXPLAIN on MySQL", "mysql", "EXPLAIN DELETE FROM users"},
		{"COPY of a table with a column named delete", "postgres", `COPY users (id, "delete") TO '/dev/null'`},
		{"a prepared SELECT", "postgres", "PREPARE p AS SELECT 'DROP TABLE users'"},
		{"a prepared SELECT on MySQL", "mysql", "PREPARE x FROM 'SELECT ''DROP TABLE users'''"},
		{"a table read by SET STATEMENT", "mariadb", "SET STATEMENT max_statement_time=1 FOR SELECT 'DROP TABLE users'"},
		{"ANALYZE TABLE", "mariadb", "ANALYZE TABLE users"},
		{"a block that only reads", "mariadb", "BEGIN NOT ATOMIC SELECT 'DROP TABLE users'; END"},
		{"a procedure's body", "mariadb", "CREATE PROCEDURE p() BEGIN IF 1 = 1 THEN DROP TABLE users; END IF; END"},
		{"a call of a routine named drop_table", "oracle", "BEGIN drop_table('users'); END;\n/"},
		{"a procedure of a package", "oracle", "CREATE OR REPLACE PROCEDURE p AS BEGIN EXECUTE IMMEDIATE 'DROP TABLE users'; END;\n/"},
		{"PARALLEL WITH a CREATE", "clickhouse", "CREATE TABLE a (id Int8) ENGINE=Log PARALLEL WITH CREATE TABLE b (id Int8) ENGINE=Log"},
		{"an ADD in parentheses", "clickhouse", "ALTER TABLE events (ADD COLUMN `DROP COLUMN email` Int8)"},
		{"an INDEX dropped in parentheses", "clickhouse", "ALTER TABLE events (DROP INDEX by_day)"},
		{"a column named delete", "postgres", "MERGE INTO users u USING (SELECT 5 AS id) s ON u.id = s.id WHEN MATCHED THEN UPDATE SET delete = true"},
		{"a column named delete in an INSERT", "postgres", "INSERT INTO users (delete, id) VALUES (true, 1)"},
		{"a rule that deletes", "postgres", "CREATE RULE r AS ON DELETE TO v DO ALSO (DELETE FROM users; DELETE FROM logs)"},
		{"a table detached until the next start", "clickhouse", "DETACH TABLE users"},
		{"a full-text index", "sqlserver", "DROP FULLTEXT INDEX ON dbo.users"},
		{"a column named switch", "sqlserver", "ALTER TABLE dbo.users ADD switch INT"},
		{"a string of an EXEC", "sqlserver", "EXEC('PRINT ''DROP ' + 'TABLE users''')"},
		{"a CALL", "postgres", "CALL archive_users()"},
		{"a CALL on MySQL", "mysql", "CALL archive_users(1)"},
		{"an EXEC of a procedure", "sqlserver", "EXEC dbo.archive_users @id = 1"},
		{"an EXEC of a text that is not known", "sqlserver", "EXEC(@sql)"},
		{"a DO block of a text that is not known", "postgres", "DO $$ DECLARE s text := (SELECT q FROM jobs); BEGIN EXECUTE s; END $$"},
		{"a DO block that calls a function", "postgres", "DO $$ BEGIN PERFORM archive_users(); END $$"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Check(gatePass(t, pendingDirectory(test.sql+";\n"), test.dialect), qt.HasLen, 0)
			c.Check(highestSeverity(c, test.dialect, test.sql), qt.Not(qt.Equals), safety.Destructive)
		})
	}
}
