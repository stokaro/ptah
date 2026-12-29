package txcontrol_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/txcontrol"
)

func TestControls_HappyPath(t *testing.T) {
	tests := []struct {
		name      string
		statement string
		dialect   string
	}{
		{name: "PostgreSQL begin", statement: "BEGIN", dialect: "postgres"},
		{name: "PostgreSQL begin transaction", statement: "BEGIN TRANSACTION ISOLATION LEVEL SERIALIZABLE", dialect: "postgres"},
		{name: "PostgreSQL start transaction", statement: "START TRANSACTION", dialect: "postgres"},
		{name: "PostgreSQL commit", statement: "COMMIT", dialect: "postgres"},
		{name: "PostgreSQL rollback", statement: "ROLLBACK", dialect: "postgres"},
		{name: "PostgreSQL abort", statement: "ABORT", dialect: "postgres"},
		{name: "PostgreSQL end", statement: "END", dialect: "postgres"},
		{name: "PostgreSQL savepoint", statement: "SAVEPOINT ptah_save", dialect: "postgres"},
		{name: "PostgreSQL release savepoint", statement: "RELEASE SAVEPOINT ptah_save", dialect: "postgres"},
		{name: "PostgreSQL rollback to savepoint", statement: "ROLLBACK TO SAVEPOINT ptah_save", dialect: "postgres"},
		{name: "Postgres session characteristics", statement: "SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY", dialect: "postgres"},
		{name: "MySQL global transaction", statement: "SET GLOBAL TRANSACTION READ ONLY", dialect: "mysql"},
		{name: "MySQL session transaction", statement: "SET SESSION TRANSACTION READ ONLY", dialect: "mysql"},
		{name: "MySQL assignment list", statement: "SET @foo=1, @@SESSION.autocommit:=0", dialect: "mysql"},
		{name: "PostgreSQL set transaction", statement: "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE", dialect: "postgres"},
		{name: "PostgreSQL prepare transaction", statement: "PREPARE TRANSACTION 'ptah_tx'", dialect: "postgres"},
		{name: "lowercase after a comment", statement: "-- open\n  begin", dialect: "postgres"},
		{name: "SQLite begin", statement: "BEGIN", dialect: "sqlite"},
		{name: "SQLite begin immediate", statement: "BEGIN IMMEDIATE TRANSACTION", dialect: "sqlite"},
		{name: "SQLite commit", statement: "COMMIT", dialect: "sqlite"},
		{name: "SQLite end", statement: "END TRANSACTION", dialect: "sqlite"},
		{name: "MySQL start transaction", statement: "START TRANSACTION", dialect: "mysql"},
		{name: "MySQL begin", statement: "BEGIN", dialect: "mysql"},
		{name: "MySQL commit and chain", statement: "COMMIT AND CHAIN", dialect: "mysql"},
		{name: "MySQL rollback and chain", statement: "ROLLBACK AND CHAIN", dialect: "mysql"},
		{name: "MySQL commit and no chain release", statement: "COMMIT AND NO CHAIN RELEASE", dialect: "mysql"},
		{name: "MySQL savepoint", statement: "SAVEPOINT ptah_save", dialect: "mysql"},
		{name: "MySQL release savepoint", statement: "RELEASE SAVEPOINT ptah_save", dialect: "mysql"},
		{name: "MySQL rollback to savepoint", statement: "ROLLBACK TO SAVEPOINT ptah_save", dialect: "mysql"},
		{name: "MySQL scoped assignment", statement: "SET SESSION autocommit = 1", dialect: "mysql"},
		{name: "MySQL guarded mode", statement: "/*!40101 SET AUTOCOMMIT=0 */", dialect: "mysql"},
		{name: "MySQL guarded start", statement: "/*!40101 START TRANSACTION */", dialect: "mysql"},
		{name: "MariaDB guarded mode", statement: "/*M! SET @@session.`autocommit`=0 */", dialect: "mariadb"},
		{name: "MySQL quoted mode", statement: "SET `AutoCommit`=0", dialect: "mysql"},
		{name: "MySQL quoted system variable", statement: "SET @@`autocommit`=0", dialect: "mysql"},
		{name: "MySQL autocommit zero", statement: "SET autocommit = 0", dialect: "mysql"},
		{name: "MySQL XA start", statement: "XA START 'ptah_tx'", dialect: "mysql"},
		{name: "MariaDB session autocommit", statement: "SET @@session.autocommit = 1", dialect: "mariadb"},
		{name: "MariaDB begin", statement: "BEGIN", dialect: "mariadb"},
		{name: "MariaDB rollback and chain", statement: "ROLLBACK AND CHAIN", dialect: "mariadb"},
		{name: "SQL Server begin tran", statement: "BEGIN TRAN", dialect: "sqlserver"},
		{name: "SQL Server begin transaction", statement: "BEGIN TRANSACTION", dialect: "sqlserver"},
		{name: "SQL Server begin distributed", statement: "BEGIN DISTRIBUTED TRANSACTION", dialect: "sqlserver"},
		{name: "SQL Server save transaction", statement: "SAVE TRANSACTION ptah_save", dialect: "sqlserver"},
		{name: "SQL Server commit", statement: "COMMIT TRAN", dialect: "sqlserver"},
		{name: "SQL Server implicit transactions", statement: "SET IMPLICIT_TRANSACTIONS ON", dialect: "sqlserver"},
		{name: "SQL Server last option", statement: "SET NOCOUNT, IMPLICIT_TRANSACTIONS ON;", dialect: "sqlserver"},
		{name: "SQL Server middle option", statement: "SET NOCOUNT, /* session */ implicit_transactions, ANSI_NULLS OFF", dialect: "sqlserver"},
		{name: "SQL Server options in a block", statement: "BEGIN SET NOCOUNT, IMPLICIT_TRANSACTIONS ON; END", dialect: "sqlserver"},
		{name: "SQL Server commit inside a block", statement: "BEGIN\n  INSERT INTO dbo.log VALUES (N'before-commit');\n  COMMIT;\nEND", dialect: "sqlserver"},
		{name: "SQL Server commit an EXEC of a literal runs", statement: "EXEC(N'COMMIT')", dialect: "sqlserver"},
		{name: "SQL Server rollback sp_executesql runs", statement: "EXEC sp_executesql N'ROLLBACK'", dialect: "sqlserver"},
		{name: "SQL Server commit an EXEC runs inside a block", statement: "BEGIN INSERT INTO t VALUES (1); EXECUTE ('COMMIT TRANSACTION'); END", dialect: "sqlserver"},
		{name: "SQL Server commit the reader cannot read", statement: "COMMIT (", dialect: "sqlserver"},
		{name: "SQL Server rollback in a CATCH block", statement: "BEGIN TRY\n  INSERT INTO dbo.log VALUES (1);\nEND TRY\nBEGIN CATCH\n  ROLLBACK;\nEND CATCH", dialect: "sqlserver"},
		{name: "SQL Server commit an IF runs", statement: "IF @@TRANCOUNT > 0 COMMIT", dialect: "sqlserver"},
		{name: "SQL Server commit in the block of an IF", statement: "IF 1 = 1 BEGIN INSERT INTO dbo.log VALUES (1); COMMIT; END", dialect: "sqlserver"},
		{name: "SQL Server transaction a TRY block opens and commits", statement: "BEGIN TRY BEGIN TRAN; INSERT INTO dbo.log VALUES (1); COMMIT; END TRY BEGIN CATCH SELECT 1; END CATCH", dialect: "sqlserver"},
		{name: "SQL Server save transaction in a WHILE", statement: "WHILE 1 = 0 SAVE TRANSACTION s", dialect: "sqlserver"},
		{name: "SQL Server implicit transactions after another statement", statement: "SELECT 1 SET IMPLICIT_TRANSACTIONS ON", dialect: "sqlserver"},
		{name: "Oracle commit", statement: "COMMIT", dialect: "oracle"},
		{name: "Oracle commit inside an anonymous block", statement: "BEGIN\n  INSERT INTO t VALUES (1);\n  COMMIT;\nEND;", dialect: "oracle"},
		{name: "Oracle commit inside a labeled block", statement: `<<a>> <<"b">> DECLARE n NUMBER := 1; BEGIN INSERT INTO t VALUES (n); COMMIT; END "b";`, dialect: "oracle"},
		{name: "Oracle rollback in an exception handler", statement: "DECLARE n NUMBER; BEGIN n := 1; EXCEPTION WHEN OTHERS THEN ROLLBACK; END;", dialect: "oracledb"},
		{name: "Oracle savepoint after a label", statement: "BEGIN <<l>> SAVEPOINT s; END;", dialect: "oracle"},
		{name: "Oracle commit inside a labeled block", statement: "<<main>>\nBEGIN\n  INSERT INTO t VALUES (1);\n  COMMIT;\nEND main;", dialect: "oracle"},
		{name: "Oracle commit inside a labeled block with declarations", statement: "<<a>> <<\"B\">> DECLARE n NUMBER; BEGIN n := 1; COMMIT; END;", dialect: "oracle"},
		{name: "Oracle set transaction in a block", statement: "BEGIN SET TRANSACTION READ ONLY; END;", dialect: "oracle"},
		{name: "Oracle commit an EXECUTE IMMEDIATE runs", statement: "BEGIN EXECUTE IMMEDIATE 'COMMIT'; END;", dialect: "oracle"},
		{name: "Oracle commit a q-quoted literal holds", statement: "BEGIN EXECUTE IMMEDIATE q'[COMMIT]'; END;", dialect: "oracle"},
		{name: "Oracle commit in a block a literal holds", statement: "BEGIN EXECUTE IMMEDIATE 'BEGIN COMMIT; END;'; END;", dialect: "oracle"},
		{name: "Oracle commit through DBMS_TRANSACTION", statement: "BEGIN\n  INSERT INTO t VALUES (1);\n  DBMS_TRANSACTION.COMMIT;\nEND;", dialect: "oracle"},
		{name: "Oracle savepoint rollback through SYS.DBMS_TRANSACTION", statement: "BEGIN sys.dbms_transaction.rollback_savepoint('s'); END;", dialect: "oracle"},
		{name: "Oracle quoted DBMS_TRANSACTION in an exception handler", statement: "DECLARE n NUMBER; BEGIN n := 1; EXCEPTION WHEN OTHERS THEN \"DBMS_TRANSACTION\".\"ROLLBACK\"; END;", dialect: "oracle"},
		{name: "Oracle read only through DBMS_TRANSACTION after IF", statement: "BEGIN IF 1 = 1 THEN DBMS_TRANSACTION.READ_ONLY; END IF; END;", dialect: "oracle"},
		{name: "Oracle DBMS_TRANSACTION in a block a literal holds", statement: "BEGIN EXECUTE IMMEDIATE 'BEGIN DBMS_TRANSACTION.ROLLBACK; END;'; END;", dialect: "oracle"},
		{name: "Oracle CALL of DBMS_TRANSACTION", statement: "CALL DBMS_TRANSACTION.COMMIT()", dialect: "oracle"},
		{name: "Oracle commit literals joined with || spell", statement: "BEGIN EXECUTE IMMEDIATE 'COM' || 'MIT'; END;", dialect: "oracle"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(txcontrol.Controls(test.statement, test.dialect), qt.IsTrue)
		})
	}
}

func TestControls_FailurePath(t *testing.T) {
	tests := []struct {
		name      string
		statement string
		dialect   string
	}{
		{name: "empty", statement: "", dialect: "postgres"},
		{name: "comment only", statement: "-- BEGIN", dialect: "sqlite"},
		{name: "create table", statement: "CREATE TABLE users (id BIGINT)", dialect: "postgres"},
		{name: "insert naming the word", statement: "INSERT INTO t VALUES ('BEGIN')", dialect: "sqlite"},
		{name: "table named begin", statement: "SELECT * FROM begin", dialect: "sqlite"},
		{name: "PostgreSQL search path", statement: "SET search_path = app, public", dialect: "postgres"},
		{name: "PostgreSQL schema in a list", statement: "SET search_path = app, implicit_transactions", dialect: "postgres"},
		{name: "SQL Server other options", statement: "SET NOCOUNT, ANSI_NULLS ON;", dialect: "sqlserver"},
		{name: "SQL Server expression", statement: "SET @n = (SELECT COALESCE(a, implicit_transactions) FROM cfg)", dialect: "sqlserver"},
		{name: "PostgreSQL do block", statement: "DO $$ BEGIN NULL; END $$", dialect: "postgres"},
		{name: "MySQL set names", statement: "SET NAMES utf8mb4", dialect: "mysql"},
		{name: "MySQL dump header", statement: "/*!40101 SET NAMES utf8mb4 */", dialect: "mysql"},
		{name: "Postgres transaction schema", statement: "SET search_path = transaction", dialect: "postgres"},
		{name: "MySQL transaction table", statement: "SET @m=(SELECT MAX(id) FROM transaction)", dialect: "mysql"},
		{name: "MySQL transaction variable", statement: "SET @transaction=5", dialect: "mysql"},
		{name: "MySQL autocommit variable", statement: "SET @autocommit=5", dialect: "mysql"},
		{name: "MySQL autocommit comparison", statement: "SET @m = (SELECT autocommit=1 FROM cfg)", dialect: "mysql"},
		{name: "MySQL comparison after comma", statement: "SET @m = IF(1, autocommit=1, FALSE)", dialect: "mysql"},
		{name: "MySQL autocommit read", statement: "SET @m=@@autocommit", dialect: "mysql"},
		{name: "MySQL quoted text", statement: "SET @msg = '`autocommit`'", dialect: "mysql"},
		{name: "MySQL ignores MariaDB comments", statement: "/*M! SET AUTOCOMMIT=0 */", dialect: "mysql"},
		{name: "PostgreSQL autocommit is not a switch", statement: "SET autocommit = 0", dialect: "postgres"},
		{name: "SQL Server begin try", statement: "BEGIN TRY", dialect: "sqlserver"},
		{name: "SQL Server end try", statement: "END TRY", dialect: "sqlserver"},
		{name: "SQL Server end of a block", statement: "END", dialect: "sqlserver"},
		{name: "SQL Server block begin", statement: "BEGIN", dialect: "sqlserver"},
		{name: "SQL Server procedure body", statement: "CREATE PROCEDURE p AS BEGIN SELECT 1; END", dialect: "sqlserver"},
		{name: "SQL Server procedure body that commits", statement: "CREATE PROCEDURE p AS BEGIN INSERT INTO t VALUES (1); COMMIT; END", dialect: "sqlserver"},
		{name: "SQL Server block that controls nothing", statement: "BEGIN TRY INSERT INTO t VALUES (1); END TRY BEGIN CATCH SELECT ERROR_MESSAGE(); END CATCH", dialect: "sqlserver"},
		{name: "SQL Server IF that tests the transaction count", statement: "IF @@TRANCOUNT > 0 SELECT 1", dialect: "sqlserver"},
		{name: "SQL Server commit in a string", statement: "BEGIN INSERT INTO t VALUES (N'COMMIT'); END", dialect: "sqlserver"},
		{name: "SQL Server commit in an EXEC of a variable, which is not read", statement: "DECLARE @s nvarchar(20) = N'COMMIT'; EXEC(@s)", dialect: "sqlserver"},
		{name: "SQL Server commit in a procedure EXEC names", statement: "EXEC dbo.commit_work", dialect: "sqlserver"},
		{name: "Oracle anonymous block", statement: "BEGIN\n  INSERT INTO t VALUES (1);\nEND;", dialect: "oracle"},
		{name: "Oracle labeled block", statement: "<<a>> BEGIN INSERT INTO t VALUES (1); END a;", dialect: "oracle"},
		{name: "Oracle anonymous block with a declaration section", statement: "DECLARE n NUMBER := 1; BEGIN INSERT INTO t VALUES (n); END;", dialect: "oracle"},
		{name: "Oracle labeled block that controls nothing", statement: "<<main>>\nBEGIN\n  UPDATE t SET n = 1;\n  UPDATE t SET n = 2;\nEND main;", dialect: "oracle"},
		{name: "Oracle column named commit in a block", statement: "BEGIN UPDATE t SET commit = 1; END;", dialect: "oracle"},
		{name: "Oracle commit in a string a block inserts", statement: "BEGIN INSERT INTO t VALUES ('COMMIT'); END;", dialect: "oracle"},
		{name: "Oracle procedure body that commits", statement: "CREATE PROCEDURE p AS BEGIN COMMIT; END;", dialect: "oracle"},
		{name: "Oracle block a literal holds that controls nothing", statement: "BEGIN EXECUTE IMMEDIATE 'BEGIN NULL; END;'; END;", dialect: "oracle"},
		{name: "Oracle statistics gathered in a block a literal holds", statement: "BEGIN\n  EXECUTE IMMEDIATE 'BEGIN DBMS_STATS.GATHER_TABLE_STATS(USER, ''T''); END;';\nEND;", dialect: "oracle"},
		{name: "Oracle commit in a q-quoted literal a block inserts", statement: "BEGIN INSERT INTO t VALUES (q'[it's; COMMIT]'); END;", dialect: "oracle"},
		{name: "Oracle CALL of another package", statement: "CALL DBMS_STATS.GATHER_TABLE_STATS(USER, 'T')", dialect: "oracle"},
		{name: "Oracle procedure body that calls DBMS_TRANSACTION", statement: "CREATE PROCEDURE p AS BEGIN DBMS_TRANSACTION.COMMIT; END;", dialect: "oracle"},
		{name: "Oracle table named after the package", statement: "BEGIN INSERT INTO app.dbms_transaction VALUES (1); END;", dialect: "oracle"},
		{name: "Oracle DBMS_TRANSACTION in a string a block inserts", statement: "BEGIN INSERT INTO t VALUES ('DBMS_TRANSACTION.COMMIT'); END;", dialect: "oracle"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(txcontrol.Controls(test.statement, test.dialect), qt.IsFalse)
		})
	}
}

// A compound statement MariaDB runs outside a routine controls transaction
// state when a statement in it does.
func TestControls_CompoundStatement_HappyPath(t *testing.T) {
	for _, statement := range []string{
		"BEGIN NOT ATOMIC INSERT INTO a VALUES (1); COMMIT; END",
		"BEGIN NOT ATOMIC START TRANSACTION; END",
		"BEGIN NOT ATOMIC SET autocommit = 0; END",
		"IF 1 THEN ROLLBACK; END IF",
		"IF 1 THEN SELECT 1; ELSE SET SESSION TRANSACTION READ ONLY; END IF",
		"WHILE 1 DO COMMIT; END WHILE",
		"REPEAT SAVEPOINT s; UNTIL 1 END REPEAT",
		"BEGIN",
		"BEGIN WORK",
	} {
		t.Run(statement, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(txcontrol.Controls(statement, "mariadb"), qt.IsTrue)
		})
	}
}

// The BEGIN and the END of a compound statement are a block's, and a word of a
// statement in it is not one of its first words. MySQL runs no compound
// statement outside a routine, so a BEGIN there opens a transaction whatever
// follows it.
func TestControls_CompoundStatement_FailurePath(t *testing.T) {
	for _, statement := range []string{
		"BEGIN NOT ATOMIC DROP TABLE a; END",
		"BEGIN NOT ATOMIC BEGIN NOT ATOMIC SELECT 1; END; SET autocommits = 'autocommit'; END",
		"IF 1 THEN SELECT rollback FROM a; END IF",
		"FOR i IN 1..2 DO INSERT INTO a VALUES ('COMMIT'); END FOR",
	} {
		t.Run(statement, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(txcontrol.Controls(statement, "mariadb"), qt.IsFalse)
		})
	}
	c := qt.New(t)
	c.Assert(txcontrol.Controls("BEGIN NOT ATOMIC DROP TABLE a; END", "mysql"), qt.IsTrue)
}

// TestUnreadDynamicSQL_HappyPath names the construct through which an Oracle
// anonymous block runs SQL text that is computed when the block runs, so
// whether it commits cannot be read from the migration.
func TestUnreadDynamicSQL_HappyPath(t *testing.T) {
	tests := []struct {
		name      string
		statement string
		want      string
	}{
		{name: "a word cut by a variable", statement: "DECLARE s VARCHAR2(9) := 'MIT'; BEGIN EXECUTE IMMEDIATE 'COM' || s; END;",
			want: "EXECUTE IMMEDIATE of a computed string"},
		{name: "a transaction control word before a variable", statement: "DECLARE s VARCHAR2(9) := 'WORK'; BEGIN EXECUTE IMMEDIATE 'COMMIT ' || s; END;",
			want: "EXECUTE IMMEDIATE of a computed string"},
		{name: "a block before a variable", statement: "DECLARE s VARCHAR2(9) := 'COMMIT;'; BEGIN EXECUTE IMMEDIATE 'BEGIN ' || s || ' END;'; END;",
			want: "EXECUTE IMMEDIATE of a computed string"},
		{name: "a SET before a variable", statement: "DECLARE s VARCHAR2(20) := 'TRANSACTION READ ONLY'; BEGIN EXECUTE IMMEDIATE 'SET ' || s; END;",
			want: "EXECUTE IMMEDIATE of a computed string"},
		{name: "a variable in a labeled block", statement: "<<main>> DECLARE s VARCHAR2(10) := 'COMMIT'; BEGIN EXECUTE IMMEDIATE s; END main;",
			want: "EXECUTE IMMEDIATE of a computed string"},
		{name: "a variable first", statement: "DECLARE s VARCHAR2(9) := 'COMMIT'; BEGIN EXECUTE IMMEDIATE s || ' WORK'; END;",
			want: "EXECUTE IMMEDIATE of a computed string"},
		{name: "a variable", statement: "DECLARE s VARCHAR2(10) := 'COMMIT'; BEGIN EXECUTE IMMEDIATE s; END;",
			want: "EXECUTE IMMEDIATE of a computed string"},
		{name: "a literal passed through a function", statement: "BEGIN EXECUTE IMMEDIATE UPPER('commit'); END;",
			want: "EXECUTE IMMEDIATE of a computed string"},
		{name: "a parenthesized literal", statement: "BEGIN EXECUTE IMMEDIATE ('COMMIT'); END;",
			want: "EXECUTE IMMEDIATE of a computed string"},
		{name: "a computed string inside a literal a block runs",
			statement: "BEGIN EXECUTE IMMEDIATE 'DECLARE s VARCHAR2(9) := ''COMMIT''; BEGIN EXECUTE IMMEDIATE s; END;'; END;",
			want:      "EXECUTE IMMEDIATE of a computed string"},
		{name: "DBMS_SQL parse", statement: "DECLARE c INTEGER; BEGIN c := DBMS_SQL.OPEN_CURSOR; DBMS_SQL.PARSE(c, 'COMMIT', DBMS_SQL.NATIVE); END;",
			want: "DBMS_SQL"},
		{name: "DBMS_SQL under SYS in quotes", statement: "BEGIN \"SYS\".\"DBMS_SQL\".PARSE(1, 'COMMIT', 1); END;",
			want: "DBMS_SQL"},
		{name: "a CALL of DBMS_SQL", statement: "CALL sys.dbms_sql.close_cursor(1)", want: "DBMS_SQL"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(txcontrol.UnreadDynamicSQL(test.statement, "oracle"), qt.Equals, test.want)
		})
	}
}

// TestUnreadDynamicSQL_FailurePath names nothing where the block's SQL is
// read whole: an EXECUTE IMMEDIATE of one literal, with the clauses that bind
// values or receive results, a stored routine's body, which is not run, and
// any statement of a dialect whose bodies are not PL/SQL.
func TestUnreadDynamicSQL_FailurePath(t *testing.T) {
	tests := []struct {
		name      string
		statement string
		dialect   string
	}{
		{name: "a literal", statement: "BEGIN EXECUTE IMMEDIATE 'CREATE TABLE t (id NUMBER)'; END;", dialect: "oracle"},
		{name: "a literal with USING", statement: "BEGIN EXECUTE IMMEDIATE 'INSERT INTO t VALUES (:1)' USING 1; END;", dialect: "oracle"},
		{name: "a literal with INTO", statement: "DECLARE n NUMBER; BEGIN EXECUTE IMMEDIATE 'SELECT 1 FROM dual' INTO n; END;", dialect: "oracle"},
		{name: "a q-quoted literal", statement: "BEGIN EXECUTE IMMEDIATE q'[INSERT INTO t VALUES ('it''s')]'; END;", dialect: "oracle"},
		{name: "literals joined, read as the statement they spell", statement: "BEGIN EXECUTE IMMEDIATE 'COM' || 'MIT'; END;", dialect: "oracle"},
		{name: "an ALTER TABLE that takes a name from a variable",
			statement: "DECLARE n VARCHAR2(128); BEGIN SELECT 'SYS_C1' INTO n FROM dual; EXECUTE IMMEDIATE 'ALTER TABLE T1 DROP CONSTRAINT \"' || n || '\"'; END;", dialect: "oracle"},
		{name: "a DROP that takes a name from a variable", statement: "DECLARE n VARCHAR2(9) := 'T'; BEGIN EXECUTE IMMEDIATE 'DROP ' || 'TABLE ' || n; END;", dialect: "oracle"},
		{name: "a literal that holds a block of literals", statement: "BEGIN EXECUTE IMMEDIATE 'BEGIN EXECUTE IMMEDIATE ''SELECT 1 FROM dual''; END;'; END;", dialect: "oracle"},
		{name: "a procedure body", statement: "CREATE PROCEDURE p AS BEGIN EXECUTE IMMEDIATE 'COM' || 'MIT'; DBMS_SQL.CLOSE_CURSOR(1); END;", dialect: "oracle"},
		{name: "a package named in a string", statement: "BEGIN INSERT INTO t VALUES ('DBMS_SQL.PARSE'); END;", dialect: "oracle"},
		{name: "a table named after the package", statement: "BEGIN INSERT INTO app.dbms_sql_log VALUES (1); END;", dialect: "oracle"},
		{name: "a PostgreSQL DO block", statement: "DO $$ BEGIN EXECUTE 'COM' || 'MIT'; END $$", dialect: "postgres"},
		{name: "a SQL Server EXEC of a variable", statement: "DECLARE @s nvarchar(20) = N'COMMIT'; EXEC(@s)", dialect: "sqlserver"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(txcontrol.UnreadDynamicSQL(test.statement, test.dialect), qt.Equals, "")
		})
	}
}
