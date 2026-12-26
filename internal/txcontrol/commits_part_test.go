package txcontrol_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/txcontrol"
)

func TestCommitsPart(t *testing.T) {
	tests := []struct {
		name      string
		dialect   string
		statement string
		want      bool
	}{
		{name: "a PostgreSQL insert", dialect: "postgres", statement: "INSERT INTO t VALUES (1)", want: false},
		{name: "a PostgreSQL call", dialect: "postgres", statement: "CALL load_rows()", want: true},
		{name: "a CockroachDB call", dialect: "cockroachdb", statement: "CALL load_rows()", want: true},
		{name: "a PostgreSQL DO that commits", dialect: "postgres", statement: "DO $$ BEGIN INSERT INTO t VALUES (1); COMMIT; RAISE 'x'; END $$", want: true},
		{name: "a PostgreSQL DO that calls", dialect: "postgres", statement: "DO $$ BEGIN CALL load_rows(); END $$", want: true},
		{name: "a PostgreSQL DO that runs whole", dialect: "postgres", statement: "DO $$ BEGIN INSERT INTO t VALUES (1); RAISE 'x'; END $$", want: false},
		{name: "a MySQL call", dialect: "mysql", statement: "CALL load_rows()", want: true},
		{name: "a MySQL insert", dialect: "mysql", statement: "INSERT INTO t VALUES (1)", want: false},
		{name: "a MariaDB call", dialect: "mariadb", statement: "/* seed */ call load_rows()", want: true},
		{name: "a SQL Server call", dialect: "sqlserver", statement: "EXEC load_rows", want: true},
		{name: "a SQL Server insert", dialect: "sqlserver", statement: "INSERT INTO t VALUES (1)", want: false},
		{name: "a SQL Server block of two writes", dialect: "sqlserver", statement: "BEGIN INSERT INTO dbo.log VALUES (N'a'); INSERT INTO dbo.missing VALUES (1); END", want: true},
		{name: "two SQL Server writes with no semicolon between them", dialect: "sqlserver", statement: "INSERT INTO dbo.log VALUES (N'a') INSERT INTO dbo.missing VALUES (1)", want: true},
		{name: "a SQL Server block that is not closed", dialect: "sqlserver", statement: "BEGIN INSERT INTO dbo.log VALUES (N'a');", want: true},
		{name: "a SQL Server block with one write after a variable", dialect: "sqlserver", statement: "BEGIN DECLARE @m nvarchar(10) = N'a'; INSERT INTO dbo.log VALUES (@m); END", want: false},
		{name: "an Oracle call", dialect: "oracle", statement: "CALL load_rows()", want: true},
		{name: "an Oracle block that writes rows", dialect: "oracle", statement: "BEGIN INSERT INTO t VALUES (1); INSERT INTO missing VALUES (1); END;", want: false},
		{name: "an Oracle block that creates a table", dialect: "oracle", statement: "BEGIN INSERT INTO t VALUES (1); EXECUTE IMMEDIATE 'CREATE TABLE u (id NUMBER)'; END;", want: true},
		{name: "an Oracle block that writes rows through a literal", dialect: "oracle", statement: "BEGIN EXECUTE IMMEDIATE 'INSERT INTO t VALUES (1)'; END;", want: false},
		{name: "an Oracle block that sets the session", dialect: "oracle", statement: "BEGIN EXECUTE IMMEDIATE 'ALTER SESSION SET NLS_TERRITORY = ''FRANCE'''; END;", want: false},
		{name: "an Oracle block that alters a table by a computed name", dialect: "oracle", statement: "BEGIN EXECUTE IMMEDIATE 'ALTER TABLE t DROP CONSTRAINT ' || n; END;", want: false},
		{name: "an Oracle block in a literal that drops a table", dialect: "oracle", statement: "BEGIN EXECUTE IMMEDIATE 'BEGIN EXECUTE IMMEDIATE ''DROP TABLE u''; END;'; END;", want: false},
		{name: "an Oracle block that runs unread SQL", dialect: "oracle", statement: "BEGIN EXECUTE IMMEDIATE s; END;", want: true},
		{name: "an Oracle table", dialect: "oracle", statement: "CREATE TABLE t (id NUMBER)", want: false},
		{name: "a ClickHouse insert", dialect: "clickhouse", statement: "INSERT INTO t VALUES (1)", want: true},
		{name: "a ClickHouse table that a query fills", dialect: "clickhouse", statement: "CREATE TABLE t ENGINE = Memory AS SELECT 1", want: true},
		{name: "a ClickHouse table", dialect: "clickhouse", statement: "CREATE TABLE t (a Int32) ENGINE = Memory", want: false},
		{name: "a SQLite insert", dialect: "sqlite", statement: "INSERT INTO t VALUES (1)", want: false},
		{name: "a SQLite insert that keeps the rows before a conflict", dialect: "sqlite", statement: "INSERT OR FAIL INTO t VALUES (1), (2)", want: true},
		{name: "a SQLite insert of a query that keeps them", dialect: "sqlite", statement: "INSERT OR FAIL INTO t SELECT a FROM s", want: true},
		{name: "a SQLite insert of a query with a VALUES list in it", dialect: "sqlite", statement: "INSERT OR FAIL INTO t SELECT a FROM s UNION ALL VALUES (1)", want: true},
		{name: "a SQLite insert of one row with OR FAIL", dialect: "sqlite", statement: "INSERT OR FAIL INTO t (a) VALUES (abs(1))", want: false},
		{name: "a SQLite update that keeps the rows before a conflict", dialect: "sqlite", statement: "WITH x AS (SELECT 1) UPDATE OR FAIL t SET a = 1", want: true},
		{name: "a SQLite update that takes the statement back", dialect: "sqlite", statement: "UPDATE OR ABORT t SET a = 1", want: false},
		{name: "a SQLite insert into a table named fail", dialect: "sqlite", statement: "INSERT INTO fail VALUES (1), (2)", want: false},
		{name: "a CockroachDB DO that calls", dialect: "cockroachdb", statement: "DO $$ BEGIN CALL load_rows(); END $$", want: false},
		{name: "a SQL Server insert of the rows a procedure returns", dialect: "sqlserver", statement: "INSERT INTO dbo.t EXEC dbo.load_rows", want: true},
		{name: "a comment alone", dialect: "postgres", statement: "-- nothing", want: false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(txcontrol.CommitsPart(test.statement, test.dialect), qt.Equals, test.want)
		})
	}
}

// TestCommitsPart_PLSQLBlock_HappyPath reads blocks that keep nothing when they
// fail, measured on Oracle: rows committed last or by no statement, one schema
// statement with what guards it, and calls of packages that change nothing.
func TestCommitsPart_PLSQLBlock_HappyPath(t *testing.T) {
	tests := []struct {
		name      string
		statement string
	}{
		{name: "one schema statement", statement: "BEGIN EXECUTE IMMEDIATE 'CREATE TABLE led (v NUMBER)'; END;"},
		{name: "one schema statement and a message", statement: "BEGIN EXECUTE IMMEDIATE 'CREATE TABLE led (v NUMBER)'; DBMS_OUTPUT.PUT_LINE('made it'); END;"},
		{
			name: "a drop that ignores a missing table",
			statement: "BEGIN EXECUTE IMMEDIATE 'DROP TABLE led'; EXCEPTION WHEN OTHERS THEN " +
				"IF SQLCODE != -942 THEN RAISE; END IF; END;",
		},
		{
			name: "one schema statement after a query",
			statement: "DECLARE n NUMBER; BEGIN SELECT COUNT(*) INTO n FROM user_tables WHERE table_name = 'LED'; " +
				"IF n > 0 THEN EXECUTE IMMEDIATE 'DROP TABLE led'; END IF; END;",
		},
		{name: "statistics", statement: "BEGIN DBMS_STATS.GATHER_TABLE_STATS(USER, 'NOTAB'); END;"},
		{name: "a qualified package of the server", statement: "BEGIN SYS.DBMS_OUTPUT.PUT_LINE('x'); END;"},
		{name: "a raised error", statement: "BEGIN RAISE_APPLICATION_ERROR(-20001, 'stop'); END;"},
		{name: "rows in a loop", statement: "BEGIN FOR i IN 1..3 LOOP INSERT INTO led VALUES (i); END LOOP; END;"},
		{name: "rows and an assignment", statement: "DECLARE n NUMBER; BEGIN n := f(1); INSERT INTO led VALUES (n); END;"},
		{name: "rows after a COMMIT", statement: "BEGIN COMMIT; INSERT INTO led VALUES (1); END;"},
		{
			name: "rows committed last",
			statement: "BEGIN INSERT INTO led VALUES (1); INSERT INTO missing VALUES (1); COMMIT; " +
				"EXCEPTION WHEN OTHERS THEN ROLLBACK; RAISE; END;",
		},
		{name: "a declared cursor", statement: "DECLARE CURSOR c IS SELECT 1 FROM dual; BEGIN OPEN c; CLOSE c; END;"},
		{name: "a session setting", statement: "BEGIN EXECUTE IMMEDIATE 'ALTER SESSION SET NLS_LANGUAGE = FRENCH'; INSERT INTO led VALUES (1); END;"},
		{name: "a CALL of a package of the server", statement: "CALL DBMS_STATS.GATHER_TABLE_STATS(USER, 'NOTAB')"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(txcontrol.CommitsPart(test.statement, "oracle"), qt.IsFalse)
		})
	}
}

// TestCommitsPart_PLSQLBlock_FailurePath reads blocks that can fail after the
// server committed a part of their work.
func TestCommitsPart_PLSQLBlock_FailurePath(t *testing.T) {
	tests := []struct {
		name      string
		statement string
	}{
		{name: "a routine", statement: "BEGIN load_rows; END;"},
		{name: "a routine with arguments in a schema", statement: "BEGIN app.load_rows(1, f(2)); END;"},
		{name: "a routine of another database", statement: "BEGIN load_rows@remote; END;"},
		{name: "a routine in a branch", statement: "BEGIN IF n > 0 THEN load_rows(1); END IF; END;"},
		{name: "a routine after a label", statement: "BEGIN <<again>> load_rows(1); END;"},
		{name: "a routine in a labeled block", statement: "<<main>> BEGIN load_rows(1); END main;"},
		{name: "a routine in a handler", statement: "BEGIN NULL; EXCEPTION WHEN OTHERS THEN log_error(SQLERRM); END;"},
		{name: "a routine of a package that is not the server's", statement: "BEGIN app_output.put_line('x'); END;"},
		{name: "rows after a COMMIT of rows", statement: "BEGIN INSERT INTO led VALUES (1); COMMIT; INSERT INTO missing VALUES (1); END;"},
		{name: "a query after a COMMIT of rows", statement: "DECLARE n NUMBER; BEGIN INSERT INTO led VALUES (1); COMMIT; SELECT a INTO n FROM missing; END;"},
		{name: "rows and statistics", statement: "BEGIN INSERT INTO led VALUES (1); DBMS_STATS.GATHER_TABLE_STATS(USER, 'LED'); END;"},
		{name: "rows and a COMMIT in a loop", statement: "BEGIN FOR i IN 1..3 LOOP INSERT INTO led VALUES (i); COMMIT; END LOOP; END;"},
		{name: "a COMMIT and rows in a loop", statement: "BEGIN FOR i IN 1..3 LOOP COMMIT; INSERT INTO led VALUES (i); END LOOP; END;"},
		{name: "two schema statements", statement: "BEGIN EXECUTE IMMEDIATE 'CREATE TABLE a (v NUMBER)'; EXECUTE IMMEDIATE 'CREATE TABLE b (v NUMBER)'; END;"},
		{name: "a schema statement in a loop", statement: "BEGIN FOR r IN (SELECT table_name FROM user_tables) LOOP EXECUTE IMMEDIATE 'DROP TABLE ' || r.table_name; END LOOP; END;"},
		{name: "a schema statement and rows", statement: "BEGIN EXECUTE IMMEDIATE 'CREATE TABLE a (v NUMBER)'; INSERT INTO led VALUES (1); END;"},
		{name: "a schema statement and a raised error", statement: "BEGIN EXECUTE IMMEDIATE 'CREATE TABLE a (v NUMBER)'; RAISE_APPLICATION_ERROR(-20001, 'stop'); END;"},
		{name: "a schema statement and an assignment", statement: "DECLARE n NUMBER; BEGIN EXECUTE IMMEDIATE 'CREATE TABLE a (v NUMBER)'; n := 1/0; END;"},
		{name: "a schema statement in a nested block and rows", statement: "BEGIN BEGIN EXECUTE IMMEDIATE 'DROP TABLE a'; EXCEPTION WHEN OTHERS THEN NULL; END; INSERT INTO led VALUES (1); END;"},
		{name: "a block in a literal that calls a routine", statement: "BEGIN EXECUTE IMMEDIATE 'BEGIN load_rows; END;'; END;"},
		{name: "a block in a literal that commits rows, and rows", statement: "BEGIN EXECUTE IMMEDIATE 'BEGIN INSERT INTO led VALUES (1); COMMIT; END;'; INSERT INTO missing VALUES (1); END;"},
		{name: "a CALL in a literal", statement: "BEGIN EXECUTE IMMEDIATE 'CALL load_rows()'; END;"},
		{name: "a CALL of a package that is not the server's", statement: "CALL app.load_rows(1)"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(txcontrol.CommitsPart(test.statement, "oracle"), qt.IsTrue)
		})
	}
}
