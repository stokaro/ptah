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
		{name: "an Oracle block that alters a computed table", dialect: "oracle", statement: "BEGIN EXECUTE IMMEDIATE 'ALTER TABLE t DROP CONSTRAINT ' || n; END;", want: true},
		{name: "an Oracle block in a literal that creates a table", dialect: "oracle", statement: "BEGIN EXECUTE IMMEDIATE 'BEGIN EXECUTE IMMEDIATE ''DROP TABLE u''; END;'; END;", want: true},
		{name: "an Oracle block that runs unread SQL", dialect: "oracle", statement: "BEGIN EXECUTE IMMEDIATE s; END;", want: true},
		{name: "an Oracle table", dialect: "oracle", statement: "CREATE TABLE t (id NUMBER)", want: false},
		{name: "a ClickHouse insert", dialect: "clickhouse", statement: "INSERT INTO t VALUES (1)", want: false},
		{name: "a SQLite insert", dialect: "sqlite", statement: "INSERT INTO t VALUES (1)", want: false},
		{name: "a comment alone", dialect: "postgres", statement: "-- nothing", want: false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(txcontrol.CommitsPart(test.statement, test.dialect), qt.Equals, test.want)
		})
	}
}
