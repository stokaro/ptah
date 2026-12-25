package sqlschema_test

import (
	"reflect"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/google/go-cmp/cmp"
)

// sqlServerStatementPrelude declares what the statements below name.
const sqlServerStatementPrelude = "CREATE TABLE t (a int NOT NULL, b int, n nvarchar(20), CONSTRAINT pk PRIMARY KEY (a))\nGO\n" +
	"CREATE TABLE p (id int NOT NULL PRIMARY KEY)\nGO\n"

// sameSchema compares two schema reads, unexported fields included.
var sameSchema = qt.CmpEquals(cmp.Exporter(func(reflect.Type) bool { return true }))

// On SQL Server a GO line ends a statement as a semicolon does. Read past it,
// the batches after it become part of a filtered index's condition or a
// default's text and their tables leave the schema, or the statement is
// refused at the GO (stokaro/ptah#7675). Each row is read once ended with a
// semicolon and once with a bare GO, followed by a table.
func TestRead_SQLServerStatementEndedByGo_HappyPath(t *testing.T) {
	tests := []struct {
		name string
		sql  string
	}{
		{name: "CREATE TABLE", sql: "CREATE TABLE x (a int)"},
		{name: "CREATE TABLE with an operator default", sql: "CREATE TABLE x (a int DEFAULT 1 + 2)"},
		{name: "CREATE TABLE with options", sql: "CREATE TABLE x (a int) WITH (DATA_COMPRESSION = PAGE)"},
		{name: "ADD a column", sql: "ALTER TABLE t ADD c int"},
		{name: "ADD a NOT NULL column", sql: "ALTER TABLE t ADD c int NOT NULL"},
		{name: "ADD with an operator default", sql: "ALTER TABLE t ADD c int DEFAULT 1 + 2"},
		{name: "ADD with an operator default before NOT NULL", sql: "ALTER TABLE t ADD c int DEFAULT 1 + 2 NOT NULL"},
		{name: "ADD with a concatenated default", sql: "ALTER TABLE t ADD c int NOT NULL DEFAULT 'a' + 'b'"},
		{name: "ADD with a named operator default", sql: "ALTER TABLE t ADD c int CONSTRAINT df DEFAULT 1 + 2"},
		{name: "ADD with a subtraction default", sql: "ALTER TABLE t ADD c int DEFAULT 1 - 2"},
		{name: "ADD with a call default", sql: "ALTER TABLE t ADD c datetime2 DEFAULT sysutcdatetime()"},
		{name: "ADD with NEXT VALUE FOR", sql: "ALTER TABLE t ADD c int DEFAULT NEXT VALUE FOR s"},
		{name: "ADD with a collation", sql: "ALTER TABLE t ADD c nvarchar(10) COLLATE Latin1_General_CI_AS"},
		{name: "ADD with IDENTITY", sql: "ALTER TABLE t ADD c int IDENTITY"},
		{name: "ADD with a reference", sql: "ALTER TABLE t ADD c int REFERENCES p (id)"},
		{name: "ADD a computed column", sql: "ALTER TABLE t ADD c AS (a * 2)"},
		{name: "ADD a constraint", sql: "ALTER TABLE t ADD CONSTRAINT ck CHECK (a > 0)"},
		{name: "ADD a foreign key", sql: "ALTER TABLE t ADD CONSTRAINT fk FOREIGN KEY (b) REFERENCES p (id) ON DELETE SET NULL"},
		{name: "ALTER COLUMN", sql: "ALTER TABLE t ALTER COLUMN b bigint"},
		{name: "ALTER COLUMN NOT NULL", sql: "ALTER TABLE t ALTER COLUMN b bigint NOT NULL"},
		{name: "DROP COLUMN", sql: "ALTER TABLE t DROP COLUMN b"},
		{name: "CREATE INDEX", sql: "CREATE INDEX i ON t (b) INCLUDE (n)"},
		{name: "CREATE CLUSTERED INDEX", sql: "CREATE UNIQUE CLUSTERED INDEX i ON t (b)"},
		{name: "filtered index", sql: "CREATE INDEX i ON t (b) WHERE b > 0"},
		{name: "filtered unique index", sql: "CREATE UNIQUE INDEX i ON t (b) WHERE b > 0 AND a < 5"},
		{name: "filtered index with an option", sql: "CREATE INDEX i ON t (b) WHERE b IS NOT NULL WITH (FILLFACTOR = 80)"},
		{name: "CREATE SEQUENCE", sql: "CREATE SEQUENCE s"},
		{name: "CREATE SEQUENCE with options", sql: "CREATE SEQUENCE s AS bigint START WITH -5 INCREMENT BY -1 NO MINVALUE NO MAXVALUE"},
		{name: "CREATE ROLE", sql: "CREATE ROLE r"},
		{name: "CREATE SCHEMA", sql: "CREATE SCHEMA app"},
		{name: "CREATE VIEW", sql: "CREATE VIEW v AS SELECT a FROM t"},
		{name: "CREATE PROCEDURE", sql: "CREATE PROCEDURE pr AS BEGIN SELECT 1 END"},
		{name: "CREATE FUNCTION", sql: "CREATE FUNCTION f() RETURNS int AS BEGIN RETURN 1 END"},
		{name: "CREATE TRIGGER", sql: "CREATE TRIGGER g ON t INSTEAD OF DELETE AS BEGIN SELECT 1 END"},
		{name: "CREATE SYNONYM", sql: "CREATE SYNONYM syn FOR dbo.t"},
		{
			name: "sp_addextendedproperty",
			sql: "EXEC sp_addextendedproperty @name = N'MS_Description', @value = N'x', @level0type = N'SCHEMA', " +
				"@level0name = N'dbo', @level1type = N'TABLE', @level1name = N't'",
		},
		{name: "CREATE DATABASE", sql: "CREATE DATABASE other"},
		{name: "GRANT", sql: "GRANT SELECT ON t TO r1"},
		{name: "REVOKE", sql: "REVOKE SELECT ON t FROM r1"},
		{name: "DENY", sql: "DENY SELECT ON t TO r1"},
		{name: "DROP TABLE", sql: "DROP TABLE p"},
		{name: "TRUNCATE TABLE", sql: "TRUNCATE TABLE t"},
		{name: "SET", sql: "SET ANSI_NULLS ON"},
		{name: "INSERT", sql: "INSERT INTO t (a) VALUES (1)"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			const after = "CREATE TABLE u (a int)\nGO\n"

			want, _, err := readWithOwners([]byte(sqlServerStatementPrelude+test.sql+";\nGO\n"+after), "sqlserver")
			c.Assert(err, qt.IsNil)
			got, _, err := readWithOwners([]byte(sqlServerStatementPrelude+test.sql+"\nGO\n"+after), "sqlserver")

			c.Assert(err, qt.IsNil)
			c.Assert(got, sameSchema, want)
		})
	}
}

// T-SQL needs no semicolon between statements. A statement read to a
// semicolon or a GO line took the next one with it, and what it declared left
// the schema: a table, a grant or an extended property. Each row is read once
// with the semicolon and once without it.
func TestRead_SQLServerStatementWithoutSemicolon_HappyPath(t *testing.T) {
	tests := []struct {
		name string
		sql  string
		next string
	}{
		{name: "SET before a table", sql: "SET NOCOUNT ON", next: "CREATE TABLE u (a int)"},
		{name: "two SETs before a table", sql: "SET ANSI_NULLS ON\nSET QUOTED_IDENTIFIER ON", next: "CREATE TABLE u (a int)"},
		{name: "SET before a grant", sql: "SET NOCOUNT ON", next: "GRANT SELECT ON t TO r2"},
		{name: "INSERT before a table", sql: "INSERT INTO t (a) VALUES (1)", next: "CREATE TABLE u (a int)"},
		{name: "BEGIN TRANSACTION before a table", sql: "BEGIN TRANSACTION", next: "CREATE TABLE u (a int)"},
		{
			name: "SET before an extended property", sql: "SET NOCOUNT ON",
			next: "EXEC sp_addextendedproperty @name = N'MS_Description', @value = N'x', @level0type = N'SCHEMA', " +
				"@level0name = N'dbo', @level1type = N'TABLE', @level1name = N't'",
		},
		{name: "filtered index before a table", sql: "CREATE INDEX i ON t (b) WHERE b > 0", next: "CREATE TABLE u (a int)"},
		{name: "operator default before a table", sql: "ALTER TABLE t ADD c int DEFAULT 1 + 2", next: "CREATE TABLE u (a int)"},
		{name: "added column before a table", sql: "ALTER TABLE t ADD c int", next: "CREATE TABLE u (a int)"},
		{name: "view before a table", sql: "CREATE VIEW v AS SELECT a FROM t", next: "CREATE TABLE u (a int)"},
		{name: "sequence before a table", sql: "CREATE SEQUENCE s", next: "CREATE TABLE u (a int)"},
		{name: "role before a table", sql: "CREATE ROLE r", next: "CREATE TABLE u (a int)"},
		{name: "table before a SELECT", sql: "CREATE TABLE u (a int)", next: "SELECT a FROM u"},
		{name: "table with options before a SELECT", sql: "CREATE TABLE u (a int) WITH (DATA_COMPRESSION = PAGE)", next: "SELECT 'created'"},
		{name: "table before a SELECT into a temporary table", sql: "CREATE TABLE u (a int)", next: "SELECT a INTO #x FROM u"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			want, _, err := readWithOwners([]byte(sqlServerStatementPrelude+test.sql+";\n"+test.next+";\n"), "sqlserver")
			c.Assert(err, qt.IsNil)
			got, _, err := readWithOwners([]byte(sqlServerStatementPrelude+test.sql+"\n"+test.next+";\n"), "sqlserver")

			c.Assert(err, qt.IsNil)
			c.Assert(got, sameSchema, want)
		})
	}
}

// A variable may be named by a word that opens a statement. Read as the next
// statement, the word after the @ made a schema file of a stepped-over
// statement unreadable (stokaro/ptah#7675).
func TestRead_SQLServerVariableNamedByStatementWord_HappyPath(t *testing.T) {
	tests := []struct {
		name string
		sql  string
	}{
		{name: "SET of @drop", sql: "SET @drop = 1"},
		{name: "SET of @create", sql: "SET @create = 1"},
		{name: "SELECT into @grant", sql: "SELECT @grant = COUNT(*) FROM t"},
		{name: "a filter on @alter", sql: "UPDATE t SET b = 1 WHERE b = @alter"},
		{name: "SET of @revoke and @deny", sql: "SET @revoke = 1\nSET @deny = 2"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			const after = "CREATE TABLE u (a int)\nGO\n"

			want, _, err := readWithOwners([]byte(sqlServerStatementPrelude+after), "sqlserver")
			c.Assert(err, qt.IsNil)
			got, _, err := readWithOwners([]byte(sqlServerStatementPrelude+test.sql+"\nGO\n"+after), "sqlserver")

			c.Assert(err, qt.IsNil)
			c.Assert(got, sameSchema, want)
		})
	}
}
