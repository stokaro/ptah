//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// sqlServerDefaultNameReads reads the names of the defaults of dbo.t in
// column order, with server for a name the server made up, whose hash differs
// from one database to the next, and the rows of the table.
var sqlServerDefaultNameReads = []string{
	"SELECT CASE WHEN dc.is_system_named = 1 THEN N'server' ELSE dc.name END FROM sys.default_constraints AS dc" +
		" WHERE dc.parent_object_id = OBJECT_ID(N'dbo.t') ORDER BY dc.parent_column_id",
	"SELECT CAST(COUNT(*) AS nvarchar(10)) FROM dbo.t",
}

// sqlServerDefaultNameDatabase is a scratch database that ran held, and the
// path of a file holding schema.
func sqlServerDefaultNameDatabase(c *qt.C, held []string, schema string) (database, file string) {
	c.Helper()
	database = createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.SQLServer),
		"ALTER DATABASE %[1]s SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE %[1]s", replaceSQLServerDatabase)
	conn := connectDevDialect(c, database)
	for _, statement := range held {
		_, err := conn.ExecContext(c.Context(), statement)
		c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
	}
	file = filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(file, []byte(schema), 0o600), qt.IsNil)
	return database, file
}

// A default the schema names is created under that name, and one it does not
// name under a name the server makes up. The read reports the first by its
// name and the second as unnamed, so a second apply plans nothing, and an
// inspected SQL file names the first and not the second (stokaro/ptah#7113).
// Without the name the server would call the default DF__t__code__<hash>, and
// a later DROP CONSTRAINT df_t_code written against the schema would fail.
func TestApplySQLServerCreatesANamedDefaultE2E(t *testing.T) {
	c := qt.New(t)
	database, file := sqlServerDefaultNameDatabase(c, nil,
		"CREATE TABLE t (id int NOT NULL, code nvarchar(5) CONSTRAINT df_t_code DEFAULT N'x', n int DEFAULT 0);\n")
	args := []string{"schema", "apply", "--db-url", database, "--schema-file", file, "--auto-approve"}

	applied := runPtahIn(c, args...)
	again := runPtahIn(c, args...)
	inspected := runPtahIn(c, "schema", "inspect", "--db-url", database, "--format", "sql")

	c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
	c.Assert(applied.Stdout, qt.Contains, "CONSTRAINT [df_t_code] DEFAULT")
	c.Assert(again.ExitCode, qt.Equals, 0, historyComment(again))
	c.Assert(again.Stdout, qt.Contains, "Schema is synced")
	c.Assert(inspected.ExitCode, qt.Equals, 0, historyComment(inspected))
	c.Assert(inspected.Stdout, qt.Contains, "CONSTRAINT [df_t_code] DEFAULT")
	c.Assert(inspected.Stdout, qt.Not(qt.Contains), "DF__")
	c.Assert(catalogReadBack(c, database, sqlServerDefaultNameReads), qt.DeepEquals, [][]string{
		{"df_t_code", "server"}, {"0"},
	})
}

// A schema that names a default differently from the database plans the
// change of name and keeps the default and the rows: a default a statement
// named is renamed with sp_rename, and one the server named is replaced by
// the same default under the declared name. A second apply plans nothing.
func TestApplySQLServerRenamesADeclaredDefaultNameE2E(t *testing.T) {
	c := qt.New(t)
	database, file := sqlServerDefaultNameDatabase(c, []string{
		"CREATE TABLE dbo.t (id int NOT NULL, code nvarchar(5) CONSTRAINT df_old DEFAULT N'x', n int DEFAULT 0)",
		"INSERT INTO dbo.t (id) VALUES (1)",
	}, "CREATE TABLE t (id int NOT NULL, code nvarchar(5) CONSTRAINT df_t_code DEFAULT N'x', n int CONSTRAINT df_t_n DEFAULT 0);\n")
	args := []string{"schema", "apply", "--db-url", database, "--schema-file", file, "--auto-approve"}

	applied := runPtahIn(c, args...)
	again := runPtahIn(c, args...)

	c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
	c.Assert(applied.Stdout, qt.Contains, "EXEC sp_rename N'[df_old]', N'df_t_code', N'OBJECT';")
	c.Assert(applied.Stdout, qt.Contains, "ADD CONSTRAINT [df_t_n] DEFAULT")
	c.Assert(again.ExitCode, qt.Equals, 0, historyComment(again))
	c.Assert(again.Stdout, qt.Contains, "Schema is synced")
	c.Assert(catalogReadBack(c, database, sqlServerDefaultNameReads), qt.DeepEquals, [][]string{
		{"df_t_code", "df_t_n"}, {"1"},
	})
}

// A default takes the name of a synonym the schema leaves out. The synonym is
// dropped first: sp_rename answers error 15335 while it holds the name.
func TestApplySQLServerRenamesADefaultToADroppedSynonymsName_HappyPathE2E(t *testing.T) {
	c := qt.New(t)
	database, file := sqlServerDefaultNameDatabase(c, []string{
		"CREATE TABLE dbo.t (id int NOT NULL, n int CONSTRAINT df_old DEFAULT 0)",
		"INSERT INTO dbo.t (id) VALUES (1)",
		"CREATE SYNONYM dbo.df_x FOR dbo.nothing",
	}, "CREATE TABLE t (id int NOT NULL, n int CONSTRAINT df_x DEFAULT 0);\n")
	args := []string{"schema", "apply", "--db-url", database, "--schema-file", file, "--auto-approve"}

	applied := runPtahIn(c, args...)
	again := runPtahIn(c, args...)

	c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
	c.Assert(applied.Stdout, qt.Contains, "EXEC sp_rename N'[df_old]', N'df_x', N'OBJECT';")
	c.Assert(again.ExitCode, qt.Equals, 0, historyComment(again))
	c.Assert(again.Stdout, qt.Contains, "Schema is synced")
	c.Assert(catalogReadBack(c, database, sqlServerDefaultNameReads), qt.DeepEquals, [][]string{{"df_x"}, {"1"}})
	c.Assert(sqlServerSynonymTargets(c, database), qt.HasLen, 0)
}

// The control: a schema that names no default keeps the names the database
// holds, so the comparison does not read every unnamed default as a rename.
func TestApplySQLServerKeepsTheHeldDefaultNameE2E(t *testing.T) {
	c := qt.New(t)
	database, file := sqlServerDefaultNameDatabase(c, []string{
		"CREATE TABLE dbo.t (id int NOT NULL, code nvarchar(5) CONSTRAINT df_old DEFAULT N'x', n int DEFAULT 0)",
		"INSERT INTO dbo.t (id) VALUES (1)",
	}, "CREATE TABLE t (id int NOT NULL, code nvarchar(5) DEFAULT N'x', n int DEFAULT 0);\n")

	applied := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file", file, "--auto-approve")

	c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
	c.Assert(applied.Stdout, qt.Contains, "Schema is synced")
	c.Assert(catalogReadBack(c, database, sqlServerDefaultNameReads), qt.DeepEquals, [][]string{
		{"df_old", "server"}, {"1"},
	})
}
