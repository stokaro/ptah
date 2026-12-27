//go:build integration

package integration_test

import (
	"net/url"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/dbtarget"
)

// importConfigSchema declares a column named delimiter on a line of its own,
// which reads like the start of a MySQL `DELIMITER` line.
const importConfigSchema = "CREATE TABLE import_config (\n" +
	"  id integer PRIMARY KEY,\n" +
	"  delimiter text NOT NULL,\n" +
	"  quote text\n" +
	");\n" +
	"CREATE TABLE after_it (id integer PRIMARY KEY);\n"

// delimiterColumnEngine is one engine the column is kept on, with a database
// of the test's own on it.
type delimiterColumnEngine struct {
	name string
	url  func(c *qt.C) string
}

// TestSchemaApplyKeepsAColumnNamedDelimiterE2E builds a database from
// importConfigSchema, stores a row, and applies the same file: nothing is
// planned, and the column keeps its value.
func TestSchemaApplyKeepsAColumnNamedDelimiterE2E(t *testing.T) {
	engines := []delimiterColumnEngine{
		{name: "postgresql", url: replayScratchURL},
		{name: "sqlite", url: sqliteScratchURL},
		{name: "mysql", url: mysqlDelimiterColumnURL},
		{name: "mariadb", url: mariadbDelimiterColumnURL},
	}
	for _, engine := range engines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			database := engine.url(c)
			schema := filepath.Join(c.TempDir(), "schema.sql")
			c.Assert(os.WriteFile(schema, []byte(importConfigSchema), 0o600), qt.IsNil)
			first := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file", schema, "--auto-approve")
			c.Assert(first.ExitCode, qt.Equals, 0, historyComment(first))
			conn, err := dbschema.ConnectToDatabase(c.Context(), database)
			c.Assert(err, qt.IsNil)
			defer dbschema.CloseAndWarn(conn)
			_, err = conn.ExecContext(c.Context(), "INSERT INTO import_config (id, delimiter) VALUES (1, ';')")
			c.Assert(err, qt.IsNil)

			again := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file", schema, "--auto-approve")

			c.Assert(again.ExitCode, qt.Equals, 0, historyComment(again))
			c.Assert(again.Stdout, qt.Contains, "Schema is synced, no changes to be made.")
			var got string
			c.Assert(conn.QueryRowContext(c.Context(), "SELECT delimiter FROM import_config").Scan(&got), qt.IsNil)
			c.Assert(got, qt.Equals, ";")
		})
	}
}

// TestMigrationsUpSendsACopyWithADelimiterLineE2E applies a migration whose
// COPY writes its DELIMITER option on a line of its own: the server receives
// the statement whole and loads the row, split at the comma.
func TestMigrationsUpSendsACopyWithADelimiterLineE2E(t *testing.T) {
	c := qt.New(t)
	database, _ := scratchReplayDatabase(c)
	dir := writeDelimiterMigration(c, "CREATE TABLE cc (id int, n text);\n"+
		"COPY cc FROM PROGRAM 'printf 1,x'\n"+
		"DELIMITER ',';\n")

	up := runPtahIn(c, "migrations", "up", "--db-url", database, "--migrations-dir", dir)

	c.Assert(up.ExitCode, qt.Equals, 0, historyComment(up))
	conn, err := dbschema.ConnectToDatabase(c.Context(), database)
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)
	var got string
	c.Assert(conn.QueryRowContext(c.Context(), "SELECT id || '/' || n FROM cc").Scan(&got), qt.IsNil)
	c.Assert(got, qt.Equals, "1/x")
}

// TestMigrationsUpKeepsAColumnNamedDelimiterE2E applies importConfigSchema as
// a migration: the column reaches the server.
func TestMigrationsUpKeepsAColumnNamedDelimiterE2E(t *testing.T) {
	c := qt.New(t)
	database := sqliteScratchURL(c)
	dir := writeDelimiterMigration(c, importConfigSchema+
		"INSERT INTO import_config (id, delimiter) VALUES (1, ';');\n")

	up := runPtahIn(c, "migrations", "up", "--db-url", database, "--migrations-dir", dir)

	c.Assert(up.ExitCode, qt.Equals, 0, historyComment(up))
	conn, err := dbschema.ConnectToDatabase(c.Context(), database)
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)
	var got string
	c.Assert(conn.QueryRowContext(c.Context(), "SELECT delimiter FROM import_config").Scan(&got), qt.IsNil)
	c.Assert(got, qt.Equals, ";")
}

// TestMigrationsUpReadsADelimiterLineAfterAUseCommandE2E applies a mysql
// client script whose use command has no terminator, as the client takes it,
// ahead of the DELIMITER line that declares the procedure's terminator. The
// client takes a comment behind the command too.
func TestMigrationsUpReadsADelimiterLineAfterAUseCommandE2E(t *testing.T) {
	engines := []struct {
		name    string
		admin   dbtarget.Engine
		comment string
	}{
		{name: "mysql", admin: dbtarget.MySQLAdmin},
		{name: "mysql with a comment", admin: dbtarget.MySQLAdmin, comment: " -- the database"},
		{name: "mariadb", admin: dbtarget.MariaDBAdmin},
		{name: "mariadb with a comment", admin: dbtarget.MariaDBAdmin, comment: " # the database"},
	}
	for _, engine := range engines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, engine.admin)
			name, _ := scratch.database(c, "delimuse")
			database := replaceMySQLDatabaseName(c, scratch.adminURL, name)
			dir := writeDelimiterMigration(c, "use "+name+engine.comment+"\n"+
				"DELIMITER '//' -- procedure delimiter\n"+
				"CREATE PROCEDURE p()\nBEGIN\n  SELECT 1;\nEND //\n"+
				"DELIMITER ;\n")

			up := runPtahIn(c, "migrations", "up", "--db-url", database, "--migrations-dir", dir, "--tx-mode", "none")

			c.Assert(up.ExitCode, qt.Equals, 0, historyComment(up))
			conn, err := dbschema.ConnectToDatabase(c.Context(), database)
			c.Assert(err, qt.IsNil)
			defer dbschema.CloseAndWarn(conn)
			var got int
			c.Assert(conn.QueryRowContext(c.Context(),
				"SELECT COUNT(*) FROM information_schema.routines WHERE routine_schema = DATABASE() AND routine_name = 'p'").
				Scan(&got), qt.IsNil)
			c.Assert(got, qt.Equals, 1)
		})
	}
}

// TestMigrationsUpSendsAPLSQLBodyWithADelimiterVariableE2E applies an Oracle
// migration whose procedure declares and assigns a variable named delimiter
// after other statements of its body, and reads back what the procedure wrote.
func TestMigrationsUpSendsAPLSQLBodyWithADelimiterVariableE2E(t *testing.T) {
	c := qt.New(t)
	database := oracleDevDatabase(c)
	account, err := url.Parse(database.url)
	c.Assert(err, qt.IsNil)
	admin := connectDevDialect(c, dbtarget.URL(c, dbtarget.OracleAdmin))
	execOracle(c.Context(), c, admin, "GRANT CREATE PROCEDURE TO "+account.User.Username())
	dir := writeDelimiterMigration(c, "CREATE TABLE seps (s VARCHAR2(4));\n"+
		"CREATE OR REPLACE PROCEDURE keep_sep AS\n"+
		"  n NUMBER;\n"+
		"  delimiter VARCHAR2(1) := ',';\n"+
		"BEGIN\n"+
		"  n := 1;\n"+
		"  delimiter := ';';\n"+
		"  INSERT INTO seps VALUES (delimiter);\n"+
		"END;\n"+
		"/\n"+
		"BEGIN keep_sep; END;\n"+
		"/\n")

	up := runPtahIn(c, "migrations", "up", "--db-url", database.url, "--migrations-dir", dir)

	c.Assert(up.ExitCode, qt.Equals, 0, historyComment(up))
	var got string
	c.Assert(database.conn.QueryRowContext(c.Context(), "SELECT s FROM seps").Scan(&got), qt.IsNil)
	c.Assert(got, qt.Equals, ";")
}

func mysqlDelimiterColumnURL(c *qt.C) string {
	c.Helper()
	return mysqlFamilyScratchURL(c, dbtarget.MySQLAdmin, "delimcol")
}

func mariadbDelimiterColumnURL(c *qt.C) string {
	c.Helper()
	return mysqlFamilyScratchURL(c, dbtarget.MariaDBAdmin, "delimcol")
}
