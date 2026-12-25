//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// A default that is one word, as DEFAULT current_user, is a function call on
// the servers below. Read as a value, it was written as the string that spells
// it, which schema apply set over the server's own default, so every later row
// stored the word (stokaro/ptah#7652). Each test applies the schema, applies
// it again, compares the database with its own inspected SQL, and reads back a
// row that takes every default.

// applyNiladicDefaults applies schema to database twice, compares the database
// with the SQL it inspects as, runs insert, and returns what read answers.
func applyNiladicDefaults(c *qt.C, database, schema, insert, read string) [][]string {
	c.Helper()
	dir := c.TempDir()
	file := filepath.Join(dir, "schema.sql")
	c.Assert(os.WriteFile(file, []byte(schema), 0o600), qt.IsNil)
	args := []string{"schema", "apply", "--db-url", database, "--schema-file", file, "--auto-approve"}

	applied := runPtahIn(c, args...)
	again := runPtahIn(c, args...)
	inspected := runPtahIn(c, "schema", "inspect", "--db-url", database, "--format", "sql")
	inspectedFile := filepath.Join(dir, "inspected.sql")
	c.Assert(os.WriteFile(inspectedFile, []byte(inspected.Stdout), 0o600), qt.IsNil)
	compared := runPtahIn(c, "schema", "compare", "--db-url", database, "--schema-file", inspectedFile)

	c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
	c.Assert(again.ExitCode, qt.Equals, 0, historyComment(again))
	c.Assert(again.Stdout, qt.Contains, "Schema is synced")
	c.Assert(inspected.ExitCode, qt.Equals, 0, historyComment(inspected))
	c.Assert(compared.ExitCode, qt.Equals, 0, historyComment(compared))
	c.Assert(compared.Stdout, qt.Contains, "No schema differences detected.")
	_, err := connectDevDialect(c, database).ExecContext(c.Context(), insert)
	c.Assert(err, qt.IsNil)
	return catalogReadBack(c, database, []string{read})
}

func TestApplyPostgresFamilyNiladicDefaultE2E(t *testing.T) {
	const columns = "who text DEFAULT current_user, who2 text DEFAULT Session_User, a text DEFAULT CURRENT_ROLE, " +
		"b text DEFAULT user, c text DEFAULT current_schema, d text DEFAULT current_catalog"
	const read = "SELECT CASE WHEN who = current_user AND who2 = session_user AND a = current_user AND b = current_user " +
		"AND c = current_schema AND d = current_database() THEN 'filled' " +
		"ELSE who || ',' || who2 || ',' || a || ',' || b || ',' || c || ',' || d END FROM audit"
	tests := []struct {
		name   string
		engine dbtarget.Engine
		drop   string
	}{
		{name: "PostgreSQL", engine: dbtarget.PostgreSQL, drop: "DROP DATABASE IF EXISTS %s WITH (FORCE)"},
		{name: "CockroachDB", engine: dbtarget.CockroachDB, drop: "DROP DATABASE IF EXISTS %s CASCADE"},
		{name: "YugabyteDB", engine: dbtarget.YugabyteDB, drop: "DROP DATABASE IF EXISTS %s WITH (FORCE)"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := createdDevDialectDatabase(c, dbtarget.URL(c, test.engine), test.drop, renameInPath)

			got := applyNiladicDefaults(c, database, "CREATE TABLE audit (id int, "+columns+");\n",
				"INSERT INTO audit (id) VALUES (1)", read)

			c.Assert(got, qt.DeepEquals, [][]string{{"filled"}})
		})
	}
}

// A database that already holds the default is left as it is: applying the
// file that declares it plans nothing.
func TestApplyKeepsTheServersNiladicDefaultPostgresE2E(t *testing.T) {
	c := qt.New(t)
	database := createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.PostgreSQL),
		"DROP DATABASE IF EXISTS %s WITH (FORCE)", renameInPath)
	_, err := connectDevDialect(c, database).ExecContext(c.Context(),
		"CREATE TABLE audit (id int, who text DEFAULT current_user, system text DEFAULT system_user)")
	c.Assert(err, qt.IsNil)
	file := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(file, []byte(
		"CREATE TABLE audit (id int, who text DEFAULT current_user, system text DEFAULT SYSTEM_USER);\n"), 0o600), qt.IsNil)

	applied := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file", file, "--auto-approve")

	c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
	c.Assert(applied.Stdout, qt.Contains, "Schema is synced")
}

func TestApplySQLServerNiladicDefaultE2E(t *testing.T) {
	c := qt.New(t)
	database := createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.SQLServer),
		"ALTER DATABASE %[1]s SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE %[1]s", replaceSQLServerDatabase)

	got := applyNiladicDefaults(c, database,
		"CREATE TABLE audit (id int, who nvarchar(128) DEFAULT current_user, who2 nvarchar(128) DEFAULT session_user, "+
			"a nvarchar(128) DEFAULT User, b nvarchar(128) DEFAULT SYSTEM_USER, c date DEFAULT current_date);\n",
		"INSERT INTO audit (id) VALUES (1)",
		"SELECT CASE WHEN who = USER_NAME() AND who2 = USER_NAME() AND a = USER_NAME() AND b = SUSER_SNAME() "+
			"AND c = CAST(SYSDATETIME() AS date) THEN N'filled' "+
			"ELSE CONCAT(who, N',', who2, N',', a, N',', b, N',', c) END FROM audit")

	c.Assert(got, qt.DeepEquals, [][]string{{"filled"}})
}

// On MariaDB a bare word or a backticked name may read another column, and c
// and d read b.
func TestApplyMariaDBBareWordDefaultE2E(t *testing.T) {
	c := qt.New(t)
	database := createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.MariaDBAdmin),
		"DROP DATABASE IF EXISTS %s", renameInPath)

	got := applyNiladicDefaults(c, database,
		"CREATE TABLE audit (id int, b varchar(100), who varchar(200) DEFAULT current_user, "+
			"r varchar(200) DEFAULT current_role, c varchar(100) DEFAULT b, d varchar(100) DEFAULT `b`, "+
			"t varchar(100) DEFAULT localtime, u varchar(100) DEFAULT utc_date);\n",
		"INSERT INTO audit (id, b) VALUES (1, 'kept')",
		"SELECT CASE WHEN who = CURRENT_USER() AND r IS NULL AND c = 'kept' AND d = 'kept' AND u = UTC_DATE() "+
			"THEN 'filled' ELSE CONCAT_WS(',', who, r, c, d, t, u) END FROM audit")

	c.Assert(got, qt.DeepEquals, [][]string{{"filled"}})
}

// MySQL takes LOCALTIME and LOCALTIMESTAMP bare on a DATETIME column and
// stores each as CURRENT_TIMESTAMP.
func TestApplyMySQLLocalTimeDefaultE2E(t *testing.T) {
	c := qt.New(t)
	database := createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.MySQLAdmin),
		"DROP DATABASE IF EXISTS %s", renameInPath)

	got := applyNiladicDefaults(c, database,
		"CREATE TABLE audit (id int, a datetime DEFAULT localtime, b datetime DEFAULT LOCALTIMESTAMP);\n",
		"INSERT INTO audit (id) VALUES (1)",
		"SELECT CASE WHEN YEAR(a) > 2000 AND YEAR(b) > 2000 THEN 'filled' ELSE CONCAT_WS(',', a, b) END FROM audit")

	c.Assert(got, qt.DeepEquals, [][]string{{"filled"}})
}

// ClickHouse reads a bare word as a function or a column, and a double-quoted
// name as a column.
func TestApplyClickHouseBareWordDefaultE2E(t *testing.T) {
	c := qt.New(t)
	database := createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.ClickHouse),
		"DROP DATABASE IF EXISTS %s SYNC", renameInPath)

	got := applyNiladicDefaults(c, database,
		"CREATE TABLE audit (id Int32, b String, who String DEFAULT current_user, c String DEFAULT b, "+
			"d String DEFAULT \"b\") ENGINE = MergeTree ORDER BY id;\n",
		"INSERT INTO audit (id, b) VALUES (1, 'kept')",
		"SELECT if(who = currentUser() AND c = 'kept' AND d = 'kept', 'filled', concat(who, ',', c, ',', d)) FROM audit")

	c.Assert(got, qt.DeepEquals, [][]string{{"filled"}})
}
