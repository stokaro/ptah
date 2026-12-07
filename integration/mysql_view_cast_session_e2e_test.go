//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// mysqlViewCastSchema declares a view whose CAST to CHAR names no character
// set, so the session that creates the view decides the one it is stored
// with.
const mysqlViewCastSchema = "CREATE TABLE t (s int);\n" +
	"CREATE SQL SECURITY INVOKER VIEW v AS SELECT CAST(s AS CHAR) AS c FROM t;\n"

// mysqlViewCastEngines are the servers that store the session's character set
// in a view's CAST to CHAR.
var mysqlViewCastEngines = []struct {
	name   string
	engine dbtarget.Engine
}{
	{name: "MySQL", engine: dbtarget.MySQLAdmin},
	{name: "MariaDB", engine: dbtarget.MariaDBAdmin},
}

// withMySQLSessionParameter is rawURL with the driver parameter added, which
// sets the character set or the collation of every session the URL opens.
func withMySQLSessionParameter(rawURL, parameter string) string {
	base, query, _ := strings.Cut(rawURL, "?")
	return base + "?" + strings.TrimPrefix(query+"&"+parameter, "&")
}

// storedMySQLViewBody is the body the server stores for the view v of
// database.
func storedMySQLViewBody(c *qt.C, scratch mysqlScratch, database string) string {
	c.Helper()
	var body string
	c.Assert(scratch.admin.QueryRowContext(c.Context(),
		"SELECT VIEW_DEFINITION FROM information_schema.VIEWS WHERE TABLE_SCHEMA = ? AND TABLE_NAME = 'v'", database,
	).Scan(&body), qt.IsNil)
	return body
}

// mysqlViewCastSchemaFile writes mysqlViewCastSchema into a fresh directory.
func mysqlViewCastSchemaFile(c *qt.C) string {
	c.Helper()
	schema := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(schema, []byte(mysqlViewCastSchema), 0o600), qt.IsNil)
	return schema
}

// A view a utf8mb4 session created is planned again on a session in latin1,
// which would store the CAST with latin1 (stokaro/ptah#7105). Read as the
// bare CAST whatever the session, the plan reported the schema synced, and
// the view kept returning values in a set the declaration no longer produces
// there. Measured on MySQL 26.10 and MariaDB 12.3.
func TestApplyMySQLViewCastOnAnotherSessionCharacterSetE2E(t *testing.T) {
	for _, test := range mysqlViewCastEngines {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, test.engine)
			database, url := scratch.database(c, "cast")
			latin1 := withMySQLSessionParameter(url, "charset=latin1")
			schema := mysqlViewCastSchemaFile(c)

			created := runPtahIn(c, "schema", "apply", "--db-url", url, "--schema-file", schema, "--auto-approve")
			planned := runPtahIn(c, "schema", "apply", "--db-url", latin1, "--schema-file", schema, "--dry-run")
			applied := runPtahIn(c, "schema", "apply", "--db-url", latin1, "--schema-file", schema, "--auto-approve")

			c.Assert(created.ExitCode, qt.Equals, 0, historyComment(created))
			c.Assert(planned.ExitCode, qt.Equals, 0, historyComment(planned))
			c.Assert(planned.Stdout, qt.Contains, "CREATE OR REPLACE SQL SECURITY INVOKER VIEW `v` AS\nSELECT CAST(s AS CHAR) AS c FROM t;")
			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			c.Assert(storedMySQLViewBody(c, scratch, database), qt.Equals,
				"select cast(`"+database+"`.`t`.`s` as char charset latin1) AS `c` from `"+database+"`.`t`")
		})
	}
}

// A view a session created reads back synced on that session, whatever its
// character set and collation: a CAST stored with a set other than utf8mb4
// was replaced on every apply. MariaDB 12.3 writes BINARY after the set under
// a binary collation, and MySQL 26.10 does not; each stored body is read back
// from the server.
func TestApplyMySQLViewCastConvergesOnItsSessionE2E(t *testing.T) {
	for _, test := range []struct {
		name, parameter, stored string
		engine                  dbtarget.Engine
	}{
		{name: "MySQL/latin1", engine: dbtarget.MySQLAdmin, parameter: "charset=latin1", stored: "charset latin1"},
		{name: "MariaDB/latin1", engine: dbtarget.MariaDBAdmin, parameter: "charset=latin1", stored: "charset latin1"},
		{name: "MySQL/utf8mb4_bin", engine: dbtarget.MySQLAdmin, parameter: "collation=utf8mb4_bin", stored: "charset utf8mb4"},
		{name: "MariaDB/utf8mb4_bin", engine: dbtarget.MariaDBAdmin, parameter: "collation=utf8mb4_bin", stored: "charset utf8mb4 binary"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, test.engine)
			database, url := scratch.database(c, "cast")
			session := withMySQLSessionParameter(url, test.parameter)
			schema := mysqlViewCastSchemaFile(c)

			applied := runPtahIn(c, "schema", "apply", "--db-url", session, "--schema-file", schema, "--auto-approve")
			again := runPtahIn(c, "schema", "apply", "--db-url", session, "--schema-file", schema, "--dry-run")

			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			c.Assert(storedMySQLViewBody(c, scratch, database), qt.Equals,
				"select cast(`"+database+"`.`t`.`s` as char "+test.stored+") AS `c` from `"+database+"`.`t`")
			c.Assert(again.ExitCode, qt.Equals, 0, historyComment(again))
			c.Assert(again.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n")
		})
	}
}
