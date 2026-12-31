//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// A column may be named "a.b". An index on it names that column, and a server
// refuses the key `a`.`b`, a column of a table a.

// TestSchemaApplyIndexOnADottedColumnE2E applies such an index to the MySQL
// family, reads it back from the server and applies the file again.
func TestSchemaApplyIndexOnADottedColumnE2E(t *testing.T) {
	for _, engine := range []struct {
		name   string
		engine dbtarget.Engine
	}{
		{"MySQL", dbtarget.MySQLAdmin},
		{"MariaDB", dbtarget.MariaDBAdmin},
	} {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, engine.engine)
			name, target := scratch.database(c, "dotted_index")
			schema := writeKeyFile(c, "CREATE TABLE t (id int PRIMARY KEY, `a.b` varchar(20));\nCREATE INDEX i ON t (`a.b`);\n")

			runPtahNative(c, "schema", "apply", "--db-url", target, "--schema-file", schema, "--auto-approve")

			c.Assert(showCreateTable(c, mySQLDSNForDatabase(c, scratch.adminDSN, name), "t"), qt.Contains, "KEY `i` (`a.b`)")
			c.Assert(runPtahNative(c, "schema", "apply", "--db-url", target, "--schema-file", schema, "--dry-run"), qt.Contains, "Schema is synced")
		})
	}
}

// TestSQLiteIndexOnADottedColumnE2E creates such an index and rebuilds its
// table, which creates the index again.
func TestSQLiteIndexOnADottedColumnE2E(t *testing.T) {
	c := qt.New(t)
	database, url := sqliteCollationDatabase(c, c.TempDir(), "CREATE TABLE other (id INTEGER PRIMARY KEY);")
	const declared = "CREATE TABLE other (id INTEGER PRIMARY KEY);\nCREATE TABLE t (id INTEGER PRIMARY KEY, \"a.b\" TEXT, n INTEGER);\nCREATE INDEX i ON t (\"a.b\");\n"
	const retyped = "CREATE TABLE other (id INTEGER PRIMARY KEY);\nCREATE TABLE t (id INTEGER PRIMARY KEY, \"a.b\" TEXT, n TEXT);\nCREATE INDEX i ON t (\"a.b\");\n"
	for _, test := range []struct{ name, sql string }{{"create", declared}, {"rebuild", retyped}} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			schema := writeKeyFile(c, test.sql)

			applied := runPtahIn(c, "schema", "apply", "--db-url", url, "--schema-file", schema, "--auto-approve", "--allow-table-rebuild")
			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))

			var key string
			c.Assert(database.QueryRowContext(c.Context(), "SELECT name FROM pragma_index_info('i')").Scan(&key), qt.IsNil)
			c.Assert(key, qt.Equals, "a.b")
			again := runPtahIn(c, "schema", "apply", "--db-url", url, "--schema-file", schema, "--dry-run")
			c.Assert(again.Stdout, qt.Contains, "Schema is synced", historyComment(again))
		})
	}
}
