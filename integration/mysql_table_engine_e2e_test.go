//go:build integration

package integration_test

import (
	"database/sql"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// engineServers are the servers the engine rows run on. An engine's second
// names and the default one are the server's to answer for.
var engineServers = []struct {
	name   string
	engine dbtarget.Engine
}{
	{name: "MySQL", engine: dbtarget.MySQLAdmin},
	{name: "MariaDB", engine: dbtarget.MariaDBAdmin},
}

// storedEngine is the engine the server reports for table t of the database
// dsn names, in upper case: MySQL writes MRG_MYISAM and MariaDB MRG_MyISAM.
func storedEngine(c *qt.C, dsn string) string {
	c.Helper()
	conn, err := sql.Open("mysql", dsn)
	c.Assert(err, qt.IsNil)
	defer func() { c.Check(conn.Close(), qt.IsNil) }()
	var engine string
	c.Assert(conn.QueryRowContext(c.Context(),
		"SELECT UPPER(ENGINE) FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 't'").Scan(&engine), qt.IsNil)
	return engine
}

// engineYAML is table t in YAML with options ahead of its columns.
func engineYAML(options string) string {
	return "tables:\n  t:\n" + options + "    columns:\n      id: {type: INT, primary: true}\n"
}

// An engine a schema file states for every target is compared with the one the
// server holds, as an engine in a SQL file is. No statement of the plan moves
// the table, so the run names the engine it could not change to, and the table
// keeps the one it has.
func TestSchemaApplyReportsAnotherTableEngineE2E(t *testing.T) {
	tests := []struct{ name, file, document string }{
		{name: "YAML", file: "schema.yaml", document: engineYAML("    engine: MyISAM\n")},
		{name: "HCL", file: "schema.hcl", document: "table \"t\" {\n  engine = MyISAM\n  column \"id\" {\n    type = int\n  }\n  primary_key {\n    columns = [column.id]\n  }\n}\n"},
		{name: "SQL", file: "schema.sql", document: "CREATE TABLE t (id int PRIMARY KEY) ENGINE=MyISAM;\n"},
	}
	for _, server := range engineServers {
		for _, test := range tests {
			t.Run(server.name+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)
				scratch := newMySQLFamilyScratch(c, server.engine)
				name, target := scratch.builtFrom(c, "CREATE TABLE t (id int PRIMARY KEY);\n")
				path := writeDeclaredSchemaFile(c, test.file, test.document)

				applied := runPtahIn(c, "schema", "apply", "--db-url", target, "--schema-file", path, "--auto-approve")

				c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
				c.Assert(applied.Stderr, qt.Contains, "cannot plan a change to ENGINE=MyISAM on an existing table", historyComment(applied))
				c.Assert(storedEngine(c, mySQLDSNForDatabase(c, scratch.adminDSN, name)), qt.Equals, "INNODB")
			})
		}
	}
}

// A table the server already stores as the file says is synced, without a
// warning: the server's default engine, an engine under its second name, one
// the file leaves to the server, and one stated for the target over the
// common one.
func TestSchemaApplyTheSameTableEngineIsSyncedE2E(t *testing.T) {
	tests := []struct{ name, held, options, want string }{
		{name: "the server's default", options: "    engine: InnoDB\n", want: "INNODB"},
		{name: "another case", held: " ENGINE=MyISAM", options: "    engine: myisam\n", want: "MYISAM"},
		{name: "a second name", held: " ENGINE=MEMORY", options: "    engine: HEAP\n", want: "MEMORY"},
		{name: "a second name of the default", options: "    engine: INNOBASE\n", want: "INNODB"},
		{name: "a merge table", held: " ENGINE=MERGE", options: "    engine: MRG_MYISAM\n", want: "MRG_MYISAM"},
		{name: "no engine declared", held: " ENGINE=MyISAM", want: "MYISAM"},
		{name: "the target's own engine",
			options: "    engine: MyISAM\n    platform:\n      mysql: {engine: InnoDB}\n      mariadb: {engine: InnoDB}\n", want: "INNODB"},
	}
	for _, server := range engineServers {
		for _, test := range tests {
			t.Run(server.name+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)
				scratch := newMySQLFamilyScratch(c, server.engine)
				name, target := scratch.builtFrom(c, "CREATE TABLE t (id int PRIMARY KEY)"+test.held+";\n")
				path := writeDeclaredSchemaFile(c, "schema.yaml", engineYAML(test.options))

				compared := runPtahIn(c, "schema", "apply", "--db-url", target, "--schema-file", path, "--auto-approve")

				c.Assert(compared.ExitCode, qt.Equals, 0, historyComment(compared))
				c.Assert(compared.Stdout, qt.Contains, "Schema is synced")
				c.Assert(compared.Stderr, qt.Not(qt.Contains), "ENGINE")
				c.Assert(storedEngine(c, mySQLDSNForDatabase(c, scratch.adminDSN, name)), qt.Equals, test.want)
			})
		}
	}
}
