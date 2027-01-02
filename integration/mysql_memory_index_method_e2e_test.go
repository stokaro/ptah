//go:build integration

package integration_test

import (
	"database/sql"
	"testing"

	qt "github.com/frankban/quicktest"
)

// indexMethods is the INDEX_TYPE of each index of table t in the database dsn
// names, as "<index>=<type>" in order of the names.
func indexMethods(c *qt.C, dsn string) string {
	c.Helper()
	conn, err := sql.Open("mysql", dsn)
	c.Assert(err, qt.IsNil)
	defer func() { c.Check(conn.Close(), qt.IsNil) }()
	var methods string
	c.Assert(conn.QueryRowContext(c.Context(),
		"SELECT GROUP_CONCAT(INDEX_NAME, '=', INDEX_TYPE ORDER BY INDEX_NAME SEPARATOR ' ') FROM information_schema.STATISTICS "+
			"WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 't'").Scan(&methods), qt.IsNil)
	return methods
}

// methodFile is table t of engine, whose primary key, index and unique key
// each ask for the method clause names.
func methodFile(engine, clause string) string {
	return "CREATE TABLE t (id int NOT NULL, a int, b int, PRIMARY KEY (id) " + clause + ", KEY k (a) " + clause +
		", UNIQUE KEY u (b) " + clause + ") ENGINE=" + engine + ";\n"
}

// A MEMORY table keeps the method of its indexes on both servers. An index, a
// unique key and a primary key that ask for HASH over BTREE ones are built
// again with it, and the next comparison is synced.
func TestSchemaApplyRebuildsAMemoryIndexForItsMethodE2E(t *testing.T) {
	for _, server := range engineServers {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, server.engine)
			name, target := scratch.builtFrom(c, methodFile("MEMORY", "USING BTREE"))
			dsn := mySQLDSNForDatabase(c, scratch.adminDSN, name)
			c.Assert(indexMethods(c, dsn), qt.Equals, "k=BTREE PRIMARY=BTREE u=BTREE")
			apply := []string{"schema", "apply", "--db-url", target, "--auto-approve", "--schema-file", writeKeyFile(c, methodFile("MEMORY", "USING HASH"))}

			applied := runPtahIn(c, apply...)

			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			c.Assert(indexMethods(c, dsn), qt.Equals, "k=HASH PRIMARY=HASH u=HASH")
			again := runPtahIn(c, apply...)
			c.Assert(again.ExitCode, qt.Equals, 0, historyComment(again))
			c.Assert(again.Stdout, qt.Contains, "Schema is synced")
		})
	}
}

// A table that already answers the file is synced, whatever the method says:
// MEMORY with no method asked for takes HASH, and MySQL builds BTREE on an
// engine that has no other method. The file builds the table the comparison
// reads, so each row is what the server makes of its own statement.
func TestSchemaApplyAnIndexMethodTheServerChoseIsSyncedE2E(t *testing.T) {
	tests := []struct{ name, engine, held, declared string }{
		{name: "MEMORY, no method", engine: "MEMORY"},
		{name: "MEMORY, HASH", engine: "MEMORY", held: "USING HASH", declared: "USING HASH"},
		{name: "MEMORY, HASH against no method", engine: "MEMORY", held: "USING HASH"},
		{name: "MEMORY, BTREE against no method", engine: "MEMORY", held: "USING BTREE"},
		{name: "InnoDB, HASH", engine: "InnoDB", held: "USING HASH", declared: "USING HASH"},
		{name: "MyISAM, HASH", engine: "MyISAM", held: "USING HASH", declared: "USING HASH"},
	}
	for _, server := range engineServers {
		for _, test := range tests {
			t.Run(server.name+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)
				scratch := newMySQLFamilyScratch(c, server.engine)
				_, target := scratch.builtFrom(c, methodFile(test.engine, test.held))

				compared := runPtahIn(c, "schema", "apply", "--db-url", target, "--auto-approve",
					"--schema-file", writeKeyFile(c, methodFile(test.engine, test.declared)))

				c.Assert(compared.ExitCode, qt.Equals, 0, historyComment(compared))
				c.Assert(compared.Stdout, qt.Contains, "Schema is synced")
			})
		}
	}
}

// A MEMORY table described by a read plans nothing against the database it was
// read from, with either method.
func TestReadingAMemoryTableIsSyncedE2E(t *testing.T) {
	for _, server := range engineServers {
		for _, method := range []string{"USING HASH", "USING BTREE"} {
			t.Run(server.name+"/"+method, func(t *testing.T) {
				c := qt.New(t)
				scratch := newMySQLFamilyScratch(c, server.engine)
				_, target := scratch.builtFrom(c, methodFile("MEMORY", method))

				read := runPtahIn(c, "db", "read", "--db-url", target)
				c.Assert(read.ExitCode, qt.Equals, 0, historyComment(read))
				c.Assert(read.Stdout, qt.Contains, "ENGINE=MEMORY")
				compared := runPtahIn(c, "schema", "apply", "--db-url", target, "--auto-approve", "--schema-file", writeKeyFile(c, read.Stdout))

				c.Assert(compared.ExitCode, qt.Equals, 0, historyComment(compared))
				c.Assert(compared.Stdout, qt.Contains, "Schema is synced")
				c.Assert(compared.Stderr, qt.Not(qt.Contains), "warning")
			})
		}
	}
}
