//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
)

// TestSchemaApplyReadsASingleStatementProcedureE2E applies an SQL schema file
// whose procedure body is one statement without BEGIN ... END, as the mysql
// client runs it, and plans again. The server stores the statement as the
// body, and the comparison reads the declared body as that one: the second
// plan is synced, and a target holding another statement takes the declared
// one. The reader refused the file before it connected.
func TestSchemaApplyReadsASingleStatementProcedureE2E(t *testing.T) {
	const schema = "CREATE TABLE t (id int PRIMARY KEY, n int);\n" +
		"CREATE PROCEDURE p_one() SELECT id FROM t;\n" +
		"CREATE PROCEDURE p_header(IN v int) COMMENT 'adds' SQL SECURITY INVOKER INSERT INTO t VALUES (v, v);\n"
	tests := []struct {
		name   string
		target []string
	}{
		{name: "into an empty database", target: []string{"CREATE TABLE t (id int PRIMARY KEY, n int)"}},
		{name: "over other statements", target: []string{
			"CREATE TABLE t (id int PRIMARY KEY, n int)",
			"CREATE PROCEDURE p_one() SELECT n FROM t",
			"CREATE PROCEDURE p_header(IN v int) COMMENT 'adds' SQL SECURITY INVOKER INSERT INTO t VALUES (v, 0)",
		}},
	}
	for _, engine := range storedValueEngines {
		for _, test := range tests {
			t.Run(engine.name+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)
				scratch := newMySQLFamilyScratch(c, engine.engine)
				database, target := scratch.builtOneByOne(c, "oneproc", test.target...)
				file := quotedTextSchemaFile(c, schema)

				applied := runPtahIn(c, "schema", "apply", "--db-url", target, "--schema-file", file, "--auto-approve")
				planned := runPtahIn(c, "schema", "apply", "--db-url", target, "--schema-file", file, "--dry-run")

				c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
				c.Assert(planned.ExitCode, qt.Equals, 0, historyComment(planned))
				c.Assert(planned.Stdout, qt.Contains, "Schema is synced, no changes to be made.", historyComment(planned))
				c.Assert(scratch.routineBodies(c, database), qt.DeepEquals, []string{
					"p_header: INSERT INTO t VALUES (v, v)",
					"p_one: SELECT id FROM t",
				})
			})
		}
	}
}

// routineBodies answers each routine of database with the body the server
// stores, as `name: body`, in name order.
func (s mysqlScratch) routineBodies(c *qt.C, database string) []string {
	c.Helper()
	rows, err := s.admin.QueryContext(c.Context(),
		"SELECT CONCAT(ROUTINE_NAME, ': ', ROUTINE_DEFINITION) FROM information_schema.ROUTINES "+
			"WHERE ROUTINE_SCHEMA = ? ORDER BY ROUTINE_NAME", database)
	c.Assert(err, qt.IsNil)
	defer func() { c.Check(rows.Close(), qt.IsNil) }()
	var bodies []string
	for rows.Next() {
		var body string
		c.Assert(rows.Scan(&body), qt.IsNil)
		bodies = append(bodies, body)
	}
	c.Assert(rows.Err(), qt.IsNil)
	return bodies
}
