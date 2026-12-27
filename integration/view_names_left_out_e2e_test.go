//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
)

// TestViewWithUnwritableColumnNamesE2E holds a view whose query cannot take the
// names of its column list. The run names the view and compares the rest of the
// database: it creates the table a file adds and leaves the view alone.
func TestViewWithUnwritableColumnNamesE2E(t *testing.T) {
	tests := []struct{ dialect, view string }{
		{dialect: "sqlite", view: "CREATE VIEW v (n) AS SELECT * FROM t"},
		{dialect: "mysql", view: "CREATE VIEW v (n) AS VALUES ROW(1), ROW(2)"},
		{dialect: "sqlserver", view: "CREATE VIEW v (n) AS WITH c AS (SELECT 1 AS x) (SELECT x FROM c) UNION ALL SELECT 2 AS y"},
	}
	for _, test := range tests {
		t.Run(test.dialect, func(t *testing.T) {
			c := qt.New(t)
			database := viewFixtureDatabase(c, test.dialect)
			conn, err := dbschema.ConnectToDatabase(c.Context(), database)
			c.Assert(err, qt.IsNil)
			defer dbschema.CloseAndWarn(conn)
			_, err = conn.ExecContext(c.Context(), "CREATE TABLE t (id INTEGER NOT NULL PRIMARY KEY)")
			c.Assert(err, qt.IsNil)
			_, err = conn.ExecContext(c.Context(), test.view)
			c.Assert(err, qt.IsNil)

			described := runPtahIn(c, "schema", "inspect", "--db-url", database, "--format", "sql")
			c.Assert(described.ExitCode, qt.Equals, 0, historyComment(described))
			c.Assert(described.Stderr, qt.Contains, "view column list")
			file := sqlServerSchemaFile(c, described.Stdout+"\nCREATE TABLE w (id INTEGER NOT NULL PRIMARY KEY);\n")

			applied := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file", file, "--auto-approve")
			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			c.Assert(applied.Stdout, qt.Not(qt.Contains), "VIEW")
			c.Assert(applied.Stderr, qt.Contains, "view column list")
			for _, name := range []string{"t", "w"} {
				_, err = conn.ExecContext(c.Context(), "INSERT INTO "+name+" (id) VALUES (1)")
				c.Assert(err, qt.IsNil)
			}
		})
	}
}
