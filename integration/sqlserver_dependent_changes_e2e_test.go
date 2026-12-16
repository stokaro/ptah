//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

func TestSQLServerDependentChangesRoundTrip_HappyPath(t *testing.T) {
	tests := []struct {
		name   string
		before []string
		after  string
	}{
		{
			name: "drop schema-bound readers before widening a column",
			before: []string{
				"CREATE TABLE dbo.t (id int CONSTRAINT t_pk PRIMARY KEY, n nvarchar(10) NULL)",
				"CREATE VIEW dbo.v WITH SCHEMABINDING AS SELECT id, n FROM dbo.t",
				"CREATE VIEW dbo.w WITH SCHEMABINDING AS SELECT id, n FROM dbo.v",
			},
			after: "CREATE TABLE dbo.t (id int CONSTRAINT t_pk PRIMARY KEY, n nvarchar(20) NULL);",
		},
		{
			name: "rename keys in dependency order",
			before: []string{
				"CREATE TABLE dbo.u (id int CONSTRAINT a_pk PRIMARY KEY)",
				"CREATE TABLE dbo.v (id int CONSTRAINT b_pk PRIMARY KEY)",
				"CREATE TABLE dbo.w (id int CONSTRAINT c_pk PRIMARY KEY)",
			},
			after: "CREATE TABLE dbo.u (id int CONSTRAINT d_pk PRIMARY KEY);\n" +
				"CREATE TABLE dbo.v (id int CONSTRAINT a_pk PRIMARY KEY);\n" +
				"CREATE TABLE dbo.w (id int CONSTRAINT b_pk PRIMARY KEY);",
		},
		{
			name: "replace a unique key across a column type change",
			before: []string{
				"CREATE TABLE dbo.t (id int CONSTRAINT t_pk PRIMARY KEY, n int NULL CONSTRAINT old_uq UNIQUE)",
			},
			after: "CREATE TABLE dbo.t (id int CONSTRAINT t_pk PRIMARY KEY, n bigint NULL CONSTRAINT new_uq UNIQUE);",
		},
		{
			name: "remove a unique key across a column type change",
			before: []string{
				"CREATE TABLE dbo.t (id int CONSTRAINT t_pk PRIMARY KEY, n int NULL CONSTRAINT old_uq UNIQUE)",
			},
			after: "CREATE TABLE dbo.t (id int CONSTRAINT t_pk PRIMARY KEY, n bigint NULL);",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := sqlServerTableOf(c, test.before...)
			before := sqlServerSchemaFile(c, strings.Join(test.before, ";\n")+";\n")
			after := sqlServerSchemaFile(c, test.after+"\n")
			migrations := filepath.Join(c.TempDir(), "migrations")
			c.Assert(os.MkdirAll(migrations, 0o750), qt.IsNil)

			generated := runPtahIn(c, "migrations", "generate", "--db-url", database, "--schema-file", after,
				"--migrations-dir", migrations, "--name", "change")
			c.Assert(generated.ExitCode, qt.Equals, 0, historyComment(generated))
			up := runPtahIn(c, "migrations", "up", "--db-url", database, "--migrations-dir", migrations, "--allow-destructive")
			c.Assert(up.ExitCode, qt.Equals, 0, historyComment(up))
			assertSQLServerDependencySchemaSynced(c, database, after)
			down := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir(), Stdin: "YES\n"},
				"migrations", "down", "--db-url", database, "--migrations-dir", migrations, "--target", "0")
			c.Assert(down.ExitCode, qt.Equals, 0, historyComment(down))
			assertSQLServerDependencySchemaSynced(c, database, before)
		})
	}
}

func assertSQLServerDependencySchemaSynced(c *qt.C, database, file string) {
	c.Helper()
	plan := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file", file, "--dry-run")
	c.Assert(plan.ExitCode, qt.Equals, 0, historyComment(plan))
	c.Assert(plan.Stdout, qt.Contains, "Schema is synced, no changes to be made.")
}

func TestSQLServerKeyRenameCycle_FailurePath(t *testing.T) {
	c := qt.New(t)
	database := sqlServerTableOf(c,
		"CREATE TABLE dbo.u (id int CONSTRAINT a_pk PRIMARY KEY)",
		"CREATE TABLE dbo.v (id int CONSTRAINT b_pk PRIMARY KEY)",
	)
	file := sqlServerSchemaFile(c, "CREATE TABLE dbo.u (id int CONSTRAINT b_pk PRIMARY KEY);\n"+
		"CREATE TABLE dbo.v (id int CONSTRAINT a_pk PRIMARY KEY);\n")

	plan := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file", file, "--dry-run")

	c.Assert(plan.ExitCode, qt.Not(qt.Equals), 0)
	c.Assert(plan.Stderr, qt.Contains, "part of a name cycle; rename one key to an unused name")
}
