//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// TestSchemaApplyRefusesASQLServerColumnChangeUnderAReadDependent_FailurePath
// applies a schema file that changes n under statistics made with CREATE
// STATISTICS, or under a view created WITH SCHEMABINDING, whether the file
// keeps the view or leaves it out. SQL Server answers the ALTER COLUMN with
// error 5074 while either stands, a longer nvarchar under the view included.
// The plan models no statistics, and drops a view the file leaves out after
// the column changes, so it is refused before any statement runs, naming the
// dependent, and n keeps its type (stokaro/ptah#7436).
func TestSchemaApplyRefusesASQLServerColumnChangeUnderAReadDependent_FailurePath(t *testing.T) {
	tests := []struct {
		name     string
		setup    []string
		document string
		want     string
		held     string
	}{
		{
			name:     "int to bigint under statistics",
			setup:    []string{"CREATE TABLE dbo.t (id int PRIMARY KEY, n int NULL)", "CREATE STATISTICS st_n ON dbo.t (n)"},
			document: "CREATE TABLE dbo.t (id int PRIMARY KEY, n bigint NULL);\n",
			want: `the type, collation or nullability of column "n" of table "dbo.t" cannot change while statistics "st_n" depends on it: ` +
				`SQL Server refuses the ALTER COLUMN with error 5074; drop the statistics in a change of its own first`,
			held: "int",
		},
		{
			name:     "NULL to NOT NULL under statistics",
			setup:    []string{"CREATE TABLE dbo.t (id int PRIMARY KEY, n int NULL)", "CREATE STATISTICS st_n ON dbo.t (n)"},
			document: "CREATE TABLE dbo.t (id int PRIMARY KEY, n int NOT NULL);\n",
			want:     `cannot change while statistics "st_n" depends on it`,
			held:     "int",
		},
		{
			name: "a longer nvarchar under a schema-bound view",
			setup: []string{
				"CREATE TABLE dbo.t (id int PRIMARY KEY, n nvarchar(10) NULL)",
				"CREATE VIEW dbo.v WITH SCHEMABINDING AS SELECT id, n FROM dbo.t",
			},
			document: "CREATE TABLE dbo.t (id int PRIMARY KEY, n nvarchar(20) NULL);\n" +
				"CREATE VIEW dbo.v WITH SCHEMABINDING AS SELECT id, n FROM dbo.t;\n",
			want: `cannot change while schema-bound view "dbo.v" depends on it`,
			held: "nvarchar",
		},
		{
			name: "a longer nvarchar under a schema-bound view the file leaves out",
			setup: []string{
				"CREATE TABLE dbo.t (id int PRIMARY KEY, n nvarchar(10) NULL)",
				"CREATE VIEW dbo.v WITH SCHEMABINDING AS SELECT id, n FROM dbo.t",
			},
			document: "CREATE TABLE dbo.t (id int PRIMARY KEY, n nvarchar(20) NULL);\n",
			want:     `cannot change while schema-bound view "dbo.v" depends on it`,
			held:     "nvarchar",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := sqlServerTableOf(c, test.setup...)
			document := sqlServerSchemaFile(c, test.document)

			run := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "apply", "--db-url", database, "--to", document, "--auto-approve")

			c.Assert(run.ExitCode, qt.Not(qt.Equals), 0)
			c.Assert(run.Stderr, qt.Contains, test.want)
			c.Assert(sqlServerColumnType(c, database), qt.Equals, test.held)
		})
	}
}

// TestSchemaApplyChangesASQLServerColumnBesideAReadDependent_HappyPath applies
// the changes SQL Server takes beside statistics or a schema-bound view,
// measured on SQL Server 2025: a longer nvarchar under statistics, and a
// change of a column the view does not read. n takes the declared type.
func TestSchemaApplyChangesASQLServerColumnBesideAReadDependent_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		setup    []string
		document string
	}{
		{
			name:     "a longer nvarchar under statistics",
			setup:    []string{"CREATE TABLE dbo.t (id int PRIMARY KEY, n nvarchar(10) NULL)", "CREATE STATISTICS st_n ON dbo.t (n)"},
			document: "CREATE TABLE dbo.t (id int PRIMARY KEY, n nvarchar(20) NULL);\n",
		},
		{
			name: "a column a schema-bound view does not read",
			setup: []string{
				"CREATE TABLE dbo.t (id int PRIMARY KEY, n nvarchar(10) NULL)",
				"CREATE VIEW dbo.v WITH SCHEMABINDING AS SELECT id FROM dbo.t",
			},
			document: "CREATE TABLE dbo.t (id int PRIMARY KEY, n nvarchar(20) NULL);\n" +
				"CREATE VIEW dbo.v WITH SCHEMABINDING AS SELECT id FROM dbo.t;\n",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := sqlServerTableOf(c, test.setup...)
			document := sqlServerSchemaFile(c, test.document)

			run := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "apply", "--db-url", database, "--to", document, "--auto-approve")

			c.Assert(run.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", run.Stdout, run.Stderr))
			c.Assert(sqlServerColumnType(c, database), qt.Equals, "nvarchar")
			c.Assert(sqlServerNVarcharLength(c, database), qt.Equals, 40)
		})
	}
}

// sqlServerNVarcharLength answers the length of dbo.t.n in bytes.
func sqlServerNVarcharLength(c *qt.C, url string) int {
	c.Helper()
	var length int
	c.Assert(connectDevDialect(c, url).QueryRowContext(c.Context(),
		"SELECT max_length FROM sys.columns WHERE object_id = OBJECT_ID(N'dbo.t') AND name = N'n'").Scan(&length), qt.IsNil)
	return length
}
