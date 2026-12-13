//go:build integration

package integration_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// sqlServerEncryptedViewSetup is a table and a view created WITH ENCRYPTION
// over it, whose definition SQL Server answers to no connection.
var sqlServerEncryptedViewSetup = []string{
	"CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n nvarchar(10) NULL)",
	"CREATE VIEW dbo.ve WITH ENCRYPTION AS SELECT id, n FROM dbo.t",
}

// TestSchemaApplySQLServerBesideAnEncryptedView_FailurePath widens dbo.t.n
// in a database that also holds an encrypted view. The comparison cannot tell
// whether the view matches the desired schema, so the run is refused before
// any statement, names the view, and n keeps its 20 bytes.
func TestSchemaApplySQLServerBesideAnEncryptedView_FailurePath(t *testing.T) {
	c := qt.New(t)
	database := sqlServerTableOf(c, sqlServerEncryptedViewSetup...)
	document := sqlServerSchemaFile(c, "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n nvarchar(20) NULL);\n")

	applied := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "apply", "--db-url", database, "--to", document, "--auto-approve")

	c.Assert(applied.ExitCode, qt.Equals, 2, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	c.Assert(applied.Stderr, qt.Contains, "view dbo.ve: it is created WITH ENCRYPTION, and the server answers no definition of it; "+
		"a comparison cannot tell whether the view matches the desired schema, so exclude it from the run")
	c.Assert(sqlServerNVarcharLength(c, database), qt.Equals, 20)
}

// TestSchemaApplySQLServerBesideAnExcludedEncryptedView_HappyPath is the same
// change with the view left out of the run, by name and by pattern. The run
// is then not about the view, and the column is widened to 40 bytes. Refused in the
// reader, the view failed the run before any exclusion applied.
func TestSchemaApplySQLServerBesideAnExcludedEncryptedView_HappyPath(t *testing.T) {
	for _, exclude := range []string{"dbo.ve", "*.ve"} {
		t.Run(exclude, func(t *testing.T) {
			c := qt.New(t)
			database := sqlServerTableOf(c, sqlServerEncryptedViewSetup...)
			document := sqlServerSchemaFile(c, "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n nvarchar(20) NULL);\n")

			applied := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "apply", "--db-url", database, "--to", document,
				"--exclude", exclude, "--auto-approve")

			c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
			c.Assert(sqlServerNVarcharLength(c, database), qt.Equals, 40)
		})
	}
}

// TestCompatSchemaInspectSQLServerBesideAnEncryptedView_HappyPath inspects a
// database holding an encrypted view. Inspection only reports, so it goes on:
// the document carries no statement for the view, which would describe an
// empty one, and a note names it, unless an exclusion leaves it out of the run.
func TestCompatSchemaInspectSQLServerBesideAnEncryptedView_HappyPath(t *testing.T) {
	tests := []struct {
		name  string
		args  []string
		noted bool
	}{
		{name: "the whole database", noted: true},
		{name: "the view left out", args: []string{"--exclude", "dbo.ve"}, noted: false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := sqlServerTableOf(c, sqlServerEncryptedViewSetup...)

			inspected := clirun.Run(c, clirun.Compat, clirun.Options{},
				append([]string{"schema", "inspect", "--url", database, "--format", "{{ sql . }}"}, test.args...)...)

			c.Assert(inspected.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", inspected.Stdout, inspected.Stderr))
			c.Assert(inspected.Stdout, qt.Contains, "CREATE TABLE")
			c.Assert(inspected.Stdout, qt.Not(qt.Contains), "VIEW")
			c.Assert(strings.Contains(inspected.Stderr, "dbo.ve: it is created WITH ENCRYPTION"), qt.Equals, test.noted)
		})
	}
}

// TestDropAllSQLServerBesideAnEncryptedView_HappyPath drops the tables of a
// database holding an encrypted view. A drop needs no view definition, so it
// goes on, and the table is gone. Refused in the reader, the view failed the
// drop before it read anything else.
func TestDropAllSQLServerBesideAnEncryptedView_HappyPath(t *testing.T) {
	c := qt.New(t)
	database := sqlServerTableOf(c, sqlServerEncryptedViewSetup...)

	dropped := runPtahIn(c, "db", "drop-all", "--db-url", database, "--auto-approve")

	c.Assert(dropped.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", dropped.Stdout, dropped.Stderr))
	c.Assert(readCaseOnlyFact(c, database, "SELECT CONVERT(nvarchar(10), COUNT(*)) FROM sys.tables WHERE name = N't'"), qt.Equals, "0")
}

// TestDBReadSQLServerRefusesAFunctionItCannotRead_FailurePath reads a
// database as a principal that may execute a function and holds no VIEW
// DEFINITION on it. sys.sql_modules answers no definition, and the read names
// the permission it needs rather than reporting the function as encrypted.
func TestDBReadSQLServerRefusesAFunctionItCannotRead_FailurePath(t *testing.T) {
	c := qt.New(t)
	database := sqlServerTableOf(c, "CREATE FUNCTION dbo.f() RETURNS int AS BEGIN RETURN 1; END")
	reader := sqlServerLogin(c, database, "", "GRANT EXECUTE ON dbo.f TO [%[1]s]")

	read := runPtahIn(c, "db", "read", "--db-url", reader)

	c.Assert(read.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", read.Stdout, read.Stderr))
	c.Assert(read.Stderr, qt.Contains, "sqlserver function dbo.f: the connection lacks VIEW DEFINITION on it, so the server "+
		"answers no definition of it; grant VIEW DEFINITION on it to read the schema")
	c.Assert(read.Stderr, qt.Not(qt.Contains), "ENCRYPTION")
}
