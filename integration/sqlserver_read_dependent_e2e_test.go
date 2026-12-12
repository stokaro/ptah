//go:build integration

package integration_test

import (
	"context"
	"fmt"
	"net/url"
	"testing"
	"time"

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
// dependent, and n keeps its type (stokaro/ptah#7436). The WHERE of filtered
// statistics and a function created WITH SCHEMABINDING block the change the
// same way (stokaro/ptah#7487, stokaro/ptah#7493).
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
		{
			name: "a longer nvarchar under an encrypted schema-bound view in another schema",
			setup: []string{
				"CREATE TABLE dbo.t (id int PRIMARY KEY, n nvarchar(10) NULL)",
				"CREATE SCHEMA rpt",
				"CREATE VIEW rpt.v WITH ENCRYPTION, SCHEMABINDING AS SELECT id, n FROM dbo.t",
			},
			document: "CREATE TABLE dbo.t (id int PRIMARY KEY, n nvarchar(20) NULL);\n",
			want:     `cannot change while schema-bound view "rpt.v" depends on it`,
			held:     "nvarchar",
		},
		{
			name: "a longer nvarchar under the filter of statistics",
			setup: []string{
				"CREATE TABLE dbo.t (id int PRIMARY KEY, n nvarchar(10) NULL)",
				"CREATE STATISTICS st_f ON dbo.t (id) WHERE n > N'a'",
			},
			document: "CREATE TABLE dbo.t (id int PRIMARY KEY, n nvarchar(20) NULL);\n",
			want:     `cannot change while filtered statistics "st_f" depends on it`,
			held:     "nvarchar",
		},
		{
			name: "a longer nvarchar under a schema-bound function",
			setup: []string{
				"CREATE TABLE dbo.t (id int PRIMARY KEY, n nvarchar(10) NULL)",
				"CREATE FUNCTION dbo.f() RETURNS TABLE WITH SCHEMABINDING AS RETURN SELECT id, n FROM dbo.t",
			},
			document: "CREATE TABLE dbo.t (id int PRIMARY KEY, n nvarchar(20) NULL);\n",
			want:     `cannot change while schema-bound function "dbo.f" depends on it`,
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
func sqlServerNVarcharLength(c *qt.C, database string) int {
	c.Helper()
	var length int
	c.Assert(connectDevDialect(c, database).QueryRowContext(c.Context(),
		"SELECT max_length FROM sys.columns WHERE object_id = OBJECT_ID(N'dbo.t') AND name = N'n'").Scan(&length), qt.IsNil)
	return length
}

// sqlServerStaleViews are views without SCHEMABINDING whose table lost a
// column they read, in dbo and in another schema, beside a schema-bound view
// of dbo.t.n. SQL Server keeps such a view, and resolving its references
// fails with Msg 207 and Msg 2020.
var sqlServerStaleViews = []string{
	"CREATE TABLE dbo.t (id int PRIMARY KEY, n nvarchar(10) NULL)",
	"CREATE VIEW dbo.v WITH SCHEMABINDING AS SELECT id, n FROM dbo.t",
	"CREATE TABLE dbo.t2 (x int NULL, y int NULL)",
	"CREATE VIEW dbo.v2 AS SELECT x, y FROM dbo.t2",
	"ALTER TABLE dbo.t2 DROP COLUMN y",
	"CREATE SCHEMA rpt",
	"CREATE TABLE rpt.s (a int NULL, b int NULL)",
	"CREATE VIEW rpt.v3 AS SELECT a, b FROM rpt.s",
	"ALTER TABLE rpt.s DROP COLUMN b",
}

// TestDBReadSQLServerBesideAStaleView_HappyPath reads a database holding a
// view whose table lost a column it reads, as the owner and as a principal
// holding VIEW DEFINITION only. The read of column dependents resolves the
// references of schema-bound modules alone, so the stale views do not fail
// it, and a read scoped to dbo is not failed by the one in rpt. Resolving the
// references of every view failed every read of such a database with Msg 207
// (stokaro/ptah#7436).
func TestDBReadSQLServerBesideAStaleView_HappyPath(t *testing.T) {
	c := qt.New(t)
	database := sqlServerTableOf(c, sqlServerStaleViews...)
	reader := sqlServerDefinitionReader(c, database)

	asOwner := runPtahIn(c, "db", "read", "--db-url", database, "--schemas", "dbo,rpt")
	asReader := runPtahIn(c, "db", "read", "--db-url", reader, "--schemas", "dbo")

	c.Assert(asOwner.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", asOwner.Stdout, asOwner.Stderr))
	c.Assert(asOwner.Stdout, qt.Contains, "t2")
	c.Assert(asReader.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", asReader.Stdout, asReader.Stderr))
	c.Assert(asReader.Stdout, qt.Contains, "t2")
}

// TestSchemaApplySQLServerBesideAStaleView_FailurePath changes dbo.t.n under
// its schema-bound view in a database that also holds stale views, as the
// owner and as a principal holding VIEW DEFINITION only. Both reads record the
// bound view, so both refuse the change and name it.
func TestSchemaApplySQLServerBesideAStaleView_FailurePath(t *testing.T) {
	c := qt.New(t)
	database := sqlServerTableOf(c, sqlServerStaleViews...)
	reader := sqlServerDefinitionReader(c, database)
	document := sqlServerSchemaFile(c, "CREATE TABLE dbo.t (id int PRIMARY KEY, n nvarchar(20) NULL);\n"+
		"CREATE VIEW dbo.v WITH SCHEMABINDING AS SELECT id, n FROM dbo.t;\n")

	asOwner := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "apply", "--db-url", database, "--to", document, "--auto-approve")
	asReader := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "apply", "--db-url", reader, "--to", document, "--auto-approve")

	c.Assert(asOwner.ExitCode, qt.Not(qt.Equals), 0)
	c.Assert(asOwner.Stderr, qt.Contains, `cannot change while schema-bound view "dbo.v" depends on it`)
	c.Assert(asReader.ExitCode, qt.Not(qt.Equals), 0)
	c.Assert(asReader.Stderr, qt.Contains, `cannot change while schema-bound view "dbo.v" depends on it`)
	c.Assert(sqlServerColumnType(c, database), qt.Equals, "nvarchar")
	c.Assert(sqlServerNVarcharLength(c, database), qt.Equals, 20)
}

// sqlServerReaderPassword is the password of the login
// [sqlServerDefinitionReader] creates.
//
// #nosec G101 -- the password of a login the test creates and drops on a test server.
const sqlServerReaderPassword = "Rd_viewdef_pw_1!"

// sqlServerDefinitionReader creates a login whose user in the database at
// database holds VIEW DEFINITION and nothing else, and answers the URL of the
// database as that login. The login is dropped when the test ends.
func sqlServerDefinitionReader(c *qt.C, database string) string {
	c.Helper()
	login := fmt.Sprintf("rd7436_%d", time.Now().UnixNano()%1_000_000_000)
	conn := connectDevDialect(c, database)
	for _, statement := range []string{
		"CREATE LOGIN [" + login + "] WITH PASSWORD = '" + sqlServerReaderPassword + "', CHECK_POLICY = OFF",
		"CREATE USER [" + login + "] FOR LOGIN [" + login + "]",
		"GRANT VIEW DEFINITION TO [" + login + "]",
	} {
		_, err := conn.ExecContext(c.Context(), statement)
		c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
	}
	c.Cleanup(func() {
		_, err := conn.ExecContext(context.Background(), "DROP LOGIN ["+login+"]")
		c.Check(err, qt.IsNil)
	})
	parsed, err := url.Parse(database)
	c.Assert(err, qt.IsNil)
	parsed.User = url.UserPassword(login, sqlServerReaderPassword)
	return parsed.String()
}

// TestDBReadSQLServerRefusesAnUnreadableView_FailurePath reads a database
// holding a view whose definition the server does not answer: one created
// WITH ENCRYPTION, and one the connection may select from but lacks VIEW
// DEFINITION on. The read refuses each and names it. Scanned as a string, the
// NULL definition failed every read of the database with a scan error, and
// read as an empty view it would be dropped or replaced by a plan
// (stokaro/ptah#7505).
func TestDBReadSQLServerRefusesAnUnreadableView_FailurePath(t *testing.T) {
	c := qt.New(t)
	database := sqlServerTableOf(c,
		"CREATE TABLE dbo.t (id int PRIMARY KEY, n nvarchar(10) NULL)",
		"CREATE VIEW dbo.ve WITH ENCRYPTION AS SELECT id, n FROM dbo.t",
	)

	read := runPtahIn(c, "db", "read", "--db-url", database)

	c.Assert(read.ExitCode, qt.Equals, 2, qt.Commentf("stdout:\n%s\nstderr:\n%s", read.Stdout, read.Stderr))
	c.Assert(read.Stderr, qt.Contains, "sqlserver view dbo.ve is created WITH ENCRYPTION, and the server answers no definition of it")
}

// TestDBReadSQLServerRefusesAViewItCannotRead_FailurePath reads a database as
// a principal that may select from a view and holds no VIEW DEFINITION on it.
// The server answers no definition, and the read names the permission it needs
// rather than reporting the view as encrypted (stokaro/ptah#7505).
func TestDBReadSQLServerRefusesAViewItCannotRead_FailurePath(t *testing.T) {
	c := qt.New(t)
	database := sqlServerTableOf(c,
		"CREATE TABLE dbo.t (id int PRIMARY KEY, n nvarchar(10) NULL)",
		"CREATE VIEW dbo.vp AS SELECT id, n FROM dbo.t",
	)
	reader := sqlServerSelectingLogin(c, database, "dbo.vp")

	read := runPtahIn(c, "db", "read", "--db-url", reader)

	c.Assert(read.ExitCode, qt.Equals, 2, qt.Commentf("stdout:\n%s\nstderr:\n%s", read.Stdout, read.Stderr))
	c.Assert(read.Stderr, qt.Contains, "sqlserver view dbo.vp: the connection cannot read its definition; grant VIEW DEFINITION on it")
}

// sqlServerSelectingLogin creates a login whose user in the database at
// database holds SELECT on object and nothing else, and answers the URL of the
// database as that login. The login is dropped when the test ends.
func sqlServerSelectingLogin(c *qt.C, database, object string) string {
	c.Helper()
	login := fmt.Sprintf("sel7505_%d", time.Now().UnixNano()%1_000_000_000)
	conn := connectDevDialect(c, database)
	for _, statement := range []string{
		"CREATE LOGIN [" + login + "] WITH PASSWORD = '" + sqlServerReaderPassword + "', CHECK_POLICY = OFF",
		"CREATE USER [" + login + "] FOR LOGIN [" + login + "]",
		"GRANT SELECT ON " + object + " TO [" + login + "]",
	} {
		_, err := conn.ExecContext(c.Context(), statement)
		c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
	}
	c.Cleanup(func() {
		_, err := conn.ExecContext(context.Background(), "DROP LOGIN ["+login+"]")
		c.Check(err, qt.IsNil)
	})
	parsed, err := url.Parse(database)
	c.Assert(err, qt.IsNil)
	parsed.User = url.UserPassword(login, sqlServerReaderPassword)
	return parsed.String()
}
