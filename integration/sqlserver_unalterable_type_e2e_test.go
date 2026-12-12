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

// TestCompatSQLServerFileUnalterableType_FailurePath applies a SQL file that
// changes a column in a way SQL Server refuses after the plan has started:
// measured on SQL Server 2025, an ALTER COLUMN to a rowversion fails with
// Msg 4927, and so does one of an ntext column to text. The plan stops before
// its first statement, names the remedy, and the column keeps its type
// (stokaro/ptah#7503). The int column is empty: over a row, the refusal of a
// conversion to a type Ptah reads no values of comes first.
func TestCompatSQLServerFileUnalterableType_FailurePath(t *testing.T) {
	tests := []struct {
		name     string
		held     string
		setup    []string
		declared string
		want     string
	}{
		{name: "int to rowversion", held: "int", setup: []string{"CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n int NULL)"},
			declared: "rowversion",
			want: "dbo.t.n holds integer and is declared rowversion, and SQL Server refuses to change a column to a rowversion " +
				"with Msg 4927; add a rowversion column and drop this one in its place"},
		{name: "ntext to text", held: "ntext", setup: []string{
			"CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n ntext NULL)", "INSERT INTO dbo.t VALUES (1, N'ab')",
		}, declared: "text",
			want: "dbo.t.n holds ntext and is declared text, and SQL Server refuses that change with Msg 4927; " +
				"declare nvarchar(max) in a change of its own first, then text"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := sqlServerTableOf(c, test.setup...)
			dev := sqlServerTableOf(c)

			applied := clirun.Run(c, clirun.Compat, clirun.Options{}, "schema", "apply", "--url", database,
				"--to", sqlServerCompatSchemaFile(c, "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n "+test.declared+" NULL);\n"),
				"--dev-url", dev, "--auto-approve")

			c.Assert(applied.ExitCode, qt.Equals, 1, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
			c.Assert(applied.Stderr, qt.Contains, test.want)
			c.Assert(sqlServerColumnType(c, database), qt.Equals, test.held)
		})
	}
}

// TestSchemaApplySQLServerTimestampOverARowversion_FailurePath applies a native
// schema file declaring a portable timestamp, a DATETIME2, over a rowversion
// column, which the catalog names TIMESTAMP. The comparison plans the change,
// as a comparison of the two files does, and the plan stops before its first
// statement, since SQL Server refuses to change a rowversion column with
// Msg 4928. Compared by the word, the run reported the schema synced
// (stokaro/ptah#7504).
func TestSchemaApplySQLServerTimestampOverARowversion_FailurePath(t *testing.T) {
	c := qt.New(t)
	database := sqlServerTableOf(c, "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n rowversion NOT NULL)",
		"INSERT INTO dbo.t (id) VALUES (1)")
	document := sqlServerSchemaFile(c, "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n timestamp NOT NULL);\n")

	applied := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "apply", "--db-url", database, "--to", document, "--auto-approve")

	c.Assert(applied.ExitCode, qt.Equals, 2, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	c.Assert(applied.Stderr, qt.Contains, "dbo.t.n holds a rowversion, and SQL Server refuses to change the type of a rowversion column with Msg 4928")
	c.Assert(applied.Stdout, qt.Not(qt.Contains), "synced")
	c.Assert(sqlServerColumnType(c, database), qt.Equals, "timestamp")
}

// TestCompatSQLServerFileDatetimeUnderAFrenchLogin_HappyPath is the control
// for the length a datetime needs as text: run by a login whose default
// language is French, a change of a datetime column to varchar(25) keeps the
// French text whole. Under varchar(19), which holds the English text, the
// same run stored janv  1 2020 12:34P (stokaro/ptah#7503).
func TestCompatSQLServerFileDatetimeUnderAFrenchLogin_HappyPath(t *testing.T) {
	c := qt.New(t)
	database := sqlServerTableOf(c, "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n datetime NULL)",
		"INSERT INTO dbo.t VALUES (1, '2020-01-01T12:34:00')")
	dev := sqlServerTableOf(c)
	french := sqlServerLanguageLogin(c, database, "French")

	applied := clirun.Run(c, clirun.Compat, clirun.Options{}, "schema", "apply", "--url", french,
		"--to", sqlServerCompatSchemaFile(c, "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n varchar(25) NULL);\n"),
		"--dev-url", dev, "--auto-approve")

	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	c.Assert(sqlServerColumnType(c, database), qt.Equals, "varchar")
	c.Assert(sqlServerValueText(c, database), qt.Equals, "janv  1 2020 12:34PM")
}

// sqlServerLanguagePassword is the password of the login
// [sqlServerLanguageLogin] creates.
//
// #nosec G101 -- the password of a login the test creates and drops on a test server.
const sqlServerLanguagePassword = "Lang_login_pw_1!"

// sqlServerLanguageLogin creates a login whose default language is language
// and whose user owns the database at database, and answers the URL of the
// database as that login. The login is dropped when the test ends.
func sqlServerLanguageLogin(c *qt.C, database, language string) string {
	c.Helper()
	login := fmt.Sprintf("lang7503_%d", time.Now().UnixNano()%1_000_000_000)
	conn := connectDevDialect(c, database)
	for _, statement := range []string{
		"CREATE LOGIN [" + login + "] WITH PASSWORD = '" + sqlServerLanguagePassword + "', CHECK_POLICY = OFF, DEFAULT_LANGUAGE = " + language,
		"CREATE USER [" + login + "] FOR LOGIN [" + login + "]",
		"ALTER ROLE db_owner ADD MEMBER [" + login + "]",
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
	parsed.User = url.UserPassword(login, sqlServerLanguagePassword)
	return parsed.String()
}
