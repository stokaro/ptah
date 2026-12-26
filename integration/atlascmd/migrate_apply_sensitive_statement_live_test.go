//go:build integration

package atlas_test

import (
	"bytes"
	"database/sql"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	mysqldriver "github.com/go-sql-driver/mysql"
	_ "github.com/jackc/pgx/v5/stdlib" // registers the pgx driver for database/sql

	"ptah.run/internal/cli/atlas"
	"ptah.run/internal/dbtarget"
)

// A server that refuses a statement quotes a part of it, and which part is the
// server's choice: PostgreSQL the token it stopped at, MySQL the text from there
// on, cut after eighty characters. A statement marked `-- atlas:sensitive` runs
// here with a mistake that makes each of them quote the password, outside a
// transaction, so the revision row keeps the failure.
func applySensitive(c *qt.C, dbURL, statement string, flags ...string) (string, error) {
	c.Helper()
	dir := writeHashedLayoutDirectory(c, "atlas", map[string]string{
		"20240901000000_role.sql": "CREATE TABLE before_role (id int);\n\n-- atlas:sensitive\n" + statement + ";\n",
	})
	cmd := atlas.NewCompatCommand("atlas")
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs(append([]string{"migrate", "apply", "--dir", "file://" + dir, "--url", dbURL, "--tx-mode", "none"}, flags...))
	err := cmd.Execute()
	// The JSON document escapes the quotes of a statement.
	return strings.ReplaceAll(out.String(), `\"`, `"`), err
}

// sensitiveReports are the flags of the default report and of the JSON document.
var sensitiveReports = map[string][]string{
	"text": nil,
	"json": {"--format", "{{ json . }}"},
}

func TestMigrateApplySensitiveStatementPostgreSQLLive(t *testing.T) {
	tests := []struct{ name, word, statement, shown, answer string }{
		{
			name: "where it stopped", word: "s3cr%et/p@ss word",
			statement: `ALTER ROLE "api_user" SET PASSWORD 's3cr%et/p@ss word'`, shown: `ALTER ROLE "api_user" SET PASSWORD ***;`,
			answer: `ERROR: syntax error at or near "'***'" (SQLSTATE 42601)`,
		},
		{
			name: "the value alone", word: "Hunter2Sup3r",
			statement: `INSERT INTO before_role VALUES ('Hunter2Sup3r')`, shown: "INSERT INTO before_role VALUES (***);",
			answer: `ERROR: invalid input syntax for type integer: "***" (SQLSTATE 22P02)`,
		},
		{
			name: "a role that does not exist", word: "x9",
			statement: `ALTER ROLE "ptah_no_such_role" PASSWORD 'x9'`, shown: `ALTER ROLE "ptah_no_such_role" PASSWORD ***;`,
			answer: `ERROR: role "ptah_no_such_role" does not exist (SQLSTATE 42704)`,
		},
		{
			name: "a password in double quotes", word: "Hunter2Sup3r",
			statement: `ALTER ROLE ptah_no_such_role PASSWORD "Hunter2Sup3r"`, shown: `ALTER ROLE ptah_no_such_role PASSWORD ***;`,
			answer: `ERROR: syntax error at or near ""***"" (SQLSTATE 42601)`,
		},
		{
			name: "a password without quotes", word: "Hunter2Sup3r",
			statement: `ALTER ROLE ptah_no_such_role PASSWORD Hunter2Sup3r`, shown: `ALTER ROLE ptah_no_such_role PASSWORD ***;`,
			answer: `ERROR: syntax error at or near "***" (SQLSTATE 42601)`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			for _, flags := range sensitiveReports {
				c := qt.New(t)
				dbURL := newCleanGateDatabase(c, dbtarget.URL(c, dbtarget.PostgreSQL), nil)
				db, err := sql.Open("pgx", dbURL)
				c.Assert(err, qt.IsNil)
				c.Cleanup(func() { c.Check(db.Close(), qt.IsNil) })

				out, err := applySensitive(c, dbURL, test.statement, flags...)

				c.Assert(err, qt.IsNotNil)
				c.Assert(err.Error(), qt.Contains, test.answer)
				c.Assert(err.Error(), qt.Not(qt.Contains), test.word)
				c.Assert(out, qt.Contains, test.shown)
				c.Assert(out, qt.Not(qt.Contains), test.word)
				var failure, statement string
				c.Assert(db.QueryRowContext(c.Context(),
					"SELECT error, error_stmt FROM atlas_schema_revisions.atlas_schema_revisions WHERE version = '20240901000000'",
				).Scan(&failure, &statement), qt.IsNil)
				c.Assert(failure, qt.Equals, test.answer)
				c.Assert(statement, qt.Equals, test.shown)
			}
		})
	}
}

func TestMigrateApplySensitiveStatementMySQLLive(t *testing.T) {
	// Longer than what MySQL quotes of a statement, so the server cuts it.
	word := "s3cr%et/p@ss word" + strings.Repeat("-Zq7", 25)
	for report, flags := range sensitiveReports {
		t.Run(report, func(t *testing.T) {
			c := qt.New(t)
			dbURL := createSkipMySQLDatabase(c, dbtarget.URL(t, dbtarget.MySQLAdmin), "ptah8415_sensitive")
			config, err := mysqldriver.ParseDSN(dbtarget.DriverDSN(c, dbtarget.MySQLAdmin))
			c.Assert(err, qt.IsNil)
			config.DBName = skipMySQLDatabaseName(c, dbURL)
			db, err := sql.Open("mysql", config.FormatDSN())
			c.Assert(err, qt.IsNil)
			c.Cleanup(func() { c.Check(db.Close(), qt.IsNil) })

			out, err := applySensitive(c, dbURL, "CREATE USER 'ptah8415'@'%' IDENTIFIED BI '"+word+"'", flags...)

			c.Assert(err, qt.ErrorMatches, `(?s).*Error 1064 \(42000\): You have an error in your SQL syntax; .* near 'BI .*`)
			c.Assert(out, qt.Contains, "CREATE USER 'ptah8415'@'%' IDENTIFIED BI ***")
			var failure, statement string
			c.Assert(db.QueryRowContext(c.Context(),
				"SELECT error, error_stmt FROM atlas_schema_revisions WHERE version = '20240901000000'",
			).Scan(&failure, &statement), qt.IsNil)
			c.Assert(statement, qt.Equals, "CREATE USER 'ptah8415'@'%' IDENTIFIED BI ***;")
			c.Assert(failure, qt.Matches, `Error 1064 \(42000\): .* near 'BI \*\*\*' at line 1`)
			for _, text := range []string{out, err.Error(), failure} {
				c.Assert(text, qt.Not(qt.Contains), "s3cr")
				c.Assert(text, qt.Not(qt.Contains), "Zq7")
			}
		})
	}
}
