//go:build integration

package integration_test

import (
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// wholeServerRoutineCalls are the engines a view calling a routine of its own
// database is applied on, and the global privileges the applying account
// needs there besides its database: MySQL with binary logging on refuses a
// function from an account without SUPER (Error 1419).
var wholeServerRoutineCalls = []struct {
	name    string
	admin   dbtarget.Engine
	globals []string
}{
	{name: "mysql", admin: dbtarget.MySQLAdmin, globals: []string{"SUPER"}},
	{name: "mariadb", admin: dbtarget.MariaDBAdmin},
}

// wholeServerRoutineCallSchema declares a function and views that call it by
// a bare name, in another letter case, and with its database. A built-in
// function is called by a bare name too, and the database declares a function
// of the built-in's name, which a bare call does not reach on the server.
// %[1]s is the database.
const wholeServerRoutineCallSchema = "CREATE DATABASE `%[1]s`;\n" +
	"CREATE FUNCTION `%[1]s`.f(x int) RETURNS int DETERMINISTIC RETURN x + 1;\n" +
	"CREATE FUNCTION `%[1]s`.abs(x int) RETURNS int DETERMINISTIC RETURN 100;\n" +
	"CREATE VIEW `%[1]s`.v1 AS SELECT `%[1]s`.f(1) AS a;\n" +
	"CREATE VIEW `%[1]s`.v2 AS SELECT f(2) AS a, ABS(3) AS b;\n" +
	"CREATE VIEW `%[1]s`.v3 AS SELECT F(3) AS a;\n"

// TestSchemaApplyQualifiesARoutineCallOnAWholeServerE2E applies a view that
// calls a function of its own database by a bare name to a whole server,
// whose session selects no database, plans it again, and reads the views
// back. The server resolves the call when it creates the view: written as
// declared, MySQL refuses it with Error 1046 (No database selected) and
// MariaDB with Error 1305 (FUNCTION f does not exist). Planned again, the
// file is synced. The bare call of abs still reaches the built-in, which
// answers 3 where the declared function answers 100.
func TestSchemaApplyQualifiesARoutineCallOnAWholeServerE2E(t *testing.T) {
	for _, engine := range wholeServerRoutineCalls {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			server := newMySQLServerAccount(c, engine.admin, []string{"app"}, nil)
			parsed, err := url.Parse(server.url)
			c.Assert(err, qt.IsNil)
			for _, privilege := range engine.globals {
				_, err = server.admin.ExecContext(c.Context(),
					fmt.Sprintf("GRANT %s ON *.* TO '%s'@'%%'", privilege, parsed.User.Username()))
				c.Assert(err, qt.IsNil)
			}
			app := server.names["app"]
			schema := filepath.Join(c.TempDir(), "schema.sql")
			c.Assert(os.WriteFile(schema, []byte(fmt.Sprintf(wholeServerRoutineCallSchema, app)), 0o600), qt.IsNil)

			applied, err := runPtahNativeWithError("schema", "apply", "--db-url", server.url, "--schema-file", schema, "--auto-approve")
			again, againErr := runPtahNativeWithError("schema", "apply", "--db-url", server.url, "--schema-file", schema, "--dry-run")

			c.Assert(err, qt.IsNil, qt.Commentf("%s", applied))
			c.Assert(againErr, qt.IsNil, qt.Commentf("%s", again))
			c.Assert(again, qt.Contains, "Schema is synced", qt.Commentf("%s", again))
			var got int
			c.Assert(server.admin.QueryRowContext(c.Context(), fmt.Sprintf(
				"SELECT v1.a * 1000 + v2.a * 100 + v2.b * 10 + v3.a FROM `%[1]s`.v1, `%[1]s`.v2, `%[1]s`.v3", app,
			)).Scan(&got), qt.IsNil)
			c.Assert(got, qt.Equals, 2334)
		})
	}
}

// TestSchemaApplyKeepsADerivedTableAliasOnAWholeServerE2E applies, to a whole
// server, views that give a derived table an alias and a column list, the
// alias named like a function the database declares. The alias is not a call
// and keeps its bare name: written as app.d (c), MySQL 26.10 refuses the view
// with Error 1064. Planned again, the file is synced: the server names the
// columns of the derived query, (select 4 AS `4`) `d` (`c`), and the column
// list renames them (stokaro/ptah#7085). The views read back the values their
// derived tables hold.
func TestSchemaApplyKeepsADerivedTableAliasOnAWholeServerE2E(t *testing.T) {
	const schemaText = "CREATE DATABASE `%[1]s`;\n" +
		"CREATE FUNCTION `%[1]s`.d() RETURNS int DETERMINISTIC RETURN 0;\n" +
		"CREATE VIEW `%[1]s`.v4 AS SELECT d.c FROM (SELECT 4) AS d (c);\n" +
		"CREATE VIEW `%[1]s`.v5 AS SELECT d.c FROM (SELECT 5) d (c);\n"
	for _, engine := range wholeServerRoutineCalls {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			server := newMySQLServerAccount(c, engine.admin, []string{"app"}, nil)
			parsed, err := url.Parse(server.url)
			c.Assert(err, qt.IsNil)
			for _, privilege := range engine.globals {
				_, err = server.admin.ExecContext(c.Context(),
					fmt.Sprintf("GRANT %s ON *.* TO '%s'@'%%'", privilege, parsed.User.Username()))
				c.Assert(err, qt.IsNil)
			}
			app := server.names["app"]
			schema := filepath.Join(c.TempDir(), "schema.sql")
			c.Assert(os.WriteFile(schema, []byte(fmt.Sprintf(schemaText, app)), 0o600), qt.IsNil)

			applied, err := runPtahNativeWithError("schema", "apply", "--db-url", server.url, "--schema-file", schema, "--auto-approve")
			again, againErr := runPtahNativeWithError("schema", "apply", "--db-url", server.url, "--schema-file", schema, "--dry-run")

			c.Assert(err, qt.IsNil, qt.Commentf("%s", applied))
			c.Assert(againErr, qt.IsNil, qt.Commentf("%s", again))
			c.Assert(again, qt.Contains, "Schema is synced", qt.Commentf("%s", again))
			var got int
			c.Assert(server.admin.QueryRowContext(c.Context(), fmt.Sprintf(
				"SELECT v4.c * 10 + v5.c FROM `%[1]s`.v4, `%[1]s`.v5", app,
			)).Scan(&got), qt.IsNil)
			c.Assert(got, qt.Equals, 45)
		})
	}
}
