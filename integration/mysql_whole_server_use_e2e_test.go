//go:build integration

package integration_test

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// wholeServerUseFiles are schema files for a whole server that select their
// database with USE and create every object after it without a database: a
// table, a view and a procedure, and on MariaDB a sequence a default draws
// from. %[1]s is the database. insert and query read the objects back through
// the server, and want is what query answers.
var wholeServerUseFiles = []struct {
	name   string
	admin  dbtarget.Engine
	schema string
	insert string
	query  string
	want   int
}{
	{
		name: "MySQL view and procedure", admin: dbtarget.MySQLAdmin,
		schema: "CREATE DATABASE `%[1]s`;\nUSE `%[1]s`;\nCREATE TABLE t (id int PRIMARY KEY);\n" +
			"CREATE VIEW v AS SELECT id FROM t;\nCREATE PROCEDURE p() BEGIN SELECT id FROM t; END;\n",
		insert: "INSERT INTO `%[1]s`.t VALUES (7)",
		query: "SELECT (SELECT id FROM `%[1]s`.v) + " +
			"(SELECT COUNT(*) FROM information_schema.ROUTINES WHERE ROUTINE_SCHEMA = '%[1]s' AND ROUTINE_NAME = 'p')",
		want: 8,
	},
	{
		name: "MariaDB view and procedure", admin: dbtarget.MariaDBAdmin,
		schema: "CREATE DATABASE `%[1]s`;\nUSE `%[1]s`;\nCREATE TABLE t (id int PRIMARY KEY);\n" +
			"CREATE VIEW v AS SELECT id FROM t;\nCREATE PROCEDURE p() BEGIN SELECT id FROM t; END;\n",
		insert: "INSERT INTO `%[1]s`.t VALUES (7)",
		query: "SELECT (SELECT id FROM `%[1]s`.v) + " +
			"(SELECT COUNT(*) FROM information_schema.ROUTINES WHERE ROUTINE_SCHEMA = '%[1]s' AND ROUTINE_NAME = 'p')",
		want: 8,
	},
	{
		name: "MariaDB sequence", admin: dbtarget.MariaDBAdmin,
		schema: "CREATE DATABASE `%[1]s`;\nUSE `%[1]s`;\nCREATE SEQUENCE s START WITH 40;\n" +
			"CREATE TABLE t (id int PRIMARY KEY, a bigint DEFAULT (NEXTVAL(s)));\n",
		insert: "INSERT INTO `%[1]s`.t (id) VALUES (1)", query: "SELECT a FROM `%[1]s`.t", want: 40,
	},
}

// TestSchemaApplyCreatesWhatFollowsUseInItsDatabaseE2E applies each schema
// file to a whole server, whose session selects no database, plans it again,
// and reads the objects back. The mysql client creates every object after USE
// in the database USE selected. Read without it, the view and the procedure
// named no database and the server refused them with Error 1046 after the
// table was created, and the sequence was refused before the plan.
func TestSchemaApplyCreatesWhatFollowsUseInItsDatabaseE2E(t *testing.T) {
	for _, test := range wholeServerUseFiles {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			server := newMySQLServerAccount(c, test.admin, []string{"app"}, nil)
			app := server.names["app"]
			schema := filepath.Join(c.TempDir(), "schema.sql")
			c.Assert(os.WriteFile(schema, []byte(fmt.Sprintf(test.schema, app)), 0o600), qt.IsNil)

			applied, err := runPtahNativeWithError("schema", "apply", "--db-url", server.url, "--schema-file", schema, "--auto-approve")
			again, againErr := runPtahNativeWithError("schema", "apply", "--db-url", server.url, "--schema-file", schema, "--dry-run")

			c.Assert(err, qt.IsNil, qt.Commentf("%s", applied))
			c.Assert(againErr, qt.IsNil, qt.Commentf("%s", again))
			c.Assert(again, qt.Contains, "Schema is synced", qt.Commentf("%s", again))
			_, err = server.admin.ExecContext(c.Context(), fmt.Sprintf(test.insert, app))
			c.Assert(err, qt.IsNil)
			var got int
			c.Assert(server.admin.QueryRowContext(c.Context(), fmt.Sprintf(test.query, app)).Scan(&got), qt.IsNil)
			c.Assert(got, qt.Equals, test.want)
		})
	}
}
