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

// wholeServerBodies are schema files for a whole server whose bodies name an
// object of their own database without the database: a view reading a table,
// and on MariaDB a default reading a sequence. %[1]s is the database. insert
// and query read the object back through the server, and want is what query
// answers.
var wholeServerBodies = []struct {
	name   string
	admin  dbtarget.Engine
	schema string
	insert string
	query  string
	want   int
}{
	{
		name: "MySQL view", admin: dbtarget.MySQLAdmin,
		schema: "CREATE DATABASE `%[1]s`;\nCREATE TABLE `%[1]s`.t (id int PRIMARY KEY);\nCREATE VIEW `%[1]s`.v AS SELECT id FROM t;\n",
		insert: "INSERT INTO `%[1]s`.t VALUES (7)", query: "SELECT id FROM `%[1]s`.v", want: 7,
	},
	{
		name: "MariaDB view", admin: dbtarget.MariaDBAdmin,
		schema: "CREATE DATABASE `%[1]s`;\nCREATE TABLE `%[1]s`.t (id int PRIMARY KEY);\nCREATE VIEW `%[1]s`.v AS SELECT id FROM t;\n",
		insert: "INSERT INTO `%[1]s`.t VALUES (7)", query: "SELECT id FROM `%[1]s`.v", want: 7,
	},
	{
		name: "MariaDB sequence default", admin: dbtarget.MariaDBAdmin,
		schema: "CREATE DATABASE `%[1]s`;\nCREATE SEQUENCE `%[1]s`.s START WITH 40;\n" +
			"CREATE TABLE `%[1]s`.t (id int PRIMARY KEY, a bigint DEFAULT (NEXTVAL(s)));\n",
		insert: "INSERT INTO `%[1]s`.t (id) VALUES (1)", query: "SELECT a FROM `%[1]s`.t", want: 40,
	},
}

// TestSchemaApplyQualifiesABodyOnAWholeServerE2E applies each schema file to a
// whole server, whose session selects no database, plans it again, and reads
// the object back. The server resolves a view's relations and a default's
// sequence when it creates them; written as declared, each statement is
// refused with Error 1046 (No database selected). Planned again, the file is
// synced, so the qualified statement and the bare declaration read as one.
func TestSchemaApplyQualifiesABodyOnAWholeServerE2E(t *testing.T) {
	for _, test := range wholeServerBodies {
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
