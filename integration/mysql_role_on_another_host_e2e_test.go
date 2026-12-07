//go:build integration

package integration_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// A MySQL role on a host other than % is a principal no declaration can name,
// since a declared role is the role on % (stokaro/ptah#7186). `schema inspect`
// leaves it out and records it as not described, in the HCL and the SQL
// document alike, under the name a grant to it reads as. Measured on MySQL
// 26.10 with a binary built without the record: both documents left
// 'r'@'localhost' out and said nothing, so a database built from either has
// no such role and nothing says the file describes less than the server holds.
//
// The SQL document applied back to the database plans nothing, which is what
// the record is for: the role is absent from the file and the plan does not
// read that as a role to drop or to create.
func TestInspectRecordsAMySQLRoleOnAnotherHostE2E(t *testing.T) {
	c := qt.New(t)
	server := newMySQLFamilyServer(c, dbtarget.MySQLAdmin)
	database := server.database(c, "rolehost")
	suffix := fmt.Sprintf("%d", time.Now().UnixNano()%1_000_000_000)
	kept, elsewhere := "rhkept"+suffix, "rhelse"+suffix
	c.Cleanup(func() {
		for _, statement := range []string{
			"DROP ROLE IF EXISTS '" + kept + "'@'%'",
			"DROP ROLE IF EXISTS '" + elsewhere + "'@'localhost'",
		} {
			_, err := server.admin.ExecContext(context.Background(), statement)
			c.Check(err, qt.IsNil, qt.Commentf("%s", statement))
		}
	})
	for _, statement := range []string{
		"CREATE ROLE '" + kept + "'@'%', '" + elsewhere + "'@'localhost'",
		"CREATE TABLE `" + database + "`.items (id INT PRIMARY KEY)",
		"GRANT SELECT ON `" + database + "`.items TO '" + kept + "'@'%'",
		"GRANT SELECT ON `" + database + "`.items TO '" + elsewhere + "'@'localhost'",
	} {
		_, err := server.admin.ExecContext(c.Context(), statement)
		c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
	}
	target := server.url("mysql", database)
	record := `ptah:not-described role reason=unsupported provenance=observed "` + elsewhere + `@localhost"`

	hcl := runPtahIn(c, "schema", "inspect", "--db-url", target)
	sqlDocument := runPtahIn(c, "schema", "inspect", "--db-url", target, "--format", "sql")

	c.Assert(hcl.ExitCode, qt.Equals, 0, historyComment(hcl))
	c.Assert(hcl.Stdout, qt.Contains, "// "+record+"\n")
	c.Assert(sqlDocument.ExitCode, qt.Equals, 0, historyComment(sqlDocument))
	c.Assert(sqlDocument.Stdout, qt.Contains, "-- "+record+"\n")
	c.Assert(sqlDocument.Stdout, qt.Contains, "CREATE ROLE IF NOT EXISTS `"+kept+"`;\n")

	file := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(file, []byte(sqlDocument.Stdout), 0o600), qt.IsNil)
	again := runPtahIn(c, "schema", "apply", "--db-url", target, "--schema-file", file, "--auto-approve")

	c.Assert(again.ExitCode, qt.Equals, 0, historyComment(again))
	c.Assert(again.Stdout, qt.Contains, "Schema is synced")
	c.Assert(catalogReadBack(c, target, []string{
		"SELECT CONCAT(user, '@', host) FROM mysql.user WHERE user IN ('" + kept + "', '" + elsewhere + "') ORDER BY user",
	}), qt.DeepEquals, [][]string{{elsewhere + "@localhost", kept + "@%"}})
}
