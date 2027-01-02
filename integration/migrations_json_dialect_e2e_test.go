//go:build integration

package integration_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// migrationsJSONDialects are the MySQL-protocol servers a migration document
// names, each reached through a mysql:// URL. MariaDB is the row the scheme
// cannot answer: the URL says mysql, and the document has to name the server.
var migrationsJSONDialects = []struct {
	name    string
	admin   dbtarget.Engine
	dialect string
}{
	{name: "MySQL", admin: dbtarget.MySQLAdmin, dialect: "mysql"},
	{name: "MariaDB behind a mysql URL", admin: dbtarget.MariaDBAdmin, dialect: "mariadb"},
}

// TestMigrationsJSONNamesTheServerDialectE2E applies, reads and rolls back one
// migration with --format json and reads the dialect each document names: the
// dialect the connection reported once it reached the server, which a caller
// compares with the engine it expected.
func TestMigrationsJSONNamesTheServerDialectE2E(t *testing.T) {
	for _, test := range migrationsJSONDialects {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			_, url := newMySQLFamilyScratch(c, test.admin).database(c, "jsondialect")
			c.Assert(url, qt.Matches, `mysql://.*`)
			assertMigrationsJSONNameDialect(c, url, test.dialect)
		})
	}
	t.Run("PostgreSQL", func(t *testing.T) {
		c := qt.New(t)
		assertMigrationsJSONNameDialect(c, postgresScratchDevURL(c, "ptah_jsondialect"), "postgres")
	})
}

// migrationsJSONDocument is the part of a run or status document this test
// reads.
type migrationsJSONDocument struct {
	Command string `json:"command"`
	Dialect string `json:"dialect"`
	Outcome string `json:"outcome"`
}

// assertMigrationsJSONNameDialect runs up, status and down against url, a
// database of the test's own, and requires every document to name dialect.
func assertMigrationsJSONNameDialect(c *qt.C, url, dialect string, flags ...string) {
	c.Helper()
	dir := c.TempDir()
	c.Assert(os.WriteFile(filepath.Join(dir, "0000000001_widgets.up.sql"),
		[]byte("CREATE TABLE json_dialect_widgets (id int PRIMARY KEY);\n"), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "0000000001_widgets.down.sql"),
		[]byte("DROP TABLE json_dialect_widgets;\n"), 0o600), qt.IsNil)

	read := func(verb string, extra ...string) migrationsJSONDocument {
		c.Helper()
		args := []string{"migrations", verb, "--db-url", url, "--migrations-dir", dir, "--format=json"}
		return readMigrationsJSON(c, append(append(args, flags...), extra...)...)
	}
	up := read("up")
	c.Assert(up, qt.DeepEquals, migrationsJSONDocument{Command: "migrations up", Dialect: dialect, Outcome: "applied"})

	status := read("status")
	c.Assert(status, qt.DeepEquals, migrationsJSONDocument{Command: "migrations status", Dialect: dialect})

	down := read("down", "--target", "0", "--confirm")
	c.Assert(down, qt.DeepEquals, migrationsJSONDocument{Command: "migrations down", Dialect: dialect, Outcome: "applied"})
}

// readMigrationsJSON runs one native command that succeeds and decodes the
// document it printed on standard output.
func readMigrationsJSON(c *qt.C, args ...string) migrationsJSONDocument {
	c.Helper()
	stdout, err := runPtahNativeStdout(args...)
	c.Assert(err, qt.IsNil, qt.Commentf("%s", stdout))
	var document migrationsJSONDocument
	c.Assert(json.Unmarshal([]byte(stdout), &document), qt.IsNil, qt.Commentf("%s", stdout))
	return document
}

func TestMigrationsJSONLogFormatKeepsDocumentSeparate(t *testing.T) {
	t.Run("flag", func(t *testing.T) {
		c := qt.New(t)
		assertMigrationsJSONNameDialect(c, "sqlite://"+filepath.ToSlash(filepath.Join(t.TempDir(), "target.db")), "sqlite", "--log-format", "json")
	})
	t.Run("environment", func(t *testing.T) {
		c := qt.New(t)
		t.Setenv("PTAH_LOG_FORMAT", "json")
		assertMigrationsJSONNameDialect(c, "sqlite://"+filepath.ToSlash(filepath.Join(t.TempDir(), "target.db")), "sqlite")
	})
}
