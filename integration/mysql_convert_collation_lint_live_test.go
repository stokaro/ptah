//go:build integration

package integration_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/dbtarget"
)

// inPlaceRefused reports that the server refuses to run alter in place, which
// says that it copies the table.
func inPlaceRefused(c *qt.C, target, alter string) bool {
	c.Helper()
	conn, err := dbschema.ConnectToDatabase(c.Context(), target)
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)
	_, err = conn.ExecContext(c.Context(), alter+", ALGORITHM=INPLACE")
	c.Assert(err == nil || strings.Contains(err.Error(), "ALGORITHM=INPLACE is not supported"), qt.IsTrue, qt.Commentf("%v", err))
	return err != nil
}

// TestConvertCharsetLint_ReportsTheCollationChangesTheServerCopiesForLive
// converts a table to the character set it has and to another collation. The
// linter reports the statement where the server refuses to run it in place, and
// says nothing where the server accepts that. It takes the administrative
// account, because cleaning the dev database needs global privileges.
func TestConvertCharsetLint_ReportsTheCollationChangesTheServerCopiesForLive(t *testing.T) {
	servers := []struct {
		engine  dbtarget.Engine
		mariadb bool
	}{{engine: dbtarget.MySQLAdmin}, {engine: dbtarget.MariaDBAdmin, mariadb: true}}
	tests := []struct {
		name, column, key string
		// mysql and mariadb say whether the engine copies the table.
		mysql, mariadb bool
	}{
		{name: "a VARCHAR with a key", column: "VARCHAR(10)", key: ", KEY k (u)", mysql: true},
		{name: "a CHAR with a prefix key", column: "CHAR(10)", key: ", KEY k (u(3))", mysql: true},
		{name: "a VARCHAR with no key", column: "VARCHAR(10)"},
		{name: "a TEXT with a prefix key", column: "TEXT", key: ", KEY k (u(3))", mysql: true, mariadb: true},
		{name: "a TEXT with a full-text key", column: "TEXT", key: ", FULLTEXT KEY k (u)", mysql: true, mariadb: true},
		{name: "a TEXT with no key", column: "TEXT"},
		{name: "an ENUM with a key", column: "ENUM('a', 'b')", key: ", KEY k (u)", mariadb: true},
		{name: "an ENUM with no key", column: "ENUM('a', 'b')", mariadb: true},
	}
	for _, server := range servers {
		for _, test := range tests {
			t.Run(server.engine.String()+" "+test.name, func(t *testing.T) {
				c := qt.New(t)
				base := "CREATE TABLE t (id INT NOT NULL PRIMARY KEY, u " + test.column + " COLLATE utf8mb4_unicode_ci" + test.key + ") DEFAULT CHARSET utf8mb4"
				const alter = "ALTER TABLE t CONVERT TO CHARACTER SET utf8mb4 COLLATE utf8mb4_bin"
				copies := map[bool]bool{false: test.mysql, true: test.mariadb}[server.mariadb]
				dir := c.TempDir()
				writeLintE2EFile(c, dir, "1.sql", base+";\n")
				writeLintE2EFile(c, dir, "2.sql", alter+";\n")

				report, err := runPtahNativeOutcome("migrations", "lint", "--migrations-dir", dir, "--dir-format", "atlas",
					"--dev-url", dbtarget.Scratch(c, server.engine), "--latest", "1", "--fail-on", "none")

				c.Assert(err, qt.IsNil, qt.Commentf("%s", report))
				c.Assert(inPlaceRefused(c, scratchBuiltFrom(c, server.engine, base), alter), qt.Equals, copies)
				c.Assert(strings.Contains(report, "rewrite/convert-charset: CONVERT TO CHARACTER SET utf8mb4 COLLATE utf8mb4_bin on t"), qt.Equals, copies,
					qt.Commentf("%s", report))
			})
		}
	}
}
