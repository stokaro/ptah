//go:build integration

package integration_test

import (
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// A MySQL-family comparison that holds a connection asks the server which
// column names are one name, as it asks about index names, and refuses only
// the pairs the server reads as one (stokaro/ptah#6856). The two engines
// answer differently: MySQL, and MariaDB up to 11.4, read İ (U+0130) as i,
// and MariaDB 11.8 and later read ı (U+0131) as I. No line reads naïve as
// naive.

// columnNameServers are the servers the column names are asked of, with a pair
// each reads as one column and a pair it keeps apart. Column names compare the
// same under every lower_case_table_names.
var columnNameServers = []struct {
	name   string
	server dbtarget.Engine
	// collides is a pair of column names the server reads as one.
	collides [2]string
	// apart is a pair the other engine reads as one and this server keeps
	// apart.
	apart [2]string
}{
	{name: "MySQL 8.4", server: dbtarget.MySQL84FoldedServer, collides: [2]string{"i", "İ"}, apart: [2]string{"I", "ı"}},
	{name: "MySQL 26.10", server: dbtarget.MySQLFoldedServer, collides: [2]string{"i", "İ"}, apart: [2]string{"I", "ı"}},
	{name: "MySQL 26.10 exact", server: dbtarget.MySQLDevServer, collides: [2]string{"i", "İ"}, apart: [2]string{"I", "ı"}},
	{name: "MariaDB 11.8", server: dbtarget.MariaDB118FoldedServer, collides: [2]string{"I", "ı"}, apart: [2]string{"i", "İ"}},
	{name: "MariaDB 12.3", server: dbtarget.MariaDBFoldedServer, collides: [2]string{"I", "ı"}, apart: [2]string{"i", "İ"}},
	{name: "MariaDB 12.3 exact", server: dbtarget.MariaDBDevServer, collides: [2]string{"I", "ı"}, apart: [2]string{"i", "İ"}},
}

// columnNamesHeld is the table the server holds: an accented column beside
// another, and one row.
const columnNamesHeld = "CREATE TABLE t (id INT NOT NULL PRIMARY KEY, `naïve` INT);\n" +
	"INSERT INTO t (id, `naïve`) VALUES (1, 5);\n"

// manyColumns is c00 to c69, declared INT, which put more than one probe
// statement's worth of names in a comparison.
func manyColumns() string {
	var columns strings.Builder
	for position := range 70 {
		fmt.Fprintf(&columns, ", c%02d INT", position)
	}
	return columns.String()
}

// columnNamesInt is the value of column in the row of t in database whose id
// is 1.
func columnNamesInt(c *qt.C, scratch mysqlScratch, database, column string) int {
	c.Helper()
	db, err := sql.Open("mysql", mySQLDSNForDatabase(c, scratch.adminDSN, database))
	c.Assert(err, qt.IsNil)
	defer func() { c.Check(db.Close(), qt.IsNil) }()
	var value int
	// #nosec G202 -- the column is a name this test declared.
	c.Assert(db.QueryRowContext(c.Context(), "SELECT `"+column+"` FROM t WHERE id = 1").Scan(&value), qt.IsNil)
	return value
}

// Each declaration is the held table under a spelling the server reads as the
// same, and the apply finds nothing to change: the accented column beside
// another compares, its name in upper case is the same column, and so is an
// ASCII column in another case in a comparison large enough to be asked in two
// statements. Without the server's answer for column names the first two are
// refused as a possible collision; without folding the classes the probe
// returns, the third drops the column name and adds NAME.
func TestMySQLFamilyColumnNamesE2E_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		held     string
		declared string
		column   string
	}{
		{
			name:     "an accented column beside another",
			held:     columnNamesHeld,
			declared: "CREATE TABLE t (id INT NOT NULL, `naïve` INT, PRIMARY KEY (id));\n",
			column:   "naïve",
		},
		{
			name:     "the accented column in upper case",
			held:     columnNamesHeld,
			declared: "CREATE TABLE t (id INT NOT NULL, `NAÏVE` INT, PRIMARY KEY (id));\n",
			column:   "naïve",
		},
		{
			name: "an ASCII column in upper case among many names",
			held: "CREATE TABLE t (id INT NOT NULL PRIMARY KEY, `naïve` INT, name INT" + manyColumns() + ");\n" +
				"INSERT INTO t (id, name) VALUES (1, 5);\n",
			declared: "CREATE TABLE t (id INT NOT NULL, `naïve` INT, NAME INT" + manyColumns() + ", PRIMARY KEY (id));\n",
			column:   "name",
		},
	}
	for _, server := range columnNameServers {
		for _, test := range tests {
			t.Run(server.name+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)
				scratch := newMySQLFamilyScratch(c, server.server)
				database, url := scratch.builtAs(c, "colnames", test.held)

				applied := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir(), Timeout: time.Minute},
					"schema", "apply", "--db-url", url, "--schema-file", writeSchema(c, "schema.sql", test.declared), "--auto-approve")

				c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
				c.Assert(applied.Stdout, qt.Contains, "Schema is synced, no changes to be made.")
				c.Assert(columnNamesInt(c, scratch, database, test.column), qt.Equals, 5)
			})
		}
	}
}

// A pair the other engine reads as one column and this server keeps apart is
// created as two columns, read back from the server.
func TestMySQLFamilyColumnNamesE2E_ApartOnThisServer(t *testing.T) {
	for _, server := range columnNameServers {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, server.server)
			database, url := scratch.builtAs(c, "colapart", columnNamesHeld)
			declared := fmt.Sprintf("CREATE TABLE t (id INT NOT NULL, `naïve` INT, `%s` INT, `%s` INT, PRIMARY KEY (id));\n",
				server.apart[0], server.apart[1])

			applied := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir(), Timeout: time.Minute},
				"schema", "apply", "--db-url", url, "--schema-file", writeSchema(c, "schema.sql", declared), "--auto-approve")

			c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
			c.Assert(columnNamesOf(c, scratch, database), qt.DeepEquals,
				[]string{"id", "naïve", server.apart[0], server.apart[1]})
			c.Assert(columnNamesInt(c, scratch, database, "naïve"), qt.Equals, 5)
		})
	}
}

// A pair the server reads as one column is refused before anything is
// planned, naming both, and the table keeps its columns and its row.
func TestMySQLFamilyColumnNamesE2E_FailurePath(t *testing.T) {
	for _, server := range columnNameServers {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, server.server)
			database, url := scratch.builtAs(c, "colcollide", columnNamesHeld)
			declared := fmt.Sprintf("CREATE TABLE t (id INT NOT NULL, `naïve` INT, `%s` INT, `%s` INT, PRIMARY KEY (id));\n",
				server.collides[0], server.collides[1])

			applied := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir(), Timeout: time.Minute},
				"schema", "apply", "--db-url", url, "--schema-file", writeSchema(c, "schema.sql", declared), "--auto-approve")

			c.Assert(applied.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
			c.Assert(applied.Stderr, qt.Contains, fmt.Sprintf("target columns t.%s and t.%s may have the same catalog identity",
				server.collides[0], server.collides[1]))
			c.Assert(columnNamesOf(c, scratch, database), qt.DeepEquals, []string{"id", "naïve"})
			c.Assert(columnNamesInt(c, scratch, database, "naïve"), qt.Equals, 5)
		})
	}
}

// columnNamesOf is the columns of t in database, in their order.
func columnNamesOf(c *qt.C, scratch mysqlScratch, database string) []string {
	c.Helper()
	rows, err := scratch.admin.QueryContext(c.Context(), `SELECT COLUMN_NAME FROM information_schema.COLUMNS
		WHERE TABLE_SCHEMA = ? AND TABLE_NAME = 't' ORDER BY ORDINAL_POSITION`, database)
	c.Assert(err, qt.IsNil)
	defer func() { c.Check(rows.Close(), qt.IsNil) }()
	var names []string
	for rows.Next() {
		var name string
		c.Assert(rows.Scan(&name), qt.IsNil)
		names = append(names, name)
	}
	c.Assert(rows.Err(), qt.IsNil)
	return names
}
