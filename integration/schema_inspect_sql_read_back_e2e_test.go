//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlasurl"
	"ptah.run/internal/dbtarget"
)

// inspectReadBackEngines are the MySQL-family engines whose inspect of a whole
// server writes each database with its default character set and collation.
var inspectReadBackEngines = []struct {
	name   string
	engine dbtarget.Engine
}{
	{name: "MySQL", engine: dbtarget.MySQLAdmin},
	{name: "MariaDB", engine: dbtarget.MariaDBAdmin},
}

// writeInspected writes what `schema inspect` printed into a fresh file and
// returns its path.
func writeInspected(c *qt.C, inspected string) string {
	c.Helper()
	file := filepath.Join(c.TempDir(), "inspected.sql")
	c.Assert(os.WriteFile(file, []byte(inspected), 0o600), qt.IsNil)
	return file
}

// TestSchemaInspectSQLReadsBackADatabaseCharacterSetE2E inspects one database
// of a MySQL-family server as SQL and compares the file with the server: no
// change. The inspect writes the database as `CREATE SCHEMA IF NOT EXISTS ...
// DEFAULT CHARACTER SET latin1 COLLATE latin1_bin`; without the option read,
// the SQL reader refuses it as `unsupported SQL statement: DEFAULT`.
//
// The control changes the collation in the file, and the comparison plans an
// ALTER DATABASE: the read kept the character set and the collation rather
// than stepping over them.
func TestSchemaInspectSQLReadsBackADatabaseCharacterSetE2E(t *testing.T) {
	for _, engine := range inspectReadBackEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, engine.engine)
			name, _ := scratch.database(c, "inspect_charset")
			for _, statement := range []string{
				"ALTER DATABASE `" + name + "` CHARACTER SET latin1 COLLATE latin1_bin",
				"CREATE TABLE `" + name + "`.parent (id int PRIMARY KEY, label varchar(20) NOT NULL)",
				"CREATE TABLE `" + name + "`.child (id int PRIMARY KEY, parent_id int, note varchar(10), " +
					"CONSTRAINT child_parent FOREIGN KEY (parent_id) REFERENCES `" + name + "`.parent (id))",
				"CREATE INDEX child_note ON `" + name + "`.child (note)",
				"CREATE VIEW `" + name + "`.labels AS SELECT id, label FROM `" + name + "`.parent",
			} {
				_, err := scratch.admin.ExecContext(c.Context(), statement)
				c.Assert(err, qt.IsNil, qt.Commentf("statement: %s", statement))
			}
			server, err := atlasurl.WithDatabaseName(scratch.adminURL, "")
			c.Assert(err, qt.IsNil)

			inspected := runPtahIn(c, "schema", "inspect", "--db-url", server, "--schemas", name, "--format", "sql")

			c.Assert(inspected.ExitCode, qt.Equals, 0, qt.Commentf("stderr:\n%s", inspected.Stderr))
			c.Assert(inspected.Stdout, qt.Contains,
				"CREATE SCHEMA IF NOT EXISTS `"+name+"` DEFAULT CHARACTER SET latin1 COLLATE latin1_bin;")
			file := writeInspected(c, inspected.Stdout)

			compared := runPtahIn(c, "schema", "compare", "--db-url", server, "--schemas", name, "--schema-file", file, "--exit-code")

			c.Assert(compared.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", compared.Stdout, compared.Stderr))
			c.Assert(compared.Stdout, qt.Contains, "No schema differences detected.")

			changed := writeInspected(c, strings.Replace(inspected.Stdout, "COLLATE latin1_bin;", "COLLATE latin1_swedish_ci;", 1))
			recompared := runPtahIn(c, "schema", "compare", "--db-url", server, "--schemas", name, "--schema-file", changed, "--exit-code")

			c.Assert(recompared.ExitCode, qt.Equals, 1, qt.Commentf("stdout:\n%s\nstderr:\n%s", recompared.Stdout, recompared.Stderr))
			c.Assert(recompared.Stdout, qt.Contains, "ALTER DATABASE `"+name+"` CHARACTER SET latin1 COLLATE latin1_swedish_ci;")
		})
	}
}

// TestSchemaInspectSQLReadsBackAGuardedIndexOnSQLServerE2E inspects a SQL
// Server database as SQL and compares the file with it: no change. SQL Server
// has no CREATE INDEX IF NOT EXISTS, so the inspect writes each index behind
// `IF NOT EXISTS (SELECT 1 FROM sys.indexes ...)`; without the guard read, the
// SQL reader refuses it as `unsupported SQL statement: IF`. A filtered unique
// index with a payload is among them, so the guarded statement carries every
// clause.
func TestSchemaInspectSQLReadsBackAGuardedIndexOnSQLServerE2E(t *testing.T) {
	c := qt.New(t)
	target, db := declaredSQLServerDatabase(c)
	declaredSQLServerExec(c, db,
		"CREATE SCHEMA app",
		"CREATE TABLE app.parent (id int PRIMARY KEY, label nvarchar(20) NOT NULL)",
		"CREATE TABLE app.child (id int PRIMARY KEY, parent_id int, note nvarchar(10), qty int, "+
			"CONSTRAINT child_parent FOREIGN KEY (parent_id) REFERENCES app.parent (id))",
		"CREATE INDEX child_note ON app.child (note)",
		"CREATE UNIQUE INDEX child_qty ON app.child (qty) INCLUDE (note) WHERE qty IS NOT NULL",
		"CREATE VIEW app.labels AS SELECT id, label FROM app.parent",
	)

	inspected := runPtahIn(c, "schema", "inspect", "--db-url", target, "--schemas", "app", "--format", "sql")

	c.Assert(inspected.ExitCode, qt.Equals, 0, qt.Commentf("stderr:\n%s", inspected.Stderr))
	c.Assert(inspected.Stdout, qt.Contains,
		"IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'child_note' AND object_id = OBJECT_ID(N'app.child'))\n"+
			"CREATE INDEX [child_note] ON [app].[child] ([note]);")
	file := writeInspected(c, inspected.Stdout)

	compared := runPtahIn(c, "schema", "compare", "--db-url", target, "--schemas", "app", "--schema-file", file, "--exit-code")

	c.Assert(compared.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", compared.Stdout, compared.Stderr))
	c.Assert(compared.Stdout, qt.Contains, "No schema differences detected.")
}
