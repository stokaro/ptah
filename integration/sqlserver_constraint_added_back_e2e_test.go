//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// sqlServerAddedBackInit is the first version of the directories below: a
// table whose n a CHECK reads, and a table whose customer_id a foreign key
// reads.
const sqlServerAddedBackInit = "CREATE TABLE dbo.t (id int PRIMARY KEY, n int NULL, b int NULL, CONSTRAINT ck_ab CHECK (n < b));\n" +
	"CREATE TABLE dbo.customers (id int PRIMARY KEY);\n" +
	"CREATE TABLE dbo.orders (id int PRIMARY KEY, customer_id int NULL, " +
	"CONSTRAINT fk_orders_customer FOREIGN KEY (customer_id) REFERENCES dbo.customers (id));\n"

// sqlServerAddedBackDirectory writes sqlServerAddedBackInit as version 1 of a
// new directory and applies it to a new database, and answers both.
func sqlServerAddedBackDirectory(c *qt.C) (dir, database string) {
	c.Helper()
	dir, database = c.TempDir(), sqlServerTableOf(c)
	c.Assert(os.WriteFile(filepath.Join(dir, "0000000001_init.up.sql"), []byte(sqlServerAddedBackInit), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "0000000001_init.down.sql"),
		[]byte("DROP TABLE dbo.orders;\nDROP TABLE dbo.customers;\nDROP TABLE dbo.t;\n"), 0o600), qt.IsNil)
	first := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "up", "--db-url", database, "--migrations-dir", dir)
	c.Assert(first.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", first.Stdout, first.Stderr))
	return dir, database
}

// writeSQLServerChange writes change as version 2 of dir.
func writeSQLServerChange(c *qt.C, dir, change string) {
	c.Helper()
	c.Assert(os.WriteFile(filepath.Join(dir, "0000000002_change.up.sql"), []byte(change), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "0000000002_change.down.sql"), []byte("-- nothing\n"), 0o600), qt.IsNil)
}

// TestMigrationsLintPassesASQLServerCheckAddedBack_HappyPath lints the
// migration that widens n from int to bigint under ck_ab CHECK (n < b) the way
// a plan writes it: drop the CHECK, alter the column and add the CHECK back
// under its name with the condition the server holds. migrations lint with a
// dev database replays version 1, reads the CHECK the table holds, and
// reports no constraint drop, since the add-back restores it; the type change
// it still reports shows it read the file. The run applies with
// --allow-destructive and keeps the CHECK (stokaro/ptah#7379).
//
// The file names the table without dbo: a state read from every schema of a
// SQL Server database writes dbo's tables without a schema, and the linter
// answers a qualified name only against a state that names schemas.
func TestMigrationsLintPassesASQLServerCheckAddedBack_HappyPath(t *testing.T) {
	c := qt.New(t)
	dir, database := sqlServerAddedBackDirectory(c)
	writeSQLServerChange(c, dir, "ALTER TABLE t DROP CONSTRAINT ck_ab;\n"+
		"ALTER TABLE t ALTER COLUMN n bigint NULL;\n"+
		"ALTER TABLE t ADD CONSTRAINT ck_ab CHECK (([n]<[b]));\n")

	lint := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "lint", "--dir", dir, "--dev-url", sqlServerTableOf(c))
	up := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "up", "--db-url", database, "--migrations-dir", dir,
		"--allow-destructive")

	c.Assert(lint.Stdout+lint.Stderr, qt.Not(qt.Contains), "integrity/drop-",
		qt.Commentf("stdout:\n%s\nstderr:\n%s", lint.Stdout, lint.Stderr))
	c.Assert(lint.Stdout, qt.Contains, "data-dependent/alter-column-type")
	c.Assert(up.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", up.Stdout, up.Stderr))
	c.Assert(sqlServerColumnType(c, database), qt.Equals, "bigint")
	c.Assert(sqlServerConstraintStates(c, database), qt.DeepEquals, []string{"ck_ab 0 0", "fk_orders_customer 0 0"})
}

// TestMigrationsRefusesASQLServerConstraintNotRestored_FailurePath pins the
// drops the gate and the linter still report. A foreign key added back under
// its name as CHECK (1 = 1) is reported by migrations lint, which reads that
// the state holds a foreign key, and refused by migrations up. migrations up
// reads no state, so it also refuses a CHECK added back with its condition,
// and a drop that nothing adds back. Each refusal leaves the constraint
// standing (stokaro/ptah#7379).
func TestMigrationsRefusesASQLServerConstraintNotRestored_FailurePath(t *testing.T) {
	tests := []struct {
		name   string
		change string
	}{
		{
			name: "a foreign key added back as a CHECK",
			change: "ALTER TABLE dbo.orders DROP CONSTRAINT fk_orders_customer;\n" +
				"ALTER TABLE dbo.orders ADD CONSTRAINT fk_orders_customer CHECK (1 = 1);\n",
		},
		{
			name: "a CHECK added back with its condition",
			change: "ALTER TABLE [dbo].[t] DROP CONSTRAINT [ck_ab];\n" +
				"ALTER TABLE [dbo].[t] ALTER COLUMN [n] bigint NULL;\n" +
				"ALTER TABLE [dbo].[t] ADD CONSTRAINT [ck_ab] CHECK ([n]<[b]);\n",
		},
		{
			name:   "a CHECK not added back",
			change: "ALTER TABLE [dbo].[t] DROP CONSTRAINT [ck_ab];\n",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir, database := sqlServerAddedBackDirectory(c)
			writeSQLServerChange(c, dir, test.change)

			up := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "up", "--db-url", database, "--migrations-dir", dir)

			c.Assert(up.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("stdout:\n%s", up.Stdout))
			c.Assert(up.Stdout+up.Stderr, qt.Contains, "integrity/drop-untyped-constraint")
			c.Assert(sqlServerConstraintStates(c, database), qt.DeepEquals, []string{"ck_ab 0 0", "fk_orders_customer 0 0"})
			c.Assert(sqlServerColumnType(c, database), qt.Equals, "int")
		})
	}
	t.Run("migrations lint reads a foreign key added back as a CHECK", func(t *testing.T) {
		c := qt.New(t)
		dir, _ := sqlServerAddedBackDirectory(c)
		// Unqualified, the name resolves against the state the replay reads,
		// so the finding comes from the kind the state holds.
		writeSQLServerChange(c, dir, "ALTER TABLE orders DROP CONSTRAINT fk_orders_customer;\n"+
			"ALTER TABLE orders ADD CONSTRAINT fk_orders_customer CHECK (1 = 1);\n")

		lint := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "lint", "--dir", dir, "--dev-url", sqlServerTableOf(c))

		c.Assert(lint.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("stdout:\n%s", lint.Stdout))
		c.Assert(lint.Stdout+lint.Stderr, qt.Contains, "integrity/drop-untyped-constraint")
	})
}
