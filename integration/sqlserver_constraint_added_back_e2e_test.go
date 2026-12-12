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

// TestMigrationsUpAppliesASQLServerCheckAddedBack_HappyPath applies the
// migration that widens n from int to bigint under ck_ab CHECK (n < b) the way
// a plan writes it, without --allow-destructive. The gate refuses the drop
// from the text, then reads the target, which is the state the first pending
// version starts from, finds the add-back restores the CHECK and applies the
// file: n is bigint and ck_ab is enabled and trusted. Judged without the
// target, the drop asks for --allow-destructive (stokaro/ptah#7379).
func TestMigrationsUpAppliesASQLServerCheckAddedBack_HappyPath(t *testing.T) {
	c := qt.New(t)
	dir, database := sqlServerAddedBackDirectory(c)
	writeSQLServerChange(c, dir, "ALTER TABLE t DROP CONSTRAINT ck_ab;\n"+
		"ALTER TABLE t ALTER COLUMN n bigint NULL;\n"+
		"ALTER TABLE t ADD CONSTRAINT ck_ab CHECK (([n]<[b]));\n")

	up := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "up", "--db-url", database, "--migrations-dir", dir)

	c.Assert(up.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", up.Stdout, up.Stderr))
	c.Assert(sqlServerColumnType(c, database), qt.Equals, "bigint")
	c.Assert(sqlServerConstraintStates(c, database), qt.DeepEquals, []string{"ck_ab 0 0", "fk_orders_customer 0 0"})
}

// TestMigrationsRefusesASQLServerConstraintNotRestored_FailurePath pins the
// drops the gate and the linter still report. A foreign key added back under
// its name as CHECK (1 = 1), a drop that nothing adds back, and a trusted
// CHECK added back WITH NOCHECK after a row it refuses are refused by
// migrations up after it reads the target, and reported by migrations lint
// with a dev database. The last keeps the row and leaves the CHECK untrusted,
// so it is not the CHECK the table held (stokaro/ptah#7379,
// stokaro/ptah#7470). Each refusal leaves the table as it was.
func TestMigrationsRefusesASQLServerConstraintNotRestored_FailurePath(t *testing.T) {
	tests := []struct {
		name   string
		change string
	}{
		{
			name: "a foreign key added back as a CHECK",
			change: "ALTER TABLE orders DROP CONSTRAINT fk_orders_customer;\n" +
				"ALTER TABLE orders ADD CONSTRAINT fk_orders_customer CHECK (1 = 1);\n",
		},
		{
			name:   "a CHECK not added back",
			change: "ALTER TABLE [t] DROP CONSTRAINT [ck_ab];\n",
		},
		{
			name: "a trusted CHECK added back unchecked after a row it refuses",
			change: "ALTER TABLE t DROP CONSTRAINT ck_ab;\n" +
				"INSERT INTO t (id, n, b) VALUES (1, 9, 1);\n" +
				"ALTER TABLE t WITH NOCHECK ADD CONSTRAINT ck_ab CHECK (([n]<[b]));\n",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir, database := sqlServerAddedBackDirectory(c)
			writeSQLServerChange(c, dir, test.change)

			up := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "up", "--db-url", database, "--migrations-dir", dir)
			lint := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "lint", "--dir", dir, "--dev-url", sqlServerTableOf(c))

			c.Assert(up.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("stdout:\n%s", up.Stdout))
			c.Assert(up.Stdout+up.Stderr, qt.Contains, "integrity/drop-untyped-constraint")
			c.Assert(lint.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("stdout:\n%s", lint.Stdout))
			c.Assert(lint.Stdout+lint.Stderr, qt.Contains, "integrity/drop-untyped-constraint")
			c.Assert(sqlServerConstraintStates(c, database), qt.DeepEquals, []string{"ck_ab 0 0", "fk_orders_customer 0 0"})
			c.Assert(sqlServerColumnType(c, database), qt.Equals, "int")
			c.Assert(sqlServerRowCount(c, database), qt.Equals, 0)
		})
	}
}

// TestMigrationsAcceptASQLServerCheckHeldUncheckedAddedBackUnchecked_HappyPath
// starts from ck_ab disabled over a row it refuses, which leaves it untrusted,
// and applies a file that drops it, widens n, adds it back WITH NOCHECK and
// disables it again, as a plan writes it. migrations lint with a dev database
// and the gate of migrations up read that the table held the CHECK unchecked,
// so the add-back loses nothing: lint reports no constraint drop, and up
// applies the file without --allow-destructive and keeps the row and the
// CHECK disabled (stokaro/ptah#7470).
func TestMigrationsAcceptASQLServerCheckHeldUncheckedAddedBackUnchecked_HappyPath(t *testing.T) {
	c := qt.New(t)
	dir, database := sqlServerAddedBackDirectory(c)
	_, err := connectDevDialect(c, database).ExecContext(c.Context(),
		"ALTER TABLE dbo.t NOCHECK CONSTRAINT ck_ab; INSERT INTO dbo.t (id, n, b) VALUES (1, 9, 1)")
	c.Assert(err, qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "0000000002_disable.up.sql"),
		[]byte("ALTER TABLE t NOCHECK CONSTRAINT ck_ab;\n"), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "0000000002_disable.down.sql"), []byte("-- nothing\n"), 0o600), qt.IsNil)
	c.Assert(clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "up", "--db-url", database, "--migrations-dir", dir).ExitCode,
		qt.Equals, 0)
	c.Assert(os.WriteFile(filepath.Join(dir, "0000000003_change.up.sql"), []byte("ALTER TABLE t DROP CONSTRAINT ck_ab;\n"+
		"ALTER TABLE t ALTER COLUMN n bigint NULL;\n"+
		"ALTER TABLE t WITH NOCHECK ADD CONSTRAINT ck_ab CHECK (([n]<[b]));\n"+
		"ALTER TABLE t NOCHECK CONSTRAINT ck_ab;\n"), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "0000000003_change.down.sql"), []byte("-- nothing\n"), 0o600), qt.IsNil)

	lint := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "lint", "--dir", dir, "--dev-url", sqlServerTableOf(c),
		"--latest", "1")
	up := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "up", "--db-url", database, "--migrations-dir", dir)

	c.Assert(lint.Stdout+lint.Stderr, qt.Not(qt.Contains), "integrity/drop-",
		qt.Commentf("stdout:\n%s\nstderr:\n%s", lint.Stdout, lint.Stderr))
	c.Assert(lint.Stdout, qt.Contains, "data-dependent/alter-column-type")
	c.Assert(up.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", up.Stdout, up.Stderr))
	c.Assert(sqlServerColumnType(c, database), qt.Equals, "bigint")
	c.Assert(sqlServerConstraintStates(c, database), qt.DeepEquals, []string{"ck_ab 1 1", "fk_orders_customer 0 0"})
	c.Assert(sqlServerRowCount(c, database), qt.Equals, 1)
}

// sqlServerRowCount is the number of rows of dbo.t.
func sqlServerRowCount(c *qt.C, url string) int {
	c.Helper()
	var count int
	c.Assert(connectDevDialect(c, url).QueryRowContext(c.Context(), "SELECT COUNT(*) FROM dbo.t").Scan(&count), qt.IsNil)
	return count
}
