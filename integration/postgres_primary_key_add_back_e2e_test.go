//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// postgresKeyAddBackInit is the first version of the directories below: t
// references the key of p, and nothing references the key of n.
const postgresKeyAddBackInit = "CREATE TABLE p (id int PRIMARY KEY);\n" +
	"CREATE TABLE t (id int PRIMARY KEY, p_id int REFERENCES p (id));\n" +
	"CREATE TABLE n (id int NOT NULL, CONSTRAINT n_pkey PRIMARY KEY (id));\n"

// postgresKeyAddBackDirectory writes postgresKeyAddBackInit as version 1 of a
// new directory, applies it to a new database, then writes change as version
// 2, and answers the directory and the database.
func postgresKeyAddBackDirectory(c *qt.C, change string) (dir, database string) {
	c.Helper()
	dir, database = c.TempDir(), postgresScratchDevURL(c, "ptah_key_add_back")
	writeVersion := func(name, up, down string) {
		c.Assert(os.WriteFile(filepath.Join(dir, name+".up.sql"), []byte(up), 0o600), qt.IsNil)
		c.Assert(os.WriteFile(filepath.Join(dir, name+".down.sql"), []byte(down), 0o600), qt.IsNil)
	}
	writeVersion("0000000001_init", postgresKeyAddBackInit, "DROP TABLE n;\nDROP TABLE t;\nDROP TABLE p;\n")
	first := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "up", "--db-url", database, "--migrations-dir", dir)
	c.Assert(first.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", first.Stdout, first.Stderr))
	writeVersion("0000000002_change", change, "-- nothing\n")
	return dir, database
}

// postgresKeyShape reads, from the database at url, each primary key and
// foreign key of p, t and n as its name, its type and the type of its first
// column, in name order.
func postgresKeyShape(c *qt.C, url string) string {
	c.Helper()
	var shape string
	c.Assert(connectDevDialect(c, url).QueryRowContext(c.Context(), `
		SELECT COALESCE(string_agg(k.conname || ' ' || k.contype::text || ' ' || format_type(a.atttypid, a.atttypmod), ',' ORDER BY k.conname), '')
		FROM pg_constraint AS k
		JOIN pg_attribute AS a ON a.attrelid = k.conrelid AND a.attnum = k.conkey[1]
		WHERE k.contype IN ('p', 'f') AND k.conrelid IN ('public.p'::regclass, 'public.t'::regclass, 'public.n'::regclass)`).Scan(&shape), qt.IsNil)
	return shape
}

// TestMigrationsAcceptAPostgresPrimaryKeyDroppedByName_HappyPath drops n_pkey
// by its name, widens id and adds n_pkey back on the same column. Lint with a
// dev database and the apply gate compare the add-back with the key the
// database holds and find it restored, so migrations up applies the file
// without --allow-destructive.
func TestMigrationsAcceptAPostgresPrimaryKeyDroppedByName_HappyPath(t *testing.T) {
	c := qt.New(t)
	dir, database := postgresKeyAddBackDirectory(c, "ALTER TABLE n DROP CONSTRAINT n_pkey;\n"+
		"ALTER TABLE n ALTER COLUMN id TYPE bigint;\n"+
		"ALTER TABLE n ADD CONSTRAINT n_pkey PRIMARY KEY (id);\n")

	lint := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "lint", "--migrations-dir", dir,
		"--dev-url", postgresScratchDevURL(c, "ptah_key_add_back_dev"))
	up := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "up", "--db-url", database, "--migrations-dir", dir)

	c.Assert(lint.Stdout+lint.Stderr, qt.Not(qt.Contains), "integrity/drop-",
		qt.Commentf("stdout:\n%s\nstderr:\n%s", lint.Stdout, lint.Stderr))
	c.Assert(up.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", up.Stdout, up.Stderr))
	c.Assert(postgresKeyShape(c, database), qt.Equals, "n_pkey p bigint,p_pkey p integer,t_p_id_fkey f integer,t_pkey p integer")
}

// TestMigrationsRefuseAPostgresPrimaryKeyDroppedWithCascade_FailurePath drops
// p_pkey with CASCADE and adds it back on the same column. The cascade drops
// t_p_id_fkey, which the add-back does not restore, so lint reports the drop
// and migrations up refuses the file; the database keeps both keys. Applied
// with --allow-destructive, the file leaves p_pkey and loses t_p_id_fkey,
// which is the loss the refusal reports.
func TestMigrationsRefuseAPostgresPrimaryKeyDroppedWithCascade_FailurePath(t *testing.T) {
	c := qt.New(t)
	dir, database := postgresKeyAddBackDirectory(c, "ALTER TABLE p DROP CONSTRAINT p_pkey CASCADE;\n"+
		"ALTER TABLE p ADD CONSTRAINT p_pkey PRIMARY KEY (id);\n")

	lint := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "lint", "--migrations-dir", dir,
		"--dev-url", postgresScratchDevURL(c, "ptah_key_add_back_dev"))
	up := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "up", "--db-url", database, "--migrations-dir", dir)

	c.Assert(lint.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("stdout:\n%s", lint.Stdout))
	c.Assert(lint.Stdout+lint.Stderr, qt.Contains, "integrity/drop-untyped-constraint")
	c.Assert(up.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("stdout:\n%s", up.Stdout))
	c.Assert(up.Stdout+up.Stderr, qt.Contains, "integrity/drop-untyped-constraint")
	c.Assert(postgresKeyShape(c, database), qt.Equals, "n_pkey p integer,p_pkey p integer,t_p_id_fkey f integer,t_pkey p integer")

	forced := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "up", "--db-url", database,
		"--migrations-dir", dir, "--allow-destructive")
	c.Assert(forced.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", forced.Stdout, forced.Stderr))
	c.Assert(postgresKeyShape(c, database), qt.Equals, "n_pkey p integer,p_pkey p integer,t_pkey p integer")
}
