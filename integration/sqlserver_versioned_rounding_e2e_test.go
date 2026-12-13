//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// sqlServerVersionedRounding is a change of column n of dbo.t that rounds or
// cuts the value its row holds.
type sqlServerVersionedRounding struct {
	name, before, after, insert, held, value string
}

// sqlServerVersionedRoundings are the conversions the server makes without an
// error: a character the code page of varchar lacks becomes ?, and a digit
// decimal(8,1) has no place for is rounded away.
var sqlServerVersionedRoundings = []sqlServerVersionedRounding{
	{
		name:   "nvarchar under varchar",
		before: "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n nvarchar(20) NULL);\n",
		after:  "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n varchar(20) NULL);\n",
		insert: "INSERT INTO dbo.t VALUES (1, N'Привет')",
		held:   "nvarchar", value: "Привет",
	},
	{
		name:   "decimal(8,3) under decimal(8,1)",
		before: "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n decimal(8,3) NULL);\n",
		after:  "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n decimal(8,1) NULL);\n",
		insert: "INSERT INTO dbo.t VALUES (1, 1.234)",
		held:   "decimal(8,3)", value: "1.234",
	},
}

// diffVersions writes the migration of before into a new migration directory
// and applies it to target, runs insert there, and writes the migration from
// before to after with env, each diff on a new database scratch makes. It
// answers the directory and the second file's text.
func diffVersions(c *qt.C, target string, scratch func(*qt.C) string, change sqlServerVersionedRounding, env []string) (dir, written string) {
	c.Helper()
	dir = c.TempDir()
	dirURL := "file://" + filepath.ToSlash(dir)
	first := clirun.Run(c, clirun.Compat, clirun.Options{Env: env}, "migrate", "diff", "--dir", dirURL,
		"--to", sqlServerCompatSchemaFile(c, change.before), "--dev-url", scratch(c), "first")
	c.Assert(first.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", first.Stdout, first.Stderr))
	applied := clirun.Run(c, clirun.Compat, clirun.Options{Env: env}, "migrate", "apply", "--dir", dirURL, "--url", target)
	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	_, err := connectDevDialect(c, target).ExecContext(c.Context(), change.insert)
	c.Assert(err, qt.IsNil)
	time.Sleep(time.Second) // the version is a timestamp in seconds, and two files may not share one

	second := clirun.Run(c, clirun.Compat, clirun.Options{Env: env}, "migrate", "diff", "--dir", dirURL,
		"--to", sqlServerCompatSchemaFile(c, change.after), "--dev-url", scratch(c), "second")
	c.Assert(second.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", second.Stdout, second.Stderr))
	files, err := filepath.Glob(filepath.Join(dir, "*_second.sql"))
	c.Assert(err, qt.IsNil)
	c.Assert(files, qt.HasLen, 1)
	text, err := os.ReadFile(files[0])
	c.Assert(err, qt.IsNil)
	return dir, string(text)
}

// TestCompatMigrateApplyRefusesASQLServerRoundingItDiffed_FailurePath writes a
// migration with ptah-compat that puts a column under a type the value its row
// holds does not fit, and applies it. The file carries the check a native
// generated migration carries, so `migrate apply` reads the row on the
// database the file runs on, refuses before the conversion, names the
// request that skips the check, and keeps the column and its value. Without
// the check the server stores ?????? for the Cyrillic text and 1.200 for 1.234,
// and the apply reports success (stokaro/ptah#7492).
func TestCompatMigrateApplyRefusesASQLServerRoundingItDiffed_FailurePath(t *testing.T) {
	for _, change := range sqlServerVersionedRoundings {
		t.Run(change.name, func(t *testing.T) {
			c := qt.New(t)
			target := sqlServerTableOf(c)
			dir, written := diffVersions(c, target, sqlServerScratch, change, nil)

			applied := clirun.Run(c, clirun.Compat, clirun.Options{}, "migrate", "apply",
				"--dir", "file://"+filepath.ToSlash(dir), "--url", target)

			c.Assert(written, qt.Contains, `-- +ptah check kind=rounded-values name="dbo.t.n"`)
			c.Assert(applied.ExitCode, qt.Equals, 1, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
			c.Assert(applied.Stdout+applied.Stderr, qt.Contains, "PTAH_ALLOW_VALUE_ROUNDING=1")
			c.Assert(sqlServerColumnType(c, target), qt.Equals, change.held)
			c.Assert(sqlServerVarcharValue(c, target), qt.Equals, change.value)
		})
	}
}

// TestCompatMigrateApplyRunsASQLServerChangeItDiffedOverFittingValues_HappyPath
// applies the same files over a row whose value the new type holds. The check
// finds no such row, so the conversion runs and the value is unchanged.
func TestCompatMigrateApplyRunsASQLServerChangeItDiffedOverFittingValues_HappyPath(t *testing.T) {
	tests := []struct {
		change      sqlServerVersionedRounding
		insert      string
		want, value string
	}{
		{change: sqlServerVersionedRoundings[0], insert: "INSERT INTO dbo.t VALUES (1, N'cafe')", want: "varchar", value: "cafe"},
		{change: sqlServerVersionedRoundings[1], insert: "INSERT INTO dbo.t VALUES (1, 1.200)", want: "decimal(8,1)", value: "1.2"},
	}
	for _, test := range tests {
		t.Run(test.change.name, func(t *testing.T) {
			c := qt.New(t)
			target := sqlServerTableOf(c)
			change := test.change
			change.insert = test.insert
			dir, _ := diffVersions(c, target, sqlServerScratch, change, nil)

			applied := clirun.Run(c, clirun.Compat, clirun.Options{}, "migrate", "apply",
				"--dir", "file://"+filepath.ToSlash(dir), "--url", target)

			c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
			c.Assert(sqlServerColumnType(c, target), qt.Equals, test.want)
			c.Assert(sqlServerVarcharValue(c, target), qt.Equals, test.value)
		})
	}
}

// sqlServerScratch is a new SQL Server database that holds no table.
func sqlServerScratch(c *qt.C) string {
	c.Helper()
	return sqlServerTableOf(c)
}

// postgresScratch is a new PostgreSQL database that holds no table.
func postgresScratch(c *qt.C) string {
	c.Helper()
	return createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.PostgreSQL), "DROP DATABASE IF EXISTS %s WITH (FORCE)", renameInPath)
}

// postgresRounding puts numeric(8,3) under numeric(8,1) on PostgreSQL, the
// engine strict compatibility runs: it refuses SQL Server, which the
// community binary does not support.
var postgresRounding = sqlServerVersionedRounding{
	before: "CREATE TABLE t (id int NOT NULL PRIMARY KEY, n numeric(8,3) NULL);\n",
	after:  "CREATE TABLE t (id int NOT NULL PRIMARY KEY, n numeric(8,1) NULL);\n",
}

// postgresNType is the type of column n of table t in database.
func postgresNType(c *qt.C, database string) string {
	c.Helper()
	var name string
	c.Assert(connectDevDialect(c, database).QueryRowContext(c.Context(),
		"SELECT format_type(atttypid, atttypmod) FROM pg_attribute WHERE attrelid = 'public.t'::regclass AND attname = 'n'").Scan(&name), qt.IsNil)
	return name
}

// TestCompatMigrateApplyRefusesAPostgreSQLRoundingItDiffed_FailurePath is the
// refusal on PostgreSQL, whose server rounds 1.234 to 1.2 under numeric(8,1)
// without an error too.
func TestCompatMigrateApplyRefusesAPostgreSQLRoundingItDiffed_FailurePath(t *testing.T) {
	c := qt.New(t)
	target := postgresScratch(c)
	change := postgresRounding
	change.insert = "INSERT INTO t VALUES (1, 1.234)"
	dir, written := diffVersions(c, target, postgresScratch, change, nil)

	applied := clirun.Run(c, clirun.Compat, clirun.Options{}, "migrate", "apply",
		"--dir", "file://"+filepath.ToSlash(dir), "--url", target)

	c.Assert(written, qt.Contains, `-- +ptah check kind=rounded-values name="public.t.n"`)
	c.Assert(applied.ExitCode, qt.Equals, 1, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	c.Assert(applied.Stdout+applied.Stderr, qt.Contains, "PTAH_ALLOW_VALUE_ROUNDING=1")
	c.Assert(postgresNType(c, target), qt.Equals, "numeric(8,3)")
}

// TestCompatMigrateDiffStrictWritesNoRoundingCheck_HappyPath writes the same
// migration under PTAH_ATLAS_STRICT_COMPAT=1. Strict mode refuses a Ptah check
// in a migration it applies, so it writes the file the community binary
// writes, with no check, and its own `migrate apply` runs it.
func TestCompatMigrateDiffStrictWritesNoRoundingCheck_HappyPath(t *testing.T) {
	c := qt.New(t)
	target := postgresScratch(c)
	change := postgresRounding
	change.insert = "INSERT INTO t VALUES (1, 1.200)"
	env := append(os.Environ(), "PTAH_ATLAS_STRICT_COMPAT=1")
	dir, written := diffVersions(c, target, postgresScratch, change, env)

	applied := clirun.Run(c, clirun.Compat, clirun.Options{Env: env}, "migrate", "apply",
		"--dir", "file://"+filepath.ToSlash(dir), "--url", target)

	c.Assert(written, qt.Not(qt.Contains), "+ptah")
	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	c.Assert(postgresNType(c, target), qt.Equals, "numeric(8,1)")
}

// TestCompatMigrateApplyNamesTheTypeToKeepForASQLServerTimeText_FailurePath
// writes a migration that puts a datetime column under varchar(18), one
// character less than the English text of 2020-01-01 12:34, and applies it.
// The failed check names nchar(25) and nvarchar(25), which hold the text of
// any value in any language, as the refusal of the plan does, where a check
// that names no type offers only values the new type keeps, and no value of a
// time is written in fewer characters in every language.
func TestCompatMigrateApplyNamesTheTypeToKeepForASQLServerTimeText_FailurePath(t *testing.T) {
	c := qt.New(t)
	target := sqlServerTableOf(c)
	change := sqlServerVersionedRounding{
		before: "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n datetime NULL);\n",
		after:  "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n varchar(18) NULL);\n",
		insert: "INSERT INTO dbo.t VALUES (1, '2020-01-01T12:34:00')",
	}
	dir, written := diffVersions(c, target, sqlServerScratch, change, nil)

	applied := clirun.Run(c, clirun.Compat, clirun.Options{}, "migrate", "apply",
		"--dir", "file://"+filepath.ToSlash(dir), "--url", target)

	c.Assert(written, qt.Contains, `keep="declare nchar(25) or nvarchar(25), which hold the text of any value in any language"`)
	c.Assert(applied.ExitCode, qt.Equals, 1, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	c.Assert(applied.Stdout+applied.Stderr, qt.Contains, "without an error; declare nchar(25) or nvarchar(25), which hold "+
		"the text of any value in any language, or explicitly convert the values in a reviewed migration, "+
		"or ask for the change with PTAH_ALLOW_VALUE_ROUNDING=1")
	c.Assert(sqlServerColumnType(c, target), qt.Equals, "datetime")
}
