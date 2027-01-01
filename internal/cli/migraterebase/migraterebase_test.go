package migraterebase_test

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/atlasurl"
	"ptah.run/internal/cli/internal/exitcode"
	"ptah.run/internal/cli/migraterebase"
	"ptah.run/internal/migratesum"
	"ptah.run/migration/migrationfile"
	"ptah.run/migration/migrator"
)

func fixture(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	for _, v := range []string{"0000000001_first", "0000000002_second", "0000000003_third"} {
		if err := os.WriteFile(filepath.Join(dir, v+".up.sql"), []byte("CREATE TABLE t (id int);\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, v+".down.sql"), []byte("DROP TABLE t;\n"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := migratesum.WriteWithFormat(dir, migrationfile.DirFormatPtah); err != nil {
		t.Fatal(err)
	}
	return dir
}

func execute(args ...string) (string, error) {
	cmd := migraterebase.NewMigrateRebaseCommand()
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs(args)
	err := cmd.Execute()
	return out.String(), err
}

func TestRebase_MovesToEndAndRehashes(t *testing.T) {
	c := qt.New(t)
	dir := fixture(t)

	stdout, err := execute("--migrations-dir", dir, "--version", "1")
	c.Assert(err, qt.IsNil)
	c.Assert(stdout, qt.Contains, "Rebased migration 1 to ")

	_, statErr := os.Stat(filepath.Join(dir, "0000000001_first.up.sql"))
	c.Assert(os.IsNotExist(statErr), qt.IsTrue)
	res, err := migratesum.VerifyDir(dir)
	c.Assert(err, qt.IsNil)
	c.Assert(res.OK(), qt.IsTrue)
}

func TestRebase_AlreadyLast(t *testing.T) {
	c := qt.New(t)
	dir := fixture(t)
	_, err := execute("--migrations-dir", dir, "--version", "3")
	c.Assert(err, qt.ErrorMatches, `migration version 3 is already last.*`)
	c.Assert(exitcode.Code(err, 0), qt.Equals, 2)
}

// A second version in one run is checked against the database like the first,
// before a file is renamed.
func TestRebase_RefusesAnAppliedVersionAmongSeveral(t *testing.T) {
	c := qt.New(t)
	dir := c.TempDir()
	for name, sql := range map[string]string{
		"0000000001_first.up.sql": "CREATE TABLE first (id INTEGER);\n", "0000000001_first.down.sql": "DROP TABLE first;\n",
		"0000000002_second.up.sql": "CREATE TABLE second (id INTEGER);\n", "0000000002_second.down.sql": "DROP TABLE second;\n",
	} {
		c.Assert(os.WriteFile(filepath.Join(dir, name), []byte(sql), 0o600), qt.IsNil)
	}
	url := atlasurl.SQLiteURLFromPath(filepath.Join(c.TempDir(), "target.db"))
	conn, err := dbschema.ConnectToDatabase(c.Context(), url)
	c.Assert(err, qt.IsNil)
	applied, err := migrator.NewFSMigrator(conn, os.DirFS(dir))
	c.Assert(err, qt.IsNil)
	c.Assert(applied.MigrateTo(c.Context(), 1), qt.IsNil)
	c.Assert(conn.Close(), qt.IsNil)

	_, err = execute("--migrations-dir", dir, "--db-url", url, "--version", "2", "--version", "1")

	c.Assert(err, qt.ErrorMatches, `migration version 1 is already applied; .*`)
	for _, name := range []string{"0000000001_first.up.sql", "0000000002_second.up.sql"} {
		_, statErr := os.Stat(filepath.Join(dir, name))
		c.Assert(statErr, qt.IsNil)
	}
}

func TestRebase_MovesSeveralInOneRun(t *testing.T) {
	c := qt.New(t)
	dir := fixture(t)

	stdout, err := execute("--migrations-dir", dir, "--version", "2", "--version", "1")

	c.Assert(err, qt.IsNil)
	c.Assert(stdout, qt.Matches, `(?s).*Rebased migration 2 to \d+\n.*Rebased migration 1 to \d+\n.*Wrote .*ptah\.sum\n`)
	c.Assert(strings.Count(stdout, "Wrote "), qt.Equals, 1)
	res, err := migratesum.VerifyDir(dir)
	c.Assert(err, qt.IsNil)
	c.Assert(res.OK(), qt.IsTrue)
}
