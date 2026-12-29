package seed_test

import (
	"bytes"
	"database/sql"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlasurl"
	"ptah.run/internal/cli/seed"
)

func TestNewSeedCommand_Creation(t *testing.T) {
	c := qt.New(t)

	cmd := seed.NewSeedCommand()

	c.Assert(cmd, qt.IsNotNil)
	c.Assert(cmd.Use, qt.Equals, "seed")
	c.Assert(cmd.Short, qt.Contains, "seed")
}

func seedFixture(c *qt.C, env string) (path, output string, runErr error) {
	c.Helper()
	dir := c.TempDir()
	db := filepath.Join(c.TempDir(), "seed.db")
	c.Assert(os.WriteFile(filepath.Join(dir, "001_ok.dev.sql"), []byte("CREATE TABLE t(id int); INSERT INTO t/* gap */SELECT 5-/*minus*/-3;"), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "002_bad.dev.sql"), []byte("INSERT INTO missing VALUES(1);"), 0o600), qt.IsNil)
	cmd := seed.NewSeedCommand()
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs([]string{"--seeds-dir", dir, "--db-url", atlasurl.SQLiteURLFromPath(db), "--env", env, "--verbose"})
	err := cmd.Execute()
	return db, out.String(), err
}

func TestSeedReportsNoMatch(t *testing.T) {
	c := qt.New(t)
	_, out, err := seedFixture(c, "stagin")
	c.Assert(err, qt.IsNil)
	c.Assert(out, qt.Contains, `no seed file matches environment "stagin"`)
	c.Assert(out, qt.Contains, "Available environments: dev")
	c.Assert(out, qt.Not(qt.Contains), "up to date")
}
func TestSeedReportsPartialFailure(t *testing.T) {
	c := qt.New(t)
	path, out, err := seedFixture(c, "dev")
	c.Assert(err, qt.ErrorMatches, `(?s).*002_bad.dev.sql.*`)
	c.Assert(out, qt.Contains, "Matching seeds: 2\nApplied seeds: 1\nSkipped seeds: 0\nApplied: 001_ok.dev.sql")
	c.Assert(out, qt.Not(qt.Contains), "successfully")
	db, err := sql.Open("sqlite", path)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { _ = db.Close() })
	var id int
	c.Assert(db.QueryRow("SELECT id FROM t").Scan(&id), qt.IsNil)
	c.Assert(id, qt.Equals, 8)
}
