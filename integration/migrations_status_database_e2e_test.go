//go:build integration

package integration_test

import (
	"net/url"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// `ptah migrations status` prints the address it connected with, as
// `ptah migrations up` does: the host and the database stay and the password
// does not.
func TestMigrationsStatusNamesTheDatabaseE2E(t *testing.T) {
	c := qt.New(t)
	target := dbtarget.Scratch(c, dbtarget.PostgreSQL)
	address, err := url.Parse(target)
	c.Assert(err, qt.IsNil)
	password, set := address.User.Password()
	c.Assert(set, qt.IsTrue)
	dir := t.TempDir()
	c.Assert(os.Mkdir(filepath.Join(dir, "migrations"), 0o755), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "migrations", "0000000001_a.up.sql"), []byte("SELECT 1;\n"), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "migrations", "0000000001_a.down.sql"), []byte("SELECT 1;\n"), 0o600), qt.IsNil)

	status := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: dir, Env: clirun.WithoutPtahVariables(os.Environ())},
		"migrations", "status", "--db-url", target, "--migrations-dir", "migrations")

	c.Assert(status.ExitCode, qt.Equals, 0, qt.Commentf("%s", status.Stderr))
	c.Assert(status.Stdout, qt.Contains,
		"Database: "+address.Scheme+"://"+address.User.Username()+":***@"+address.Host+address.Path+"?")
	c.Assert(status.Stdout, qt.Not(qt.Contains), password)
}
