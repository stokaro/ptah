//go:build !windows

package migrateedit_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/migratesum"
	"ptah.run/migration/migrationfile"
)

func TestEdit_RefusesLinkedDirectionsBeforeReplacingEither(t *testing.T) {
	for _, tc := range []struct {
		name  string
		flags []string
	}{
		{"one", []string{"--up-file", "new.sql"}},
		{"both", []string{"--up-file", "new.sql", "--down-file", "new.sql"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			t.Chdir(c.TempDir())
			dir := "migrations"
			c.Assert(os.Mkdir(dir, 0o700), qt.IsNil)
			up := filepath.Join(dir, "0000000001_a.up.sql")
			down := filepath.Join(dir, "0000000001_a.down.sql")
			c.Assert(os.WriteFile(up, []byte("SELECT 1;"), 0o600), qt.IsNil)
			c.Assert(os.Symlink(filepath.Base(up), down), qt.IsNil)
			c.Assert(os.WriteFile("new.sql", []byte("SELECT 2;"), 0o600), qt.IsNil)
			_, err := migratesum.WriteWithFormat(dir, migrationfile.DirFormatPtah)
			c.Assert(err, qt.IsNil)
			args := append([]string{"--migrations-dir", dir, "--version", "1"}, tc.flags...)
			_, err = execute(args...)
			c.Assert(err, qt.ErrorMatches, "cannot edit the migration: the up and down paths name the same file")
			body, err := os.ReadFile(up)
			c.Assert(err, qt.IsNil)
			c.Assert(string(body), qt.Equals, "SELECT 1;")
			link, err := os.Readlink(down)
			c.Assert(err, qt.IsNil)
			c.Assert(link, qt.Equals, filepath.Base(up))
			res, err := migratesum.VerifyDir(dir)
			c.Assert(err, qt.IsNil)
			c.Assert(res.OK(), qt.IsTrue)
		})
	}
}
