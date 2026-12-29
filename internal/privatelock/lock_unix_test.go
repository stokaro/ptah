//go:build unix

package privatelock_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/privatelock"
)

func TestPrivateLocksRejectLinks(t *testing.T) {
	c := qt.New(t)
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("XDG_CACHE_HOME", home)
	path, err := privatelock.Path("dev", "db")
	c.Assert(err, qt.IsNil)
	rel, err := filepath.Rel(home, path)
	c.Assert(err, qt.IsNil)
	c.Assert(filepath.IsLocal(rel), qt.IsTrue)
	otherHome := t.TempDir()
	t.Setenv("HOME", otherHome)
	t.Setenv("XDG_CACHE_HOME", otherHome)
	other, err := privatelock.Path("dev", "db")
	c.Assert(err, qt.IsNil)
	c.Assert(other, qt.Not(qt.Equals), path)
	t.Setenv("HOME", home)
	t.Setenv("XDG_CACHE_HOME", home)
	target := filepath.Join(home, "target")
	c.Assert(os.Symlink(target, path), qt.IsNil)
	_, err = privatelock.Open(path)
	c.Assert(err, qt.ErrorMatches, ".*private regular file.*")
	_, err = os.Stat(target)
	c.Assert(err, qt.ErrorIs, os.ErrNotExist)
	c.Assert(os.Chmod(filepath.Dir(path), 0o755), qt.IsNil)
	_, err = privatelock.Path("dev", "db")
	c.Assert(err, qt.ErrorMatches, ".*lock directory.*must be private.*")
}
