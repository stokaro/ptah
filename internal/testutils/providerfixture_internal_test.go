package testutils

// White-box testing required: the age that tells an abandoned directory from
// one of a running build is not reachable through KeepFixtureProviders.

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"
)

// A run that was interrupted leaves its fixtures. The next one removes them, and
// leaves the ones of a build that may still run and every other directory.
func TestRemoveAbandonedFixtures(t *testing.T) {
	c := qt.New(t)
	dir := c.TempDir()
	now := time.Now()
	for name, age := range map[string]time.Duration{
		fixtureDirPrefix + "old": 2 * abandonedFixtureAge, fixtureDirPrefix + "new": time.Minute, "other": 2 * abandonedFixtureAge,
	} {
		path := filepath.Join(dir, name)
		c.Assert(os.Mkdir(path, 0o700), qt.IsNil)
		c.Assert(os.Chtimes(path, now.Add(-age), now.Add(-age)), qt.IsNil)
	}

	removeAbandonedFixtures(dir, now)

	entries, err := os.ReadDir(dir)
	c.Assert(err, qt.IsNil)
	var left []string
	for _, entry := range entries {
		left = append(left, entry.Name())
	}
	c.Assert(left, qt.ContentEquals, []string{"other", fixtureDirPrefix + "new"})
}
