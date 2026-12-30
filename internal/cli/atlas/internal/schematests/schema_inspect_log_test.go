package schematests_test

import (
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlasurl"
	"ptah.run/internal/cli/atlas/internal/atlastest"
)

func TestCompatHiddenLogExplicitFormatPrecedence(t *testing.T) {
	c := qt.New(t)
	path := filepath.Join(c.TempDir(), "app.db")
	seedStatsSQLite(c, path, "CREATE TABLE users (id INTEGER PRIMARY KEY);")
	c.Setenv("PTAH_FORMAT", "json")
	c.Setenv("PTAH_LOG", "unrecognized")
	args := []string{"schema", "inspect", "--url", atlasurl.SQLiteURLFromPath(path)}
	for _, flag := range []string{"--format", "--log"} {
		out, err := atlastest.RunCompatOutput(append(args, flag, "{{ sql . }}")...)
		c.Assert(err, qt.IsNil, qt.Commentf("%s: %s", flag, out))
		c.Assert(out, qt.Contains, "CREATE TABLE")
	}
	out, err := atlastest.RunCompatOutput(args...)
	c.Assert(err, qt.IsNil)
	c.Assert(out, qt.Equals, "json")
	out, err = atlastest.RunCompatOutput(append(args, "--log", "x", "--format", "y")...)
	c.Assert(err, qt.IsNotNil)
	c.Assert(out, qt.Contains, "[log format]")
}
