package sourcepull

// White-box testing required: the public call cannot pause a pull between files.
import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/sourcecontent"
)

func TestWriteDirectory_InterruptedPullIsInvisible(t *testing.T) {
	c := qt.New(t)
	out := filepath.Join(c.TempDir(), "migrations")
	files := []sourcecontent.File{{Path: "1_a.sql", Data: []byte("SELECT 1;")}, {Path: "ptah.sum"}}
	_, err := writeDirectory(files, out, func(root *os.Root, name string, data []byte) error {
		c.Assert(create(root, name, data), qt.IsNil)
		_, err := os.Stat(out)
		c.Assert(err, qt.ErrorIs, os.ErrNotExist)
		return os.ErrClosed
	})
	c.Assert(err, qt.ErrorIs, os.ErrClosed)
	_, err = os.Stat(out)
	c.Assert(err, qt.ErrorIs, os.ErrNotExist)
}

func TestWriteDirectory_RefusesRacingDestination(t *testing.T) {
	c := qt.New(t)
	out := filepath.Join(c.TempDir(), "migrations")
	files := []sourcecontent.File{{Path: "1_a.sql", Data: []byte("SELECT 1;")}}
	_, err := writeDirectory(files, out, func(root *os.Root, name string, data []byte) error {
		c.Assert(create(root, name, data), qt.IsNil)
		return os.Mkdir(out, 0o700)
	})
	c.Assert(err, qt.ErrorIs, os.ErrExist)
	c.Assert(err, qt.ErrorMatches, "(?s)install the output directory: .*")
	entries, err := os.ReadDir(out)
	c.Assert(err, qt.IsNil)
	c.Assert(entries, qt.HasLen, 0)
}
