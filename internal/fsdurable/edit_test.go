package fsdurable_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/fsdurable"
)

func TestEditPreservesAChangedDestination(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	path := filepath.Join(dir, "input")
	c.Assert(os.WriteFile(path, []byte("original"), 0o600), qt.IsNil)
	info, err := os.Stat(path)
	c.Assert(err, qt.IsNil)
	edit, err := fsdurable.StageEdit(path, info, []byte("ours"))
	c.Assert(err, qt.IsNil)
	defer edit.Discard()
	c.Assert(os.WriteFile(path, []byte("other update"), 0o600), qt.IsNil)
	c.Assert(edit.Commit(), qt.ErrorIs, fsdurable.ErrDestinationChanged)
	got, err := os.ReadFile(path)
	c.Assert(err, qt.IsNil)
	c.Assert(string(got), qt.Equals, "other update")
}
