//go:build !windows

package atlashclfmt_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlashclfmt"
)

func TestCheckPathsWalksALinkedDirectory(t *testing.T) {
	c := qt.New(t)
	root := t.TempDir()
	dir, link := filepath.Join(root, "real"), filepath.Join(root, "link")
	c.Assert(os.MkdirAll(filepath.Join(dir, "sub"), 0o700), qt.IsNil)
	messy := []byte("schema   \"a\" {\n}\n")
	c.Assert(os.WriteFile(filepath.Join(dir, "x.hcl"), messy, 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "sub", "y.hcl"), messy, 0o600), qt.IsNil)
	c.Assert(os.Symlink(dir, link), qt.IsNil)
	c.Assert(os.Symlink(dir, filepath.Join(dir, "loop")), qt.IsNil)
	want := []string{filepath.Join(link, "sub", "y.hcl"), filepath.Join(link, "x.hcl")}
	got, err := atlashclfmt.CheckPaths([]string{link})
	c.Assert(err, qt.IsNil)
	c.Assert(got, qt.DeepEquals, want)
	got, err = atlashclfmt.FormatPaths([]string{link})
	c.Assert(err, qt.IsNil)
	c.Assert(got, qt.DeepEquals, want)
	got, err = atlashclfmt.CheckPaths([]string{dir})
	c.Assert(err, qt.IsNil)
	c.Assert(got, qt.HasLen, 0)
}

func TestFormatFileStagesReplacementAtLinkTarget(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	path, link, original := filepath.Join(dir, "source"), filepath.Join(dir, "link.hcl"), filepath.Join(dir, "original")
	const messy = "schema   \"a\" {\n}\n"
	c.Assert(os.WriteFile(path, []byte(messy), 0o600), qt.IsNil)
	c.Assert(os.Chmod(path, 0o640), qt.IsNil)
	c.Assert(os.Link(path, original), qt.IsNil)
	c.Assert(os.Symlink(path, link), qt.IsNil)
	changed, err := atlashclfmt.FormatFile(link)
	c.Assert(err, qt.IsNil)
	c.Assert(changed, qt.IsTrue)
	dest, err := os.Readlink(link)
	c.Assert(err, qt.IsNil)
	c.Assert(dest, qt.Equals, path)
	info, err := os.Stat(path)
	c.Assert(err, qt.IsNil)
	c.Assert(info.Mode().Perm(), qt.Equals, os.FileMode(0o640))
	c.Assert(readFile(c, path), qt.Equals, "schema \"a\" {\n}\n")
	c.Assert(readFile(c, original), qt.Equals, messy)
}
