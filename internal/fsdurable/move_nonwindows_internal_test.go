//go:build !windows

package fsdurable

// White-box testing required: a filesystem that lacks the conditional rename,
// or that and the hard link, is not one a test directory is likely to stand on.
// The two operations are replaced with ones that report themselves unsupported.

import (
	"os"
	"path/filepath"
	"syscall"
	"testing"

	qt "github.com/frankban/quicktest"
)

func noRename(oldPath, newPath string) error {
	return classifyConditionalRename("renameat-noreplace", oldPath, newPath, syscall.ENOTSUP)
}

func noLink(oldPath, newPath string) error {
	return &os.LinkError{Op: "link", Old: oldPath, New: newPath, Err: syscall.ENOTSUP}
}

type moveFallback struct {
	name string
	link func(oldPath, newPath string) error
}

func moveFallbacks() []moveFallback {
	return []moveFallback{{name: "a hard link", link: os.Link}, {name: "an exclusive copy", link: noLink}}
}

func TestMoveFileNoReplace_WithoutTheRename_HappyPath(t *testing.T) {
	for _, fallback := range moveFallbacks() {
		t.Run(fallback.name, func(t *testing.T) {
			c := qt.New(t)
			dir := t.TempDir()
			oldPath, newPath := filepath.Join(dir, "staged"), filepath.Join(dir, "published")
			c.Assert(os.WriteFile(oldPath, []byte("new"), 0o600), qt.IsNil)
			c.Assert(os.Chmod(oldPath, 0o640), qt.IsNil)

			err := moveFileNoReplace(oldPath, newPath, noRename, fallback.link)

			c.Assert(err, qt.IsNil)
			entries, err := os.ReadDir(dir)
			c.Assert(err, qt.IsNil)
			c.Assert(entries, qt.HasLen, 1)
			info, err := os.Stat(newPath)
			c.Assert(err, qt.IsNil)
			c.Assert(info.Mode().Perm(), qt.Equals, os.FileMode(0o640))
			contents, err := os.ReadFile(newPath)
			c.Assert(err, qt.IsNil)
			c.Assert(string(contents), qt.Equals, "new")
		})
	}
}

func TestMoveFileNoReplace_WithoutTheRename_FailurePath(t *testing.T) {
	for _, fallback := range moveFallbacks() {
		t.Run(fallback.name, func(t *testing.T) {
			c := qt.New(t)
			dir := t.TempDir()
			oldPath, newPath := filepath.Join(dir, "staged"), filepath.Join(dir, "published")
			c.Assert(os.WriteFile(oldPath, []byte("new"), 0o600), qt.IsNil)
			c.Assert(os.WriteFile(newPath, []byte("existing"), 0o600), qt.IsNil)

			exists := moveFileNoReplace(oldPath, newPath, noRename, fallback.link)
			missing := moveFileNoReplace(filepath.Join(dir, "missing"), filepath.Join(dir, "other"), noRename, fallback.link)

			c.Assert(exists, qt.ErrorIs, os.ErrExist)
			c.Assert(missing, qt.ErrorIs, os.ErrNotExist)
			contents, err := os.ReadFile(newPath)
			c.Assert(err, qt.IsNil)
			c.Assert(string(contents), qt.Equals, "existing")
			_, err = os.Stat(oldPath)
			c.Assert(err, qt.IsNil)
		})
	}
}

// A copy that fails takes its destination with it, so a reader never finds the
// start of a file. A directory opens like a file and fails at the first read.
func TestMoveFileNoReplace_RemovesACopyThatFails(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	oldPath, newPath := filepath.Join(dir, "staged"), filepath.Join(dir, "published")
	c.Assert(os.Mkdir(oldPath, 0o700), qt.IsNil)

	err := moveFileNoReplace(oldPath, newPath, noRename, noLink)

	c.Assert(err, qt.ErrorIs, syscall.EISDIR)
	entries, err := os.ReadDir(dir)
	c.Assert(err, qt.IsNil)
	c.Assert(entries, qt.HasLen, 1)
	c.Assert(entries[0].Name(), qt.Equals, "staged")
}

// A volume that refuses the flag is told apart from a failed rename, under
// each of the numbers the error has.
func TestClassifyConditionalRename_Unsupported(t *testing.T) {
	for _, number := range []syscall.Errno{syscall.EINVAL, syscall.ENOSYS, syscall.EOPNOTSUPP, syscall.ENOTSUP} {
		t.Run(number.Error(), func(t *testing.T) {
			c := qt.New(t)

			err := classifyConditionalRename("renameat-noreplace", "old", "new", number)

			c.Assert(err, qt.ErrorIs, ErrConditionalPublicationUnsupported)
		})
	}
}
