package sourceguard_test

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/sourceguard"
)

func TestFilesReadsTheWorkingTree(t *testing.T) {
	t.Parallel()
	c := qt.New(t)
	root := t.TempDir()
	c.Assert(exec.Command("git", "-C", root, "init", "--quiet").Run(), qt.IsNil)
	old := filepath.Join(root, "old.go")
	c.Assert(os.WriteFile(old, []byte("package sample\n"), 0o600), qt.IsNil)
	c.Assert(exec.Command("git", "-C", root, "add", "--force", "old.go").Run(), qt.IsNil)
	c.Assert(os.Rename(old, filepath.Join(root, "new name.go")), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(root, ".gitignore"), []byte("!new name.go\nignored.go\n"), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(root, "ignored.go"), []byte("package sample\n"), 0o600), qt.IsNil)
	files, err := sourceguard.Files(root, "*.go")
	c.Assert(err, qt.IsNil)
	c.Assert(files, qt.DeepEquals, []string{"new name.go"})
	_, err = sourceguard.GoFiles(root)
	c.Assert(err, qt.ErrorMatches, "Go file count unexpectedly low: 1")
}
