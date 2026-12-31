//go:build !windows

package pathguard_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/pathguard"
)

func TestEscapingLink(t *testing.T) {
	for _, test := range []struct {
		name    string
		link    string
		target  string
		path    string
		want    string
		escapes bool
	}{
		{name: "no link", link: "other", target: "file", path: "file"},
		{name: "a link inside", link: "link", target: "dir/../file", path: "link"},
		{name: "a missing name", link: "link", target: "file", path: "missing"},
		{name: "a dangling link inside", link: "link", target: "missing", path: "link"},
		{name: "a link out", link: "link", target: "../file", path: "link", want: "link", escapes: true},
		{name: "an absolute link", link: "link", target: "/etc/hosts", path: "link", want: "link", escapes: true},
		{name: "a directory link out", link: "dir/out", target: "../..", path: "dir/out/x", want: "dir/out", escapes: true},
		{name: "a path out", link: "link", target: "file", path: "../x", escapes: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir := t.TempDir()
			c.Assert(os.Mkdir(filepath.Join(dir, "dir"), 0o700), qt.IsNil)
			c.Assert(os.WriteFile(filepath.Join(dir, "file"), nil, 0o600), qt.IsNil)
			c.Assert(os.Symlink(test.target, filepath.Join(dir, test.link)), qt.IsNil)
			root, err := os.OpenRoot(dir)
			c.Assert(err, qt.IsNil)
			t.Cleanup(func() { c.Check(root.Close(), qt.IsNil) })

			link, escapes := pathguard.EscapingLink(root.FS(), test.path)

			c.Assert(link, qt.Equals, test.want)
			c.Assert(escapes, qt.Equals, test.escapes)
		})
	}
}
