//go:build !windows

package atlascompat_test

import (
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/atlascompat"
)

// limitFileSize bounds the size of the files this process writes until the
// test ends. A write past the bound fails partway, as one on a full disk does.
func limitFileSize(c *qt.C, size uint64) {
	c.Helper()
	var limit syscall.Rlimit
	c.Assert(syscall.Getrlimit(syscall.RLIMIT_FSIZE, &limit), qt.IsNil)
	bounded := limit
	bounded.Cur = size
	c.Assert(syscall.Setrlimit(syscall.RLIMIT_FSIZE, &bounded), qt.IsNil)
	c.Cleanup(func() { c.Check(syscall.Setrlimit(syscall.RLIMIT_FSIZE, &limit), qt.IsNil) })
}

func TestWriteSumBytes_AFailedWriteKeepsTheOldFile(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	path := filepath.Join(dir, atlascompat.AtlasSumFileName)
	c.Assert(os.WriteFile(path, []byte("old content\n"), 0o600), qt.IsNil)
	sum := &atlascompat.SumFile{
		DirHash: "h1:47DEQpj8HBSa+/TImW+5JCeuQeRkm5NMpJWZG3hSuFU=",
		Entries: []atlascompat.SumEntry{{Name: strings.Repeat("a", 4096) + ".sql", Hash: "h1:x"}},
	}
	limitFileSize(c, 2048)

	err := atlascompat.WriteSumBytes(dir, atlascompat.AtlasSumFileName, sum)

	c.Assert(err, qt.ErrorIs, syscall.EFBIG)
	kept, err := os.ReadFile(path)
	c.Assert(err, qt.IsNil)
	c.Assert(string(kept), qt.Equals, "old content\n")
	entries, err := os.ReadDir(dir)
	c.Assert(err, qt.IsNil)
	c.Assert(entries, qt.HasLen, 1)
}
