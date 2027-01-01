//go:build linux || darwin

package providerinstall_test

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"crypto/rand"
	"os"
	"os/exec"
	"os/signal"
	"syscall"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/providerdiagnostic"
	"ptah.run/internal/providerinstall"
)

// A store copied by a tool that drops file modes holds an executable that
// cannot start, and an install repairs it as it repairs changed bytes.
// Windows decides by the file's name and has no such mode.
func TestInstall_RepairsAnExecutableThatLostItsExecuteBit(t *testing.T) {
	c := qt.New(t)
	srv := newServer(c, provider("0.2.0", 25, 0))
	i := discovering(c, srv)
	first, err := i.Install(c.Context(), "ydb", "")
	c.Assert(err, qt.IsNil)
	c.Assert(os.Chmod(first.Executable, 0o600), qt.IsNil)

	second, err := i.Install(c.Context(), "ydb", "")

	c.Assert(err, qt.IsNil)
	c.Assert(second.Installed, qt.IsTrue)
	c.Assert(second.SHA256, qt.Equals, first.SHA256)
	_, err = exec.LookPath(second.Executable)
	c.Assert(err, qt.IsNil)
}

// compressedArchive is a provider archive of executable, compressed, which the
// archives of the release fixtures are not.
func compressedArchive(executable []byte) []byte {
	var archive bytes.Buffer
	compressor := gzip.NewWriter(&archive)
	writer := tar.NewWriter(compressor)
	_ = writer.WriteHeader(&tar.Header{Name: "ptah-plugin-ydb", Typeflag: tar.TypeReg, Mode: 0o755, Size: int64(len(executable))})
	_, _ = writer.Write(executable)
	_ = writer.Close()
	_ = compressor.Close()
	return archive.Bytes()
}

// fileLimit is more than any file this process writes but the archive and the
// executable of the test below, the log that go test keeps of it included.
const fileLimit = 1 << 20

// limitFileSize makes each write past fileLimit in this process fail, as a
// write to a full store does, until the test ends. A test that calls it does
// not run in parallel with another.
func limitFileSize(c *qt.C) {
	c.Helper()
	signal.Ignore(syscall.SIGXFSZ)
	var before syscall.Rlimit
	c.Assert(syscall.Getrlimit(syscall.RLIMIT_FSIZE, &before), qt.IsNil)
	c.Cleanup(func() {
		c.Check(syscall.Setrlimit(syscall.RLIMIT_FSIZE, &before), qt.IsNil)
		signal.Reset(syscall.SIGXFSZ)
	})
	limited := before
	limited.Cur = fileLimit
	c.Assert(syscall.Setrlimit(syscall.RLIMIT_FSIZE, &limited), qt.IsNil)
}

// A store that takes no more bytes is a failure of the store, whichever file
// reaches the limit. Random bytes do not compress, so the download reaches it
// first. Equal bytes do, so the archive fits and its executable does not.
func TestInstall_AFullStoreIsAStoreFailure(t *testing.T) {
	random := make([]byte, 2*fileLimit)
	_, _ = rand.Read(random)
	for _, test := range []struct {
		name       string
		executable []byte
		text       string
	}{
		{name: "the archive", executable: random, text: `cannot write the download file: write .*archive\.tar\.gz: file too large`},
		{name: "the executable", executable: bytes.Repeat([]byte{'x'}, 2*fileLimit), text: `cannot write the executable: write .*ptah-plugin-ydb: file too large`},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			srv := newServer(c, withArchive(compressedArchive(test.executable)))
			i := discovering(c, srv)
			limitFileSize(c)

			result, err := i.Install(c.Context(), "ydb", "")

			c.Assert(result, qt.DeepEquals, providerinstall.Result{})
			var diagnostic *providerdiagnostic.Diagnostic
			c.Assert(err, qt.ErrorAs, &diagnostic)
			c.Assert(diagnostic.Code, qt.Equals, providerinstall.CodeStoreFailed)
			c.Assert(err, qt.ErrorIs, syscall.EFBIG)
			c.Assert(err, qt.ErrorMatches, test.text)
		})
	}
}
