//go:build unix

package cabundle_test

import (
	"io/fs"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cabundle"
)

// TestLoad_FailurePath_Unreadable refuses a bundle the process may not read.
// Windows does not deny a read by mode bits, so the case exists on Unix only.
func TestLoad_FailurePath_Unreadable(t *testing.T) {
	c := qt.New(t)
	path := filepath.Join(c.TempDir(), "ca.pem")
	c.Assert(os.WriteFile(path, []byte("unused"), 0o000), qt.IsNil)

	pool, err := cabundle.Load(path)

	c.Assert(err, qt.ErrorIs, fs.ErrPermission)
	c.Assert(err, qt.ErrorMatches, `read CA bundle: open .*ca\.pem: permission denied`)
	c.Assert(pool, qt.IsNil)
}

// loadPipe runs load over a pipe that has no writer, and gives up after a
// limit. A loader that opens the pipe never returns, so the limit is what
// makes that a failure of one test rather than of the whole run.
func loadPipe(c *qt.C, load func(path string) error) error {
	path := filepath.Join(c.TempDir(), "ca.pem")
	c.Assert(syscall.Mkfifo(path, 0o600), qt.IsNil)
	done := make(chan error, 1)
	go func() { done <- load(path) }()
	select {
	case err := <-done:
		return err
	case <-time.After(10 * time.Second):
		c.Fatal("the loader waits for a writer of the pipe")
		return nil
	}
}

// TestLoad_FailurePath_Pipe refuses a named pipe the way a directory is
// refused. Windows has no named pipe in a directory, so the case exists on
// Unix only.
func TestLoad_FailurePath_Pipe(t *testing.T) {
	c := qt.New(t)

	err := loadPipe(c, func(path string) error {
		_, err := cabundle.Load(path)
		return err
	})

	c.Assert(err, qt.ErrorIs, cabundle.ErrNotRegularFile)
	c.Assert(err, qt.ErrorMatches, `CA bundle .*ca\.pem is not a regular file`)
}

func TestLoadClientPair_FailurePath_Pipe(t *testing.T) {
	c := qt.New(t)

	err := loadPipe(c, func(path string) error {
		_, err := cabundle.LoadClientPair(path, path)
		return err
	})

	c.Assert(err, qt.ErrorIs, cabundle.ErrNotRegularFile)
	c.Assert(err, qt.ErrorMatches, `client certificate .*ca\.pem is not a regular file`)
}
