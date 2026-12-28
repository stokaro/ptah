package providerhost

// White-box testing required: only the launcher sees the private executable path before process startup.

import (
	"crypto/sha256"
	"encoding/hex"
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"
)

func TestLaunchExecutable_PreservesPinnedBytes(t *testing.T) {
	c := qt.New(t)
	const content = "reviewed provider"
	original := filepath.Join(c.TempDir(), "provider.exe")
	c.Assert(os.WriteFile(original, []byte(content), 0o600), qt.IsNil)
	c.Assert(os.Chmod(original, 0o700), qt.IsNil) // #nosec G302 -- only the owner may launch the test fixture.
	digest := sha256.Sum256([]byte(content))
	spec := Spec{Executable: original, SHA256: hex.EncodeToString(digest[:])}
	path, remove, err := launchExecutable(spec)
	c.Assert(err, qt.IsNil)
	c.Cleanup(remove)
	c.Assert(filepath.Dir(path), qt.Not(qt.Equals), filepath.Dir(original))
	c.Assert(os.WriteFile(original, []byte("updated provider"), 0o600), qt.IsNil)

	got, err := os.ReadFile(path)
	c.Assert(err, qt.IsNil)
	c.Assert(string(got), qt.Equals, content)
	remove()
	_, err = os.Stat(filepath.Dir(path))
	c.Assert(err, qt.ErrorIs, fs.ErrNotExist)

	_, _, err = launchExecutable(spec)
	c.Assert(err, qt.ErrorMatches, ".*does not match the pinned SHA-256 digest")
}

func TestLaunchExecutable_UnpinnedPath(t *testing.T) {
	c := qt.New(t)
	spec := Spec{Executable: filepath.Join(c.TempDir(), "provider.exe")}
	path, remove, err := launchExecutable(spec)
	c.Assert(err, qt.IsNil)
	c.Cleanup(remove)
	c.Assert(path, qt.Equals, spec.Executable)
}
