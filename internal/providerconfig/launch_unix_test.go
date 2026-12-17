//go:build !windows

package providerconfig_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/providerconfig"
)

// directoryWithMode is a manifest entry whose working directory exists with
// the given permissions. Windows has no permission to enter a directory, so
// these tests run elsewhere.
func directoryWithMode(c *qt.C, mode os.FileMode) providerconfig.Installation {
	c.Helper()
	directory := filepath.Join(c.TempDir(), "provider")
	c.Assert(os.Mkdir(directory, 0o700), qt.IsNil)
	c.Assert(os.Chmod(directory, mode), qt.IsNil)
	c.Cleanup(func() { _ = os.Chmod(directory, 0o700) })
	config, err := providerconfig.Decode(launchManifest(c, `,"working_directory":`+quoted(c, directory)))
	c.Assert(err, qt.IsNil)
	return config.Providers[0]
}

// A directory the user cannot enter is no place to start a provider, and
// Verify says so rather than letting the start fail with a message about the
// executable.
func TestVerifyRefusesAWorkingDirectoryThatCannotBeEntered(t *testing.T) {
	c := qt.New(t)
	diagnostic := diagnosticOf(c, directoryWithMode(c, 0).Verify("custom"))
	c.Assert(diagnostic.Code, qt.Equals, "provider_working_directory_missing")
	c.Assert(diagnostic.Message, qt.Equals, workingDirectoryMissing)
}

// Entering a directory needs only its search permission; reading or writing
// it is the provider's business.
func TestVerifyAcceptsAWorkingDirectoryWithOnlySearchPermission(t *testing.T) {
	c := qt.New(t)
	c.Assert(directoryWithMode(c, 0o100).Verify("custom"), qt.IsNil)
}
