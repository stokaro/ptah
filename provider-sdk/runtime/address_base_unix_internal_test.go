//go:build !windows

package runtime

// White-box testing required: which directory the client keeps as its address
// base is observable through a process only on a provider that reports it, and
// a host directory whose name holds a newline also breaks every reply that
// names a path under it. The test reads the unexported choice directly; it is
// split from the other platforms because Windows refuses a newline in a
// directory name.

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/provider-sdk/provider"
)

// A host directory that cannot be sent as a base is not sent: a provider
// started in it resolves a relative address against it, as with a host that
// does not list the feature. A provider that is to start elsewhere would lose
// the host's directory, so Start refuses it.
func TestAddressBaseOfAnUnsendableHostDirectory(t *testing.T) {
	c := qt.New(t)
	root := c.TempDir()
	host := filepath.Join(root, "line\nbreak")
	c.Assert(os.Mkdir(host, 0o700), qt.IsNil)
	t.Chdir(host)

	base, err := addressBase(Options{})
	c.Assert(err, qt.IsNil)
	c.Assert(base, qt.Equals, "")

	base, err = addressBase(Options{WorkingDirectory: root, HostFeatures: []string{provider.AddressBaseFeature}})
	c.Assert(err, qt.ErrorIs, ErrStartup)
	c.Assert(err, qt.ErrorMatches, `.*the host's working directory cannot be sent as the address base directory .*`)
	c.Assert(base, qt.Equals, "")

	base, err = addressBase(Options{AddressBaseDirectory: root})
	c.Assert(err, qt.IsNil)
	c.Assert(base, qt.Equals, root)
}

func TestAddressBaseOfTheHostDirectory(t *testing.T) {
	c := qt.New(t)
	host := c.TempDir()
	t.Chdir(host)

	base, err := addressBase(Options{})

	c.Assert(err, qt.IsNil)
	c.Assert(base, qt.Equals, host)
}

// A shell keeps a leading // in $PWD, and os.Getwd returns it as written. The
// path is not clean, but the directory can still be sent: its path without
// symbolic links names it.
func TestAddressBaseOfAnUncleanHostPath(t *testing.T) {
	c := qt.New(t)
	host := c.TempDir()
	t.Chdir(host)
	t.Setenv("PWD", "/"+host)
	resolved, err := filepath.EvalSymlinks(host)
	c.Assert(err, qt.IsNil)

	base, err := addressBase(Options{WorkingDirectory: host, HostFeatures: []string{provider.AddressBaseFeature}})

	c.Assert(err, qt.IsNil)
	c.Assert(base, qt.Equals, resolved)
}
