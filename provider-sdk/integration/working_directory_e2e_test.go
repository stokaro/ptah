//go:build integration

package integration_test

import (
	"crypto/sha256"
	"encoding/hex"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
	transport "ptah.run/provider-sdk/runtime"
)

// A provider starts in the host's working directory, so a relative file
// address resolves for it as it does for the host. The program names its
// working directory as the session's database.
func TestProviderStartsInTheHostsWorkingDirectory(t *testing.T) {
	c := qt.New(t)
	binary := buildSDKFixture(c, "sdk-working-directory")
	data, err := os.ReadFile(binary)
	c.Assert(err, qt.IsNil)
	checksum := sha256.Sum256(data)
	database := filepath.Join(c.TempDir(), "relative.db")
	invocation, err := filepath.EvalSymlinks(c.TempDir())
	c.Assert(err, qt.IsNil)
	t.Chdir(invocation)

	client := start(c, transport.Options{Executable: binary, SHA256: hex.EncodeToString(checksum[:]), ProviderID: "example.org/fixture",
		RequiredFeatures: []string{provider.InspectFeature, provider.RenderFeature, provider.ExecuteFeature}})
	session, err := client.Open(c.Context(), &protocol.OpenRequest{Engine: "fixture",
		Address: (&url.URL{Scheme: "fixture", Path: "/" + strings.TrimPrefix(filepath.ToSlash(database), "/")}).String()})

	c.Assert(err, qt.IsNil)
	reported, err := filepath.EvalSymlinks(session.GetDatabase())
	c.Assert(err, qt.IsNil)
	c.Assert(reported, qt.Equals, invocation)
}

// addressBaseOptions starts the sdk-address-base program with the arguments
// given and the host features the address base and the database context need.
func addressBaseOptions(c *qt.C, args ...string) transport.Options {
	c.Helper()
	binary := buildSDKFixture(c, "sdk-address-base")
	data, err := os.ReadFile(binary)
	c.Assert(err, qt.IsNil)
	checksum := sha256.Sum256(data)
	return transport.Options{Executable: binary, SHA256: hex.EncodeToString(checksum[:]), ProviderID: "example.org/fixture", Args: args,
		HostFeatures: []string{provider.AddressBaseFeature, provider.DatabaseContextFeature}}
}

// twoDirectories returns the directory a provider starts in, holding the
// configuration its --config argument names, and the directory the host runs
// in. Each holds an app.db, so a provider that resolved fixture:app.db against
// the wrong one would open a database and say nothing.
func twoDirectories(c *qt.C) (working, project string) {
	c.Helper()
	working, err := filepath.EvalSymlinks(c.TempDir())
	c.Assert(err, qt.IsNil)
	project, err = filepath.EvalSymlinks(c.TempDir())
	c.Assert(err, qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(working, "provider.conf"), []byte("read-from-the-working-directory\n"), 0o600), qt.IsNil)
	for _, directory := range []string{working, project} {
		c.Assert(os.WriteFile(filepath.Join(directory, "app.db"), nil, 0o600), qt.IsNil)
	}
	return working, project
}

// A provider that lists the address base feature starts in the working
// directory the host names and with the arguments it names: it reads its
// configuration there. The relative address the host passes still names the
// file in the host's directory, for the resolved context and for the session.
func TestProviderStartsInAWorkingDirectoryOfItsOwn(t *testing.T) {
	c := qt.New(t)
	working, project := twoDirectories(c)
	options := addressBaseOptions(c, "--config", "provider.conf")
	options.WorkingDirectory = working
	t.Chdir(project)

	client := start(c, options)
	resolved, err := client.ResolveDatabaseContext(c.Context(), &protocol.DatabaseContextRequest{Engine: "fixture", Address: "fixture:app.db"})
	c.Assert(err, qt.IsNil)
	session, err := client.Open(c.Context(), &protocol.OpenRequest{Engine: "fixture", Address: "fixture:app.db"})

	c.Assert(err, qt.IsNil)
	c.Assert(session.GetDatabase(), qt.Equals, filepath.Join(project, "app.db"))
	c.Assert(resolved.GetDatabase(), qt.Equals, session.GetDatabase())
	c.Assert(session.GetServerVersion(), qt.Equals, "read-from-the-working-directory")
}

// A host that does not list the feature sends no base. The provider then
// starts in the host's directory and resolves a relative address against its
// working directory, which is the host's.
func TestProviderWithoutAnAddressBaseResolvesAgainstItsDirectory(t *testing.T) {
	c := qt.New(t)
	working, project := twoDirectories(c)
	options := addressBaseOptions(c, "--config", filepath.Join(working, "provider.conf"))
	options.HostFeatures = []string{provider.DatabaseContextFeature}
	t.Chdir(project)

	client := start(c, options)
	session, err := client.Open(c.Context(), &protocol.OpenRequest{Engine: "fixture", Address: "fixture:app.db"})

	c.Assert(err, qt.IsNil)
	c.Assert(client.Description().GetFeatures(), qt.Not(qt.Contains), provider.AddressBaseFeature)
	c.Assert(session.GetDatabase(), qt.Equals, filepath.Join(project, "app.db"))
}

// A provider that does not list the feature cannot start in a working
// directory of its own: it would resolve a relative address against that
// directory. The host refuses it after Describe, so no address reaches it.
func TestProviderWithoutTheFeatureIsRefusedAWorkingDirectory(t *testing.T) {
	c := qt.New(t)
	binary := buildSDKFixture(c, "sdk-working-directory")
	data, err := os.ReadFile(binary)
	c.Assert(err, qt.IsNil)
	checksum := sha256.Sum256(data)

	client, err := startProvider(c.Context(), transport.Options{Executable: binary, SHA256: hex.EncodeToString(checksum[:]), ProviderID: "example.org/fixture",
		WorkingDirectory: c.TempDir(), HostFeatures: []string{provider.AddressBaseFeature}})

	c.Assert(err, qt.ErrorIs, provider.ErrProtocol)
	c.Assert(err, qt.ErrorMatches, `.*the provider does not list database\.address-base-directory, so it cannot start in a working directory of its own.*`)
	c.Assert(client, qt.IsNil)
}

// An address base directory the host names explicitly is also where a
// provider without a working directory of its own starts. A provider that
// does not list the feature receives no base, and resolves a relative address
// against that directory too, so the host's own working directory, which
// differs, never decides the file. The program names its working directory as
// the session's database.
func TestProviderStartsInAnExplicitAddressBaseDirectory(t *testing.T) {
	c := qt.New(t)
	binary := buildSDKFixture(c, "sdk-working-directory")
	data, err := os.ReadFile(binary)
	c.Assert(err, qt.IsNil)
	checksum := sha256.Sum256(data)
	for _, test := range []struct {
		name     string
		features []string
	}{
		{name: "a host that lists the feature", features: []string{provider.AddressBaseFeature}},
		{name: "a host that does not list it", features: nil},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			base, err := filepath.EvalSymlinks(c.TempDir())
			c.Assert(err, qt.IsNil)
			t.Chdir(c.TempDir())
			database := filepath.Join(c.TempDir(), "app.db")

			client := start(c, transport.Options{Executable: binary, SHA256: hex.EncodeToString(checksum[:]), ProviderID: "example.org/fixture",
				AddressBaseDirectory: base, HostFeatures: test.features})
			session, err := client.Open(c.Context(), &protocol.OpenRequest{Engine: "fixture",
				Address: (&url.URL{Scheme: "fixture", Path: "/" + strings.TrimPrefix(filepath.ToSlash(database), "/")}).String()})

			c.Assert(err, qt.IsNil)
			reported, err := filepath.EvalSymlinks(session.GetDatabase())
			c.Assert(err, qt.IsNil)
			c.Assert(reported, qt.Equals, base)
		})
	}
}
