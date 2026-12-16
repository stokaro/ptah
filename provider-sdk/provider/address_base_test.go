package provider_test

import (
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
)

// withAddressBase returns description with the provider listing
// AddressBaseFeature.
func withAddressBase(description *protocol.Description) *protocol.Description {
	description.Features = append(description.Features, provider.AddressBaseFeature)
	return description
}

func TestAddressPath_HappyPath(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	elsewhere := t.TempDir()
	tests := []struct {
		name, base, path, want string
	}{
		{name: "a relative path resolves against the base", base: base, path: filepath.Join(".", "app.db"), want: filepath.Join(base, "app.db")},
		{name: "a relative path climbs from the base", base: base, path: filepath.Join("..", "app.db"), want: filepath.Join(filepath.Dir(base), "app.db")},
		{name: "an absolute path is kept", base: base, path: filepath.Join(elsewhere, "app.db"), want: filepath.Join(elsewhere, "app.db")},
		{name: "no base keeps a relative path for the working directory", base: "", path: filepath.Join(".", "app.db"), want: filepath.Join(".", "app.db")},
		{name: "an empty path is kept", base: base, path: "", want: ""},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			c := qt.New(t)
			c.Assert(provider.AddressPath(test.base, test.path), qt.Equals, test.want)
		})
	}
}

// Each request that carries an address accepts a clean absolute base once
// both sides list the feature.
func TestAddressBaseRequests_HappyPath(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	c := qt.New(t)
	c.Assert(provider.ValidateOpenRequest(withAddressBase(description()),
		&protocol.OpenRequest{Engine: "fixture", Address: "fixture:app.db", AddressBaseDirectory: base}), qt.IsNil)
	c.Assert(provider.ValidateDatabaseContextRequest(withAddressBase(contextDescription()),
		&protocol.DatabaseContextRequest{Engine: "fixture", Address: "fixture:app.db", AddressBaseDirectory: base}), qt.IsNil)
	c.Assert(provider.ValidateProvisionDevRequest(withAddressBase(devCleanupDescription()),
		&protocol.ProvisionDevRequest{Engine: devEngineID(), Address: realmAddress, AddressBaseDirectory: base}), qt.IsNil)
	negotiated := provider.NegotiatedDescription(withAddressBase(description()), []string{provider.AddressBaseFeature})
	c.Assert(negotiated.GetFeatures(), qt.Contains, provider.AddressBaseFeature)
}

func TestAddressBaseRequests_FailurePath(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	tests := []struct {
		name        string
		description *protocol.Description
		base        string
		want        string
	}{
		{name: "a base the host did not negotiate", description: provider.NegotiatedDescription(withAddressBase(contextDescription()), []string{provider.DatabaseContextFeature}), base: base,
			want: `.*an address base directory requires database\.address-base-directory`},
		{name: "a base from a provider that does not list the feature", description: contextDescription(), base: base,
			want: `.*an address base directory requires database\.address-base-directory`},
		{name: "a relative base", description: withAddressBase(contextDescription()), base: "project",
			want: `.*the address base directory must be a clean absolute path`},
		{name: "a base that is not clean", description: withAddressBase(contextDescription()), base: base + string(filepath.Separator) + "." + string(filepath.Separator),
			want: `.*the address base directory must be a clean absolute path`},
		{name: "a base on two lines", description: withAddressBase(contextDescription()), base: base + "\nother",
			want: `.*the address base directory must be a clean absolute path`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			c := qt.New(t)
			open := provider.ValidateOpenRequest(test.description, &protocol.OpenRequest{Engine: "fixture", Address: "fixture:app.db", AddressBaseDirectory: test.base})
			c.Assert(open, qt.ErrorIs, provider.ErrProtocol)
			c.Assert(open, qt.ErrorMatches, test.want)
			resolved := provider.ValidateDatabaseContextRequest(test.description,
				&protocol.DatabaseContextRequest{Engine: "fixture", Address: "fixture:app.db", AddressBaseDirectory: test.base})
			c.Assert(resolved, qt.ErrorIs, provider.ErrProtocol)
			c.Assert(resolved, qt.ErrorMatches, test.want)
		})
	}
	t.Run("a dev database request with a base the host did not negotiate", func(t *testing.T) {
		t.Parallel()
		c := qt.New(t)
		err := provider.ValidateProvisionDevRequest(devCleanupDescription(),
			&protocol.ProvisionDevRequest{Engine: devEngineID(), Address: realmAddress, AddressBaseDirectory: base})
		c.Assert(err, qt.ErrorIs, provider.ErrProtocol)
		c.Assert(err, qt.ErrorMatches, `.*an address base directory requires database\.address-base-directory`)
	})
}
