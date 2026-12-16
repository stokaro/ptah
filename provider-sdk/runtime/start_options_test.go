package runtime_test

import (
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/provider-sdk/provider"
	"ptah.run/provider-sdk/runtime"
)

// Start refuses launch options it cannot honor before it starts any process:
// the executable named here does not exist, so a refusal that came from a
// launch would be a startup failure, never these.
func TestStartRefusesLaunchOptions_FailurePath(t *testing.T) {
	existing := t.TempDir()
	missing := filepath.Join(existing, "absent")
	for _, test := range []struct {
		name    string
		options runtime.Options
		want    error
		text    string
	}{
		{name: "an argument holding NUL", options: runtime.Options{Args: []string{"--config", "a\x00b"}},
			want: provider.ErrProtocol, text: `.*a launch argument must not contain NUL`},
		{name: "a relative working directory", options: runtime.Options{WorkingDirectory: "provider", HostFeatures: []string{provider.AddressBaseFeature}},
			want: provider.ErrProtocol, text: `.*the working directory must be an absolute path`},
		{name: "a relative address base directory", options: runtime.Options{AddressBaseDirectory: "project"},
			want: provider.ErrProtocol, text: `.*the address base directory must be a clean absolute path on one line`},
		{name: "an address base directory that is not clean", options: runtime.Options{AddressBaseDirectory: existing + string(filepath.Separator) + ".."},
			want: provider.ErrProtocol, text: `.*the address base directory must be a clean absolute path on one line`},
		{name: "an address base directory holding a control character", options: runtime.Options{AddressBaseDirectory: existing + "\nproject"},
			want: provider.ErrProtocol, text: `.*the address base directory must be a clean absolute path on one line`},
		{name: "a working directory the host does not negotiate", options: runtime.Options{WorkingDirectory: existing},
			want: provider.ErrProtocol, text: `.*a working directory requires the host feature database\.address-base-directory`},
		{name: "a working directory that does not exist", options: runtime.Options{WorkingDirectory: missing, HostFeatures: []string{provider.AddressBaseFeature}},
			want: runtime.ErrStartup, text: `.*the provider's working directory and the address base directory must be existing directories`},
		{name: "an address base directory that does not exist", options: runtime.Options{AddressBaseDirectory: missing},
			want: runtime.ErrStartup, text: `.*the provider's working directory and the address base directory must be existing directories`},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			options := test.options
			options.Executable, options.SHA256, options.ProviderID = filepath.Join(t.TempDir(), "provider"), strings.Repeat("0", 64), "example.org/fixture"

			client, err := runtime.Start(c.Context(), options)

			c.Assert(err, qt.ErrorIs, test.want)
			c.Assert(err, qt.ErrorMatches, test.text)
			c.Assert(client, qt.IsNil)
		})
	}
}
