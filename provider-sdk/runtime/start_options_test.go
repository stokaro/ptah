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
	missing := filepath.Join(t.TempDir(), "absent")
	for _, test := range []struct {
		name    string
		options runtime.Options
		want    error
		text    string
	}{
		{name: "an argument holding NUL", options: runtime.Options{Args: []string{"--config", "a\x00b"}},
			want: provider.ErrProtocol, text: `.*a launch argument must not contain NUL`},
		{name: "a relative working directory", options: runtime.Options{WorkingDirectory: "provider", HostFeatures: []string{provider.AddressBaseFeature}},
			want: provider.ErrProtocol, text: `.*the working directory and the address base directory must be absolute paths`},
		{name: "a relative address base directory", options: runtime.Options{AddressBaseDirectory: "project"},
			want: provider.ErrProtocol, text: `.*the working directory and the address base directory must be absolute paths`},
		{name: "a working directory the host does not negotiate", options: runtime.Options{WorkingDirectory: t.TempDir()},
			want: provider.ErrProtocol, text: `.*a working directory requires the host feature database\.address-base-directory`},
		{name: "a working directory that does not exist", options: runtime.Options{WorkingDirectory: missing, HostFeatures: []string{provider.AddressBaseFeature}},
			want: runtime.ErrStartup, text: `.*the provider's working directory must be an existing directory`},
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
