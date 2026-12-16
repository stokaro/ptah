//go:build integration && !windows

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
)

// The host runs in a symbolic link to a project directory and passes
// fixture:../app.db. The operating system resolves .. after the link, so the
// host means the app.db beside the project; the app.db beside the link is what
// cleaning the joined path would name. A provider opens the first, whether the
// host sends its directory as the address base or sends none. The file is
// Unix-only because creating a symbolic link on Windows needs a privilege a
// test cannot assume.
func TestProviderResolvesAClimbThroughASymbolicLink(t *testing.T) {
	for _, test := range []struct {
		name     string
		features []string
	}{
		{name: "the host sends its directory", features: []string{provider.AddressBaseFeature, provider.DatabaseContextFeature}},
		{name: "the host sends no base", features: []string{provider.DatabaseContextFeature}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			root, err := filepath.EvalSymlinks(c.TempDir())
			c.Assert(err, qt.IsNil)
			project := filepath.Join(root, "real", "project")
			c.Assert(os.MkdirAll(project, 0o700), qt.IsNil)
			c.Assert(os.WriteFile(filepath.Join(project, "provider.conf"), []byte("beside-the-project\n"), 0o600), qt.IsNil)
			for _, database := range []string{filepath.Join(root, "real", "app.db"), filepath.Join(root, "app.db")} {
				c.Assert(os.WriteFile(database, nil, 0o600), qt.IsNil)
			}
			link := filepath.Join(root, "link")
			c.Assert(os.Symlink(project, link), qt.IsNil)
			options := addressBaseOptions(c, "--config", "provider.conf")
			options.HostFeatures = test.features
			t.Chdir(link)

			client := start(c, options)
			session, err := client.Open(c.Context(), &protocol.OpenRequest{Engine: "fixture", Address: "fixture:../app.db"})

			c.Assert(err, qt.IsNil)
			opened, err := os.Stat(session.GetDatabase())
			c.Assert(err, qt.IsNil)
			meant, err := os.Stat(filepath.Join(root, "real", "app.db"))
			c.Assert(err, qt.IsNil)
			c.Assert(os.SameFile(opened, meant), qt.IsTrue, qt.Commentf("the provider opened %s", session.GetDatabase()))
		})
	}
}
