//go:build unix

package project_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlasregistry"
)

func TestHCLProjectAdoptionPreservesLinkAndPermissions(t *testing.T) {
	c := qt.New(t)
	c.Setenv(atlasregistry.NamespaceEnvVar, "ghcr.io/acme")
	path := projectFile(c, adoptableProject)
	c.Assert(os.Chmod(path, 0o640), qt.IsNil)
	link := filepath.Join(filepath.Dir(path), "linked.hcl")
	c.Assert(os.Symlink(filepath.Base(path), link), qt.IsNil)
	_, _, err := runInspect(c, "adopt", "--atlas-config", link, "--env", "local")
	c.Assert(err, qt.IsNil)
	target, err := os.Readlink(link)
	c.Assert(err, qt.IsNil)
	c.Assert(target, qt.Equals, filepath.Base(path))
	info, err := os.Stat(path)
	c.Assert(err, qt.IsNil)
	c.Assert(info.Mode().Perm(), qt.Equals, os.FileMode(0o640))
	contents, err := os.ReadFile(path)
	c.Assert(err, qt.IsNil)
	c.Assert(string(contents), qt.Contains, "oci://ghcr.io/acme/acme-migrations:latest")
}
