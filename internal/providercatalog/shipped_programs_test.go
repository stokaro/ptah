package providercatalog_test

import (
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"go.yaml.in/yaml/v3"

	"ptah.run/internal/providercatalog"
)

// driverModulePrefixes are module paths that only an official provider's
// engine needs, so no program Ptah ships may link them. go.mongodb.org holds
// the MongoDB driver and its BSON codec.
var driverModulePrefixes = []string{"go.mongodb.org/"}

// shippedBuild is one program .goreleaser.yaml builds for a release.
type shippedBuild struct {
	Main string   `yaml:"main"`
	Env  []string `yaml:"env"`
}

// shippedBuilds reads the programs a release ships from .goreleaser.yaml.
func shippedBuilds(c *qt.C) []shippedBuild {
	root := strings.TrimSpace(goList(c, nil, "-m", "-f", "{{.Dir}}"))
	raw, err := os.ReadFile(filepath.Join(root, ".goreleaser.yaml"))
	c.Assert(err, qt.IsNil)
	var release struct {
		Builds []shippedBuild `yaml:"builds"`
	}
	c.Assert(yaml.Unmarshal(raw, &release), qt.IsNil)
	return release.Builds
}

func goList(c *qt.C, env []string, args ...string) string {
	command := exec.Command("go", append([]string{"list"}, args...)...) // #nosec G204 -- the arguments are package paths and flags this test names
	command.Env = append(os.Environ(), env...)
	output, err := command.Output()
	c.Assert(err, qt.IsNil)
	return string(output)
}

// linkedModules lists the modules the given packages link when built without
// cgo. go list fails, and the test with it, when a package of the graph has
// no file that builds without cgo.
func linkedModules(c *qt.C, packages ...string) []string {
	args := append([]string{"-deps", "-f", "{{with .Module}}{{.Path}}{{end}}"}, packages...)
	modules := strings.Fields(goList(c, []string{"CGO_ENABLED=0"}, args...))
	slices.Sort(modules)
	return slices.Compact(modules)
}

// providerOnlyModules keeps the modules that belong to an official provider:
// its own module, named by its provider ID, or a driver only its engine needs.
func providerOnlyModules(modules []string) []string {
	var providers []string
	for _, entry := range providercatalog.Entries() {
		providers = append(providers, entry.ProviderID)
	}
	return slices.DeleteFunc(slices.Clone(modules), func(module string) bool {
		owned := slices.ContainsFunc(providers, func(provider string) bool {
			return module == provider || strings.HasPrefix(module, provider+"/")
		})
		driver := slices.ContainsFunc(driverModulePrefixes, func(prefix string) bool {
			return strings.HasPrefix(module, prefix)
		})
		return !owned && !driver
	})
}

// TestShippedProgramsLinkNoProvider holds the rule that an official provider
// is installed separately from Ptah: no program a release ships links a
// provider's module or a driver only its engine needs, and each builds
// without cgo.
//
// The control runs the same matcher over a list holding a provider module and
// the MongoDB driver, so a catalog without provider IDs or an emptied prefix
// list fails the control instead of leaving the rule guarding nothing. The
// floor on the linked modules fails a go list that lists nothing.
func TestShippedProgramsLinkNoProvider(t *testing.T) {
	c := qt.New(t)
	builds := shippedBuilds(c)
	var programs []string
	for _, build := range builds {
		c.Assert(build.Env, qt.Contains, "CGO_ENABLED=0", qt.Commentf("build %s", build.Main))
		programs = append(programs, "ptah.run/"+strings.TrimPrefix(build.Main, "./"))
	}
	c.Assert(programs, qt.Contains, "ptah.run/cmd/ptah")
	c.Assert(programs, qt.Contains, "ptah.run/cmd/ptah-compat")
	c.Assert(programs, qt.Contains, "ptah.run/cmd/ptah-ls")

	control := []string{"github.com/stokaro/ptah-mongodb-plugin", "go.mongodb.org/mongo-driver/v2", "ptah.run"}
	c.Assert(providerOnlyModules(control), qt.DeepEquals, []string{"github.com/stokaro/ptah-mongodb-plugin", "go.mongodb.org/mongo-driver/v2"})

	linked := linkedModules(c, programs...)
	c.Assert(linked, qt.Contains, "ptah.run")
	c.Assert(len(linked) > 20, qt.IsTrue, qt.Commentf("linked modules: %v", linked))
	c.Assert(providerOnlyModules(linked), qt.HasLen, 0)
}
