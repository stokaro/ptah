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
// engine needs, so no program Ptah ships may link them: the MongoDB driver and
// its BSON codec, the YDB SDK, the Spanner client and its database/sql driver,
// and the DuckDB drivers.
var driverModulePrefixes = []string{
	"go.mongodb.org/",
	"github.com/ydb-platform/",
	"cloud.google.com/go/spanner",
	"github.com/googleapis/go-sql-spanner",
	"github.com/marcboeker/go-duckdb",
	"github.com/duckdb/",
}

// shippedBuild is one program .goreleaser.yaml builds for a release, with the
// environment and the platforms it is built for.
type shippedBuild struct {
	Main   string   `yaml:"main"`
	Env    []string `yaml:"env"`
	Goos   []string `yaml:"goos"`
	Goarch []string `yaml:"goarch"`
}

// buildTarget is one go list run: the environment of a build on one platform,
// and the programs built with it.
type buildTarget struct {
	env      []string
	programs []string
}

// buildTargets groups the programs of builds by the environment each is built
// with on each of its platforms, so one go list run answers for every program
// built the same way. A module a file of one platform links is then seen on
// that platform whichever host runs the test.
func buildTargets(builds []shippedBuild) []buildTarget {
	var targets []buildTarget
	for _, build := range builds {
		program := "ptah.run/" + strings.TrimPrefix(build.Main, "./")
		for _, goos := range build.Goos {
			for _, goarch := range build.Goarch {
				env := append(slices.Clone(build.Env), "GOOS="+goos, "GOARCH="+goarch)
				i := slices.IndexFunc(targets, func(target buildTarget) bool { return slices.Equal(target.env, env) })
				if i < 0 {
					targets = append(targets, buildTarget{env: env})
					i = len(targets) - 1
				}
				targets[i].programs = append(targets[i].programs, program)
			}
		}
	}
	return targets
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

// linkedModules lists the modules the given packages link when built with env.
// go list fails, and the test with it, when a package of the graph has no file
// that builds there.
func linkedModules(c *qt.C, env []string, packages ...string) []string {
	args := append([]string{"-deps", "-f", "{{with .Module}}{{.Path}}{{end}}"}, packages...)
	modules := strings.Fields(goList(c, env, args...))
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
// provider's module or a driver only its engine needs, on any platform the
// release builds it for, and each builds without cgo.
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

	control := []string{"github.com/stokaro/ptah-mongodb-plugin", "go.mongodb.org/mongo-driver/v2", "github.com/ydb-platform/ydb-go-sdk/v3", "ptah.run"}
	c.Assert(providerOnlyModules(control), qt.DeepEquals, []string{"github.com/stokaro/ptah-mongodb-plugin", "go.mongodb.org/mongo-driver/v2", "github.com/ydb-platform/ydb-go-sdk/v3"})

	targets := buildTargets(builds)
	c.Assert(targets, qt.Not(qt.HasLen), 0)
	for _, target := range targets {
		linked := linkedModules(c, target.env, target.programs...)
		c.Assert(linked, qt.Contains, "ptah.run", qt.Commentf("%v", target.env))
		c.Assert(len(linked) > 20, qt.IsTrue, qt.Commentf("%v: linked modules: %v", target.env, linked))
		c.Assert(providerOnlyModules(linked), qt.HasLen, 0, qt.Commentf("%v", target.env))
	}
}

// Every platform .goreleaser.yaml builds a program for is a go list run of its
// own, so a module only a darwin or a windows file links is not judged by the
// platform the test happens to run on.
func TestBuildTargetsCoverEveryShippedPlatform(t *testing.T) {
	c := qt.New(t)
	builds := []shippedBuild{
		{Main: "./cmd/a", Env: []string{"CGO_ENABLED=0"}, Goos: []string{"linux", "darwin"}, Goarch: []string{"amd64", "arm64"}},
		{Main: "./cmd/b", Env: []string{"CGO_ENABLED=0"}, Goos: []string{"darwin"}, Goarch: []string{"arm64"}},
	}
	var got []string
	for _, target := range buildTargets(builds) {
		got = append(got, strings.Join(target.env, " ")+": "+strings.Join(target.programs, " "))
	}
	c.Assert(got, qt.DeepEquals, []string{
		"CGO_ENABLED=0 GOOS=linux GOARCH=amd64: ptah.run/cmd/a",
		"CGO_ENABLED=0 GOOS=linux GOARCH=arm64: ptah.run/cmd/a",
		"CGO_ENABLED=0 GOOS=darwin GOARCH=amd64: ptah.run/cmd/a",
		"CGO_ENABLED=0 GOOS=darwin GOARCH=arm64: ptah.run/cmd/a ptah.run/cmd/b",
	})
}
