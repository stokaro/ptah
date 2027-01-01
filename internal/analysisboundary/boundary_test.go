package analysisboundary_test

import (
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
)

// analysisTrees are the packages that read SQL, schemas and migrations to say
// something about them.
var analysisTrees = []string{
	"./internal/sqllint/...",
	"./internal/schemalineage/...",
	"./internal/lintcatalog/...",
	"./migration/lint/...",
	"./internal/migrationlintreport/...",
}

// permittedPackages are the packages of this module that an analysis reaches
// and that import os/exec, each with what it starts.
//
// A package added here is a decision someone made. A package reached and absent
// is what this file exists to catch.
var permittedPackages = map[string]string{
	"ptah.run/internal/migrationlintreport": "git, to read the merge base for --git-base",
	"ptah.run/internal/devdocker": "docker, to start the dev database that a docker:// URL of the user names, " +
		"and ssh -G, to resolve a remote Docker endpoint",
	"ptah.run/internal/processcapture": "the command its caller names, with a bound on the output it keeps",
}

// TestAnalysisReachesOnlyThePermittedProcessPackages follows the imports of the
// analysis trees, so a process that starts three packages away counts too. The
// comparison holds in both directions: a permission that nothing needs fails as
// well.
func TestAnalysisReachesOnlyThePermittedProcessPackages(t *testing.T) {
	c := qt.New(t)

	reached := processPackages(c, analysisTrees)

	c.Assert(reached, qt.DeepEquals, slices.Sorted(maps.Keys(permittedPackages)), qt.Commentf(
		"the packages that an analysis reaches and that can start a process changed.\n"+
			"This repository has no written policy for a process that an analysis starts. "+
			"Record a new package in permittedPackages with what it starts and why, or "+
			"write the policy first."))
}

// processPackages returns the packages of this module that the given package
// patterns depend on and that import os/exec, sorted.
func processPackages(c *qt.C, patterns []string) []string {
	c.Helper()
	const format = `{{if .Module}}{{if .Module.Main}}{{$path := .ImportPath}}` +
		`{{range .Imports}}{{if eq . "os/exec"}}{{$path}}{{"\n"}}{{end}}{{end}}{{end}}{{end}}`
	cmd := exec.Command("go", append([]string{"list", "-deps", "-f", format}, patterns...)...) // #nosec G204 -- the patterns are the constants above
	cmd.Dir = repositoryRoot(c)
	output, err := cmd.Output()
	c.Assert(err, qt.IsNil)
	return slices.Sorted(slices.Values(strings.Fields(string(output))))
}

// repositoryRoot walks up to the directory holding go.mod.
func repositoryRoot(c *qt.C) string {
	c.Helper()
	dir, err := os.Getwd()
	c.Assert(err, qt.IsNil)
	for range 8 {
		if _, statErr := os.Stat(filepath.Join(dir, "go.mod")); statErr == nil {
			return dir
		}
		dir = filepath.Dir(dir)
	}
	c.Fatalf("no go.mod above %s", dir)
	return ""
}
