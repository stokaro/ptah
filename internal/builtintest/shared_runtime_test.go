package builtintest_test

import (
	"maps"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/sourceguard"
)

// ownRuntime names the untagged test files that assemble a bundled runtime of
// their own, each with the reason. Every other test takes [builtintest.Runtime],
// because one assembly costs more than most assertions.
var ownRuntime = map[string]string{
	"migration/planner/determinism_test.go":              "compares the plans of runtimes that were built independently",
	"migration/schemadiff/determinism_invariant_test.go": "compares the diffs of runtimes that were built independently",
}

var (
	inlineRuntime  = regexp.MustCompile(`must\.Must\(builtin\.New\(\)\)`)
	integrationTag = regexp.MustCompile(`(?m)^//go:build .*\bintegration\b`)
)

// TestTestsShareTheBundledRuntime compares the files that build a runtime inline
// with the list, in both directions. An example shows a caller how to build a
// runtime, and the tests of engine/builtin are about what New builds, so both
// stay out.
func TestTestsShareTheBundledRuntime(t *testing.T) {
	c := qt.New(t)
	root := filepath.Join("..", "..")
	files, err := sourceguard.Files(root, "*_test.go")
	c.Assert(err, qt.IsNil)
	files = slices.DeleteFunc(files, func(name string) bool {
		return path.Base(name) == "example_test.go" || strings.HasPrefix(name, "engine/builtin/") ||
			strings.HasPrefix(name, "internal/builtintest/")
	})
	c.Assert(len(files) > 1000, qt.IsTrue, qt.Commentf("the scan read %d files", len(files)))

	c.Assert(filesWithInlineRuntime(c, root, files), qt.DeepEquals, slices.Sorted(maps.Keys(ownRuntime)), qt.Commentf(
		"take builtintest.Runtime(), or name the file in ownRuntime with the reason it needs a runtime of its own"))
}

// filesWithInlineRuntime returns the files outside the integration contour that
// build a bundled runtime inline, sorted.
func filesWithInlineRuntime(c *qt.C, root string, files []string) []string {
	c.Helper()
	found := make([]string, 0)
	for _, name := range files {
		source, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(name)))
		c.Assert(err, qt.IsNil)
		if inlineRuntime.Match(source) && !integrationTag.Match(source) {
			found = append(found, name)
		}
	}
	slices.Sort(found)
	return found
}
