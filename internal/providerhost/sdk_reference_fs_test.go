package providerhost_test

import (
	"go/constant"
	"go/types"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"golang.org/x/tools/go/packages"
)

// A table row names one or more features in its first cell.
var (
	featureCell = regexp.MustCompile("(?m)^\\| (`[^|]*) \\|")
	featureName = regexp.MustCompile("`([a-z]+\\.[a-z0-9.-]+)`")
)

// releasedFeatures returns the value of each exported *Feature constant of the
// SDK release that the root module requires.
func releasedFeatures(c *qt.C) []string {
	c.Helper()
	loaded, err := packages.Load(&packages.Config{Mode: packages.NeedTypes | packages.NeedImports | packages.NeedDeps},
		"ptah.run/provider-sdk/provider")
	c.Assert(err, qt.IsNil)
	c.Assert(loaded, qt.HasLen, 1)
	c.Assert(loaded[0].Errors, qt.HasLen, 0)
	scope := loaded[0].Types.Scope()
	var features []string
	for _, name := range scope.Names() {
		features = appendFeature(features, scope.Lookup(name))
	}
	return features
}

func appendFeature(features []string, object types.Object) []string {
	value, ok := object.(*types.Const)
	if !ok || !value.Exported() || !strings.HasSuffix(value.Name(), "Feature") {
		return features
	}
	return append(features, constant.StringVal(value.Val()))
}

// TestTheSDKReferenceListsEveryReleasedFeature holds the reference page to the
// SDK release that the root module requires, both ways. An upgrade to a release
// with a new feature fails here until the page has a row for it.
func TestTheSDKReferenceListsEveryReleasedFeature(t *testing.T) {
	c := qt.New(t)
	page, err := os.ReadFile(filepath.Join("..", "..", "docs", "site", "src", "content", "docs",
		"extend", "write-a-provider", "sdk-reference.md"))
	c.Assert(err, qt.IsNil)

	var documented []string
	for _, cell := range featureCell.FindAllStringSubmatch(string(page), -1) {
		for _, name := range featureName.FindAllStringSubmatch(cell[1], -1) {
			documented = append(documented, name[1])
		}
	}
	released := releasedFeatures(c)
	c.Assert(len(released) > 100, qt.IsTrue, qt.Commentf("the SDK exports %d features", len(released)))

	slices.Sort(documented)
	slices.Sort(released)
	c.Assert(documented, qt.DeepEquals, released)
}
