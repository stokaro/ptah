package providerhost

// White-box testing required: hostFeatures is the list the host sends when it
// starts a provider, and nothing exported names it. The fixtures are compared
// with the list itself, since a provider cannot tell a feature the host forgot
// from one it never supported.

import (
	"go/ast"
	"go/constant"
	"go/parser"
	"go/token"
	"go/types"
	"maps"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"golang.org/x/tools/go/packages"

	"ptah.run/provider-sdk/provider"
)

const fixtureModule = "provider-sdk/testdata/fixture"

// unofferedFeatures are the features no fixture offers, each with the reason.
// A feature leaves the map when a fixture offers it.
var unofferedFeatures = map[string]string{
	// An engine sets Engine.query_dialect and lists nothing for it, so no
	// description holds the name. TestProviderQueryDialectReachesTheQueryBuilder
	// fails when the host stops listing it.
	provider.QueryDialectFeature: "the engine's query_dialect field offers it",
	// The host lists no adapter for the settings a provider owns on a common
	// view, so it never reaches one.
	provider.CommonViewFacetsFeature: "Ptah does not act on it",
}

// featureConstants maps the name of each exported *Feature constant of the SDK
// release the root module requires to its value.
func featureConstants(c *qt.C) map[string]string {
	c.Helper()
	loaded, err := packages.Load(&packages.Config{Mode: packages.NeedTypes | packages.NeedImports | packages.NeedDeps}, "ptah.run/provider-sdk/provider")
	c.Assert(err, qt.IsNil)
	c.Assert(loaded, qt.HasLen, 1)
	c.Assert(loaded[0].Errors, qt.HasLen, 0)
	scope := loaded[0].Types.Scope()
	features := make(map[string]string)
	for _, name := range scope.Names() {
		addFeatureConstant(features, scope.Lookup(name))
	}
	return features
}

func addFeatureConstant(features map[string]string, object types.Object) {
	if value, ok := object.(*types.Const); ok && value.Exported() && strings.HasSuffix(value.Name(), "Feature") {
		features[value.Name()] = constant.StringVal(value.Val())
	}
}

// offeredFeatures returns the values of the feature constants the fixture
// programs list: the ones that stand in a list of values, are appended to one,
// or are assigned. A constant a program only compares with, such as one it
// looks for in the host's features, is not listed by it.
func offeredFeatures(c *qt.C) map[string]bool {
	c.Helper()
	constants := featureConstants(c)
	root := filepath.Join("..", "..")
	output, err := exec.CommandContext(c.Context(), "git", "-C", root, "ls-files", "--", fixtureModule+"/**.go").Output()
	c.Assert(err, qt.IsNil)
	files := strings.Fields(string(output))
	c.Assert(len(files) > 100, qt.IsTrue, qt.Commentf("the fixture module has %d Go files", len(files)))
	offered := make(map[string]bool)
	for _, name := range files {
		parsed, err := parser.ParseFile(token.NewFileSet(), filepath.Join(root, name), nil, parser.SkipObjectResolution)
		c.Assert(err, qt.IsNil)
		ast.Inspect(parsed, func(node ast.Node) bool {
			for _, listed := range listedValues(node) {
				addOffered(offered, constants, listed)
			}
			return true
		})
	}
	return offered
}

// listedValues are the expressions a node puts into a list of values.
func listedValues(node ast.Node) []ast.Expr {
	switch value := node.(type) {
	case *ast.CompositeLit:
		return elementValues(value)
	case *ast.AssignStmt:
		return value.Rhs
	case *ast.CallExpr:
		if name, ok := value.Fun.(*ast.Ident); ok && (name.Name == "append" || name.Name == "add") {
			return value.Args
		}
	}
	return nil
}

func elementValues(literal *ast.CompositeLit) []ast.Expr {
	values := make([]ast.Expr, len(literal.Elts))
	for i, element := range literal.Elts {
		values[i] = element
		if pair, ok := element.(*ast.KeyValueExpr); ok {
			values[i] = pair.Value
		}
	}
	return values
}

func addOffered(offered map[string]bool, constants map[string]string, expression ast.Expr) {
	selector, ok := expression.(*ast.SelectorExpr)
	if !ok {
		return
	}
	if value, known := constants[selector.Sel.Name]; known {
		offered[value] = true
	}
}

// TestHostFeaturesAreTheOnesFixturesOffer compares the two-way features this
// host lists with the ones a fixture program offers, both ways. A feature that
// leaves hostFeatures while a fixture offers it fails here, and so does one that
// joins without a fixture to prove it through a provider process.
func TestHostFeaturesAreTheOnesFixturesOffer(t *testing.T) {
	c := qt.New(t)
	offered := offeredFeatures(c)
	twoWay := slices.Sorted(slices.Values(slices.DeleteFunc(provider.TwoWayFeatures(), func(feature string) bool { return !offered[feature] })))
	proven := slices.Sorted(slices.Values(slices.DeleteFunc(slices.Clone(hostFeatures), func(feature string) bool { return unofferedFeatures[feature] != "" })))

	c.Assert(proven, qt.DeepEquals, twoWay)
}

// TestEveryFeatureHasAFixture holds the one-way features to the same rule: a
// service or a promise of the SDK is offered by a fixture, or named in
// unofferedFeatures with the reason.
func TestEveryFeatureHasAFixture(t *testing.T) {
	c := qt.New(t)
	offered := offeredFeatures(c)

	unexplained := slices.DeleteFunc(slices.Sorted(maps.Values(featureConstants(c))), func(feature string) bool {
		return offered[feature] != (unofferedFeatures[feature] != "")
	})

	c.Assert(unexplained, qt.HasLen, 0, qt.Commentf("offered by no fixture, or both offered and excused: %v", unexplained))
}
