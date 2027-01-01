package analysisboundary_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"maps"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/sourceguard"
)

// findingModels are the types a result is published in as JSON, each with what
// publishes it.
//
// They do not share a type, and programs outside this repository decode some of
// them. Which ones survive a unification is a decision about what those
// programs are promised, and it is not made here (stokaro/ptah#2395). This map
// keeps the number of types visible.
var findingModels = map[string]string{
	"core/lintext.Finding":                   "a lint rule of a feature owner or a provider, which `ptah migrations lint` reports",
	"internal/adoptpreflight.Finding":        "`ptah project adopt --preflight`",
	"internal/agentapi.Problem":              "the agent tools, for a schema that is not valid",
	"internal/agentdiag.Diagnostic":          "the agent tools, for a failed call",
	"internal/agentgate.Diagnostic":          "the agent gate result, governed by ADR 0002, 0005 and 0007",
	"internal/embedrelease.Finding":          "the inference verification record",
	"internal/ociverify.Finding":             "`ptah oci verify`",
	"internal/providerdiagnostic.Diagnostic": "the provider setup guidance in the JSON reports",
	"internal/schemasecurity.Finding":        "`ptah schema security`",
	"internal/sqllint.Finding":               "`ptah sql lint --format json` and the SARIF renderer",
	"migration/lint.Finding":                 "`ptah migrations lint` in every format, and the compat surface",
	"migration/safety.Finding":               "the schema drift reports and the schema review page",
}

// publishedNames are the type names the tree gives a result. A type under
// another name is not found.
var publishedNames = []string{"Finding", "Diagnostic", "Problem"}

// TestEveryPublishedFindingModelIsRecorded reads every package of the module,
// so a type in a new package counts too. The comparison holds in both
// directions: a recorded type that is gone fails as well.
func TestEveryPublishedFindingModelIsRecorded(t *testing.T) {
	c := qt.New(t)

	c.Assert(publishedFindingModels(c), qt.DeepEquals, slices.Sorted(maps.Keys(findingModels)), qt.Commentf(
		"the result types that Ptah publishes as JSON changed.\n"+
			"Record a new one in findingModels with what publishes it, or use one of the "+
			"types that are there."))
}

// publishedFindingModels returns the structs of the module that have one of the
// published names and a field with a JSON name, as package-qualified names.
func publishedFindingModels(c *qt.C) []string {
	c.Helper()
	root := repositoryRoot(c)
	files, err := sourceguard.Files(root, "*.go")
	c.Assert(err, qt.IsNil)
	models := make([]string, 0)
	for _, rel := range files {
		if strings.HasSuffix(rel, "_test.go") || strings.HasPrefix(rel, "provider-sdk/") || strings.Contains(rel, "/testdata/") {
			continue
		}
		file, err := parser.ParseFile(token.NewFileSet(), filepath.Join(root, filepath.FromSlash(rel)), nil, parser.SkipObjectResolution)
		c.Assert(err, qt.IsNil)
		for _, name := range publishedTypes(file) {
			models = append(models, path.Dir(rel)+"."+name)
		}
	}
	slices.Sort(models)
	return models
}

// publishedTypes returns the published result types one file declares.
func publishedTypes(file *ast.File) []string {
	var names []string
	ast.Inspect(file, func(node ast.Node) bool {
		spec, ok := node.(*ast.TypeSpec)
		if !ok || !slices.Contains(publishedNames, spec.Name.Name) {
			return true
		}
		structure, ok := spec.Type.(*ast.StructType)
		if ok && slices.ContainsFunc(structure.Fields.List, hasJSONName) {
			names = append(names, spec.Name.Name)
		}
		return true
	})
	return names
}

// hasJSONName reports whether a struct field carries a json tag.
func hasJSONName(field *ast.Field) bool {
	return field.Tag != nil && strings.Contains(field.Tag.Value, `json:"`)
}
