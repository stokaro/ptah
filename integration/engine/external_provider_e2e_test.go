//go:build integration

package engine_test

import (
	"go/parser"
	"go/token"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"golang.org/x/mod/modfile"

	"ptah.run/internal/featureinventory"
)

// runExternally builds and runs the program of engine/testdata/program as a
// module of its own, and returns what it printed and the packages it links.
func runExternally(c *qt.C, program string) (output, dependencies string) {
	c.Helper()
	dir, err := os.Getwd()
	c.Assert(err, qt.IsNil)
	root := filepath.Dir(filepath.Dir(dir))
	module, err := os.ReadFile(filepath.Join(root, "go.mod"))
	c.Assert(err, qt.IsNil)
	parsed, err := modfile.Parse("go.mod", module, nil)
	c.Assert(err, qt.IsNil)
	c.Assert(parsed.Go, qt.IsNotNil)
	goDirective := "go " + parsed.Go.Version
	external := c.TempDir()
	anchor, err := os.OpenRoot(external)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { c.Check(anchor.Close(), qt.IsNil) })
	manifest := "module example.org/external\n\n" + goDirective + "\n\nrequire ptah.run v0.0.0\nreplace ptah.run => " + strconv.Quote(root) + "\n"
	c.Assert(anchor.WriteFile("go.mod", []byte(manifest), 0o600), qt.IsNil)
	source, err := os.ReadFile(filepath.Join(root, "engine", "testdata", program, "main.go"))
	c.Assert(err, qt.IsNil)
	c.Assert(anchor.WriteFile("main.go", source, 0o600), qt.IsNil)
	run := exec.CommandContext(c.Context(), "go", "run", "-mod=mod", ".")
	run.Dir, run.Env = external, append(os.Environ(), "GOWORK=off")
	printed, err := run.CombinedOutput()
	c.Assert(err, qt.IsNil, qt.Commentf("%s", printed))
	list := exec.CommandContext(c.Context(), "go", "list", "-mod=mod", "-deps", ".")
	list.Dir, list.Env = external, run.Env
	linked, err := list.CombinedOutput()
	c.Assert(err, qt.IsNil, qt.Commentf("%s", linked))
	return string(printed), string(linked)
}

func TestRuntime_ExternalProviderBuildsWithoutBuiltins(t *testing.T) {
	c := qt.New(t)

	output, dependencies := runExternally(c, "provider")

	c.Assert(output, qt.Equals, "external provider conformance passed\n")
	for _, forbidden := range []string{"ptah.run/engine/builtin", "ptah.run/dialect/", "ptah.run/feature/", "ptah.run/dbschema", "github.com/ydb-platform/"} {
		c.Assert(dependencies, qt.Not(qt.Contains), forbidden)
	}
}

// A program outside this module names a bundled owner and gets a runtime in
// which the owner's Go annotations reach the SQL.
func TestRuntime_ExternalProgramSelectsABundledOwner(t *testing.T) {
	c := qt.New(t)

	output, _ := runExternally(c, "selection")

	c.Assert(strings.TrimSpace(output), qt.Equals, "CREATE EXTENSION \"pg_trgm\";\nCREATE TABLE \"documents\" (\n  \"body\" TEXT\n);")
}

// TestRuntime_ExternalProgramsImportOnlyStableContracts holds the fixtures to
// the contracts an embedder is promised. The compiler already keeps them out of
// internal packages, since they build as other modules; this keeps them to the
// packages docs/public_api.md lists under Stable Embedder API, so a fixture
// cannot pass by leaning on a sample package or on one the ledger never
// classified.
func TestRuntime_ExternalProgramsImportOnlyStableContracts(t *testing.T) {
	c := qt.New(t)
	dir, err := os.Getwd()
	c.Assert(err, qt.IsNil)
	root := filepath.Dir(filepath.Dir(dir))
	module, err := os.ReadFile(filepath.Join(root, "go.mod"))
	c.Assert(err, qt.IsNil)
	ledgerSource, err := os.ReadFile(filepath.Join(root, "docs", "public_api.md"))
	c.Assert(err, qt.IsNil)
	modulePath := featureinventory.ModulePathOf(module)
	ledger, err := featureinventory.ParseLedger(ledgerSource, modulePath)
	c.Assert(err, qt.IsNil)
	c.Assert(ledger.Stable, qt.Contains, modulePath+"/engine")
	for _, program := range []string{"provider", "selection"} {
		t.Run(program, func(t *testing.T) {
			c := qt.New(t)
			imported := moduleImports(c, filepath.Join(root, "engine", "testdata", program, "main.go"), modulePath)
			c.Assert(imported, qt.Contains, modulePath+"/engine")
			for _, path := range imported {
				c.Assert(ledger.Stable, qt.Contains, path, qt.Commentf("the external program imports %s, which is not a stable embedder contract", path))
			}
		})
	}
}

// moduleImports lists the imports of one Go file that name packages of
// modulePath.
func moduleImports(c *qt.C, file, modulePath string) []string {
	c.Helper()
	parsed, err := parser.ParseFile(token.NewFileSet(), file, nil, parser.ImportsOnly)
	c.Assert(err, qt.IsNil)
	var imported []string
	for _, spec := range parsed.Imports {
		path, err := strconv.Unquote(spec.Path.Value)
		c.Assert(err, qt.IsNil)
		if path == modulePath || strings.HasPrefix(path, modulePath+"/") {
			imported = append(imported, path)
		}
	}
	return imported
}
