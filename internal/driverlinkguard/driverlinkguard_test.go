package driverlinkguard_test

import (
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"golang.org/x/tools/go/packages"
)

// purePaths are the entry points that turn Go structs into SQL. Each one is
// reachable by an embedder who never connects to a database, and each one is a
// separate root because they do not import one another: `core/goschema` parses
// the struct tags, `engine/builtin` writes the DDL, and `migration/planner`
// orders it.
var purePaths = []struct {
	name string
	pkg  string
}{
	{name: "goschema parses the struct tags", pkg: "ptah.run/core/goschema"},
	{name: "renderer writes the DDL", pkg: "ptah.run/engine/builtin"},
	{name: "planner orders it", pkg: "ptah.run/migration/planner"},
}

// driverModules are the modules of the connection layer this module requires
// directly: the database drivers. Every one of them belongs to
// the connection layer under `dbschema`, and none of them has anything to say
// about rendering. [TestConnectionLayerLinksEveryNamedDriver] holds the list to
// that claim, so a name that stopped being linked fails rather than guarding
// nothing.
var driverModules = []string{
	"github.com/ClickHouse/clickhouse-go/v2",
	"github.com/go-sql-driver/mysql",
	"github.com/jackc/pgx/v5",
	"github.com/microsoft/go-mssqldb",
	"github.com/sijms/go-ora/v3",
	"github.com/tursodatabase/libsql-client-go",
	"modernc.org/sqlite",
}

// connectionLayer is the package that opens a database for every dialect, and
// so the one root that has to reach every driver.
const connectionLayer = "ptah.run/dbschema"

// permittedModules is the entire module set a pure path may link, this module
// included.
//
// It is an allowlist rather than a count because a count says nothing about
// which module arrived. `golang.org/x/sys` is here as the platform layer under
// the YAML reader rather than as a dependency any of these packages names.
//
// Growing this list is a decision, not a formality: a module that reaches
// `engine/builtin` reaches every embedder who renders SQL. If the new dependency
// belongs to the connection layer, the import that pulled it in is the defect.
var permittedModules = []string{
	"ptah.run",
	"go.yaml.in/yaml/v3",
	"golang.org/x/sys",
	// The lexical syntax of the PostgreSQL family, Ptah's own module with no
	// dependency, which the shared lexer reads nested comments with.
	"ptah.run/sqlsyntax",
}

// TestPureRenderingPathsLinkNoDatabaseDriver is the invariant: none of the
// three roots reaches a driver module.
//
// The failure prints the import chain rather than the module alone, because the
// edge that has to be cut is nearly never in the package that was changed --
// the one this test was written for ran engine/builtin -> internal/schemaselection
// -> internal/atlasurl, and only the last of those three had ever heard of a
// driver.
func TestPureRenderingPathsLinkNoDatabaseDriver(t *testing.T) {
	for _, test := range purePaths {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			chain := chainToModule(loadRoot(c, test.pkg), func(module string) bool {
				return slices.Contains(driverModules, module)
			})
			c.Assert(chain, qt.IsNil, qt.Commentf(
				"%s links a database driver through:\n\t%s\n"+
					"Rendering SQL from Go structs must not pull the connection layer. "+
					"Cut the edge, or move the symbol the pure side needs into a leaf package.",
				test.pkg, strings.Join(chain, "\n\t-> "),
			))
		})
	}
}

// TestConnectionLayerLinksEveryNamedDriver is the control for the test above.
//
// A driver check that names a module nothing links passes whatever the
// rendering path imports, because there is nothing for it to find. Asked of
// the connection layer, the same walk has to find every named module, which
// shows both that each name is spelled the way the build resolves it and that
// the walk can find a driver at all.
func TestConnectionLayerLinksEveryNamedDriver(t *testing.T) {
	c := qt.New(t)
	root := loadRoot(c, connectionLayer)
	for _, module := range driverModules {
		t.Run(module, func(t *testing.T) {
			c := qt.New(t)
			chain := chainToModule(root, func(linked string) bool { return linked == module })
			c.Assert(chain, qt.IsNotNil, qt.Commentf(
				"%s does not link %s, so the driver check cannot see it reach a rendering path; "+
					"take the name off driverModules or correct its spelling", connectionLayer, module))
		})
	}
}

// TestPureRenderingPathsLinkOnlyPermittedModules is the same invariant asked
// from the other side, so a driver added to go.mod after this test was written
// is still caught.
func TestPureRenderingPathsLinkOnlyPermittedModules(t *testing.T) {
	for _, test := range purePaths {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			chain := chainToModule(loadRoot(c, test.pkg), func(module string) bool {
				return !slices.Contains(permittedModules, module)
			})
			c.Assert(chain, qt.IsNil, qt.Commentf(
				"%s links a module outside the permitted set through:\n\t%s\n"+
					"Permitted: %s.\n"+
					"Widen the list only when the new dependency belongs on the rendering side.",
				test.pkg, strings.Join(chain, "\n\t-> "), strings.Join(permittedModules, ", "),
			))
		})
	}
}

// loadRoot resolves one root and its whole dependency graph. It asks for the
// module of every package because the invariant is about modules: a package
// path can be renamed, and the driver would arrive under a new name.
func loadRoot(c *qt.C, root string) *packages.Package {
	c.Helper()

	loaded, err := packages.Load(&packages.Config{
		Mode: packages.NeedName | packages.NeedImports | packages.NeedDeps | packages.NeedModule,
	}, root)
	c.Assert(err, qt.IsNil)
	c.Assert(loaded, qt.HasLen, 1)
	c.Assert(packages.PrintErrors(loaded), qt.Equals, 0,
		qt.Commentf("loading %s reported errors", root))

	return loaded[0]
}

func TestLanguageServerNeedsNoDatabase(t *testing.T) {
	c := qt.New(t)
	root := loadRoot(c, "ptah.run/cmd/ptah-ls")
	chain := chainToPackage(root, func(p *packages.Package) bool {
		return p.PkgPath == connectionLayer || p.Module != nil && slices.Contains(driverModules, p.Module.Path)
	})
	c.Assert(chain, qt.IsNil, qt.Commentf("language server dependency: %s", strings.Join(chain, " -> ")))
}

// chainToModule walks the import graph breadth-first and returns the shortest
// import chain from root to a package whose module the predicate accepts, or
// nil when no package in the graph does.
//
// Breadth-first is what makes the failure readable: the shortest chain is the
// one with the fewest packages to argue about, and the edge worth cutting is
// usually its first hop.
func chainToModule(root *packages.Package, want func(module string) bool) []string {
	return chainToPackage(root, func(p *packages.Package) bool { return p.Module != nil && want(p.Module.Path) })
}

func chainToPackage(root *packages.Package, want func(*packages.Package) bool) []string {
	parent := map[string]*packages.Package{root.PkgPath: nil}
	queue := []*packages.Package{root}

	for len(queue) > 0 {
		current := queue[0]
		queue = queue[1:]

		if want(current) {
			return chainTo(current, parent)
		}

		// Sorting keeps the reported chain stable across runs: Imports is a map,
		// and an unsorted walk would name a different equal-length chain each
		// time, which reads as a flapping test rather than one finding.
		for _, path := range sortedKeys(current.Imports) {
			imported := current.Imports[path]
			if _, seen := parent[imported.PkgPath]; seen {
				continue
			}
			parent[imported.PkgPath] = current
			queue = append(queue, imported)
		}
	}
	return nil
}

// chainTo rebuilds the walked path, root first.
func chainTo(target *packages.Package, parent map[string]*packages.Package) []string {
	var chain []string
	for step := target; step != nil; step = parent[step.PkgPath] {
		chain = append(chain, step.PkgPath)
	}
	slices.Reverse(chain)
	return chain
}

func sortedKeys(imports map[string]*packages.Package) []string {
	paths := make([]string, 0, len(imports))
	for path := range imports {
		paths = append(paths, path)
	}
	slices.Sort(paths)
	return paths
}

func TestCommandsLoadNoThemeRegistry(t *testing.T) {
	for _, name := range []string{"ptah", "ptah-compat"} {
		t.Run(name, func(t *testing.T) {
			c := qt.New(t)
			root := loadRoot(c, "ptah.run/cmd/"+name)
			chain := chainToPackage(root, func(p *packages.Package) bool {
				native := p.PkgPath == "ptah.run/internal/cli/root" || p.PkgPath == "ptah.run/internal/cli/assist"
				return name == "ptah-compat" && native || strings.HasPrefix(p.PkgPath, "github.com/alecthomas/chroma/") && (p.Name == "lexers" || p.Name == "styles")
			})
			c.Assert(chain, qt.IsNil, qt.Commentf("unexpected dependency: %s", strings.Join(chain, " -> ")))
		})
	}
}

func TestLocalMigrationsExcludeRemoteClients(t *testing.T) {
	for _, pkg := range []string{"ptah.run/migration/generator", "ptah.run/migration/shadow"} {
		t.Run(pkg, func(t *testing.T) {
			c := qt.New(t)
			chain := chainToModule(loadRoot(c, pkg), remoteClientModule)
			c.Assert(chain, qt.IsNil, qt.Commentf("remote client linked through %s", strings.Join(chain, " -> ")))
		})
	}
}

func remoteClientModule(module string) bool {
	for _, prefix := range []string{"github.com/aws/aws-sdk-go-v2", "github.com/Azure/azure-sdk-for-go", "cloud.google.com/go", "google.golang.org/grpc", "oras.land", "gocloud.dev"} {
		if module == prefix || strings.HasPrefix(module, prefix+"/") {
			return true
		}
	}
	return false
}
