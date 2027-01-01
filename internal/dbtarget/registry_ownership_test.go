package dbtarget_test

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// An integration test that reads a database variable itself knows only the
// spellings whoever wrote it happened to list. Seven PostgreSQL helpers did,
// and a checkout configured with POSTGRES_TEST_URL -- a spelling this registry
// declares -- skipped all seven while reporting passing packages
// (stokaro/ptah#1541). A skip reads as a pass, so nothing was red.
//
// The names come from the registry rather than from a list here, so a synonym
// added there is covered without anyone remembering to add it twice. A name of
// an address variable the registry does not declare is reported too: a server
// a test needs is an engine there, or the test reads an address no other test
// and no gate over the workflow knows.
func TestNoIntegrationTestReadsARegistryVariableDirectly(t *testing.T) {
	c := qt.New(t)
	files := integrationTestFiles(c)
	// A scanner that selects nothing is also green, and that is the failure
	// this gate is most likely to develop.
	c.Assert(len(files) > 100, qt.IsTrue, qt.Commentf("scanned %d files", len(files)))

	offenders := namesAddressVariable(c, files, registryVariables(), separateAddresses)

	c.Assert(offenders, qt.HasLen, 0)
}

// The gate has to see a violation to be worth anything, so the same scan is
// pointed at files that commit one in each shape a read takes, and at the
// names it deliberately leaves alone. The last two rows are one source read
// both ways: a URL variable that names no database is reported until the list
// of allowed names carries it.
func TestNoIntegrationTestReadsARegistryVariableDirectlySelfTest(t *testing.T) {
	for _, test := range []struct {
		name, source  string
		alsoAllowed   []string
		wantOffenders int
	}{
		{name: "a registry variable through Getenv", source: `func f() { _ = os.Getenv("POSTGRES_TEST_DSN") }`, wantOffenders: 1},
		{name: "a registry variable through LookupEnv", source: `func f() { _, _ = os.LookupEnv("CLICKHOUSE_24_10_TEST_URL") }`, wantOffenders: 1},
		{name: "an address outside the registry", source: `func f() { _, _ = os.LookupEnv("PTAH_CLICKHOUSE_REALM_TEST_URL") }`, wantOffenders: 1},
		{name: "a driver address outside the registry", source: `func f() { _ = os.Getenv("ANOTHER_TEST_DSN") }`, wantOffenders: 1},
		{
			name:          "a helper that takes the name",
			source:        "func h(name string) string { v, _ := os.LookupEnv(name); return v }\nfunc f() { _ = h(\"MYSQL_CLEANUP_TEST_DSN\") }",
			wantOffenders: 1,
		},
		{name: "a registry variable through a constant", source: "const legacy = \"CLICKHOUSE_24_10_TEST_URL\"\nfunc f() { _, _ = os.LookupEnv(legacy) }", wantOffenders: 1},
		{name: "an address through a constant", source: "const realm = \"PTAH_REALM_DEV_URL\"\nfunc f() { _ = os.Getenv(realm) }", wantOffenders: 1},
		{name: "a call split over lines", source: "func f() { _ = os.Getenv(\n\t\"POSTGRES_TEST_DSN\",\n) }", wantOffenders: 1},
		{name: "the reference dev database", source: `func f() { _ = os.Getenv("PTAH_ATLAS_REFERENCE_POSTGRES_DEV_URL") }`, wantOffenders: 0},
		{name: "a variable that names no address", source: `func f() { _ = os.Getenv("PTAH_OCI_TEST_REGISTRY") }`, wantOffenders: 0},
		{name: "a variable set for the code under test", source: `func f(t *testing.T) { t.Setenv("PTAH_DB_URL", "sqlite://x") }`, wantOffenders: 0},
		{name: "a variable set for a program", source: `func f(url string) []string { return []string{"POSTGRES_TEST_DSN=" + url} }`, wantOffenders: 0},
		{name: "an unlisted URL that names no database", source: `func f() { _ = os.Getenv("PTAH_TEST_HTTP_PROVIDER_URL") }`, wantOffenders: 1},
		{
			name: "a listed URL that names no database", source: `func f() { _ = os.Getenv("PTAH_TEST_HTTP_PROVIDER_URL") }`,
			alsoAllowed: []string{"PTAH_TEST_HTTP_PROVIDER_URL"}, wantOffenders: 0,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			planted := filepath.Join(c.TempDir(), "planted_live_test.go")
			c.Assert(os.WriteFile(planted, []byte("package x\n\n"+test.source+"\n"), 0o600), qt.IsNil)

			offenders := namesAddressVariable(c, []string{planted}, registryVariables(), slices.Concat(separateAddresses, test.alsoAllowed))

			c.Assert(offenders, qt.HasLen, test.wantOffenders, qt.Commentf("offenders: %v", offenders))
		})
	}
}

// An untagged test that reads a server's address is one no workflow sets up:
// the unit contour has no server, so the test skips there on every run, and the
// integration contour, which refuses a skip, never lists it. Files outside
// integration/ name address variables for other reasons -- a configuration under
// test, a table of documented names -- so only a read is reported here.
func TestNoUntaggedTestReadsAnAddressVariable(t *testing.T) {
	c := qt.New(t)
	files := untaggedTestFiles(c)
	c.Assert(len(files) > 1000, qt.IsTrue, qt.Commentf("scanned %d files", len(files)))

	offenders := readsAddressVariable(c, files, registryVariables())

	c.Assert(offenders, qt.HasLen, 0)
}

func TestNoUntaggedTestReadsAnAddressVariableSelfTest(t *testing.T) {
	for _, test := range []struct {
		name, source  string
		wantOffenders int
	}{
		{name: "an address through Getenv", source: `func f() { _ = os.Getenv("PTAH_VULNERABILITY_POSTGRES_URL") }`, wantOffenders: 1},
		{name: "an address through LookupEnv", source: `func f() { _, _ = os.LookupEnv("ANOTHER_TEST_DSN") }`, wantOffenders: 1},
		{name: "a registry variable", source: `func f() { _ = os.Getenv("POSTGRES_TEST_DSN") }`, wantOffenders: 1},
		{name: "an address through a constant", source: "const live = \"PTAH_LIVE_URL\"\nfunc f() { _ = os.Getenv(live) }", wantOffenders: 1},
		{name: "a call split over lines", source: "func f() { _ = os.Getenv(\n\t\"PTAH_LIVE_URL\",\n) }", wantOffenders: 1},
		{name: "a variable that names no address", source: `func f() { _ = os.Getenv("PATH") }`, wantOffenders: 0},
		{name: "a variable set for the code under test", source: `func f(t *testing.T) { t.Setenv("PTAH_DB_URL", "sqlite://x") }`, wantOffenders: 0},
		{name: "a name in a table", source: `var documented = []string{"PTAH_DB_URL"}`, wantOffenders: 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			planted := filepath.Join(c.TempDir(), "planted_test.go")
			c.Assert(os.WriteFile(planted, []byte("package x\n\n"+test.source+"\n"), 0o600), qt.IsNil)

			offenders := readsAddressVariable(c, []string{planted}, registryVariables())

			c.Assert(offenders, qt.HasLen, test.wantOffenders, qt.Commentf("offenders: %v", offenders))
		})
	}
}

// Every engine the package declares is one Engines returns, so the gates that
// enumerate engines know every variable. The engines are numbered from zero
// without a gap, and the first number with no variable is past the last one.
func TestEnginesListsEveryDeclaredEngine(t *testing.T) {
	c := qt.New(t)
	var declared []dbtarget.Engine
	for engine := dbtarget.Engine(0); dbtarget.Variables(engine) != nil; engine++ {
		declared = append(declared, engine)
	}

	c.Assert(dbtarget.Engines(), qt.DeepEquals, declared)
}

func registryVariables() []string {
	var names []string
	for _, engine := range dbtarget.Engines() {
		names = append(names, dbtarget.Variables(engine)...)
	}
	return names
}

// separateAddresses are the variables whose names end in _URL or _DSN that an
// integration test may name although the registry does not declare them, each
// with the reason: a database address the registry leaves out on purpose, or
// a URL that names no database.
var separateAddresses = []string{
	// The dev database the pinned Atlas binary runs against in the reference
	// conformance tests. It is the reference's, not a server a Ptah test
	// connects to, and it is set only where the reference runs.
	"PTAH_ATLAS_REFERENCE_POSTGRES_DEV_URL",
}

// addressName matches the name of a variable that holds an address: upper
// case, ending in _URL or _DSN.
var addressName = regexp.MustCompile(`^[A-Z][A-Z0-9_]*_(?:URL|DSN)$`)

// namesAddressVariable reports every string literal in files that names an
// address variable a test is not to read itself: one the registry declares, or
// one whose name ends in _URL or _DSN that allowed does not list.
//
// It reads literals rather than calls, because a read takes several shapes --
// os.Getenv("X"), a constant handed to os.LookupEnv, a helper that takes the
// name and reads it, a call split over lines -- and in each the name is a
// literal somewhere in the file. Matching the call on one line saw only the
// first. A literal that is the first argument of a Setenv or Unsetenv call is
// left alone: it sets the variable for the code under test or for a program
// the test starts, and reads nothing. A name in a comment, or inside a longer
// literal such as "X="+value, is not a literal of its own.
func namesAddressVariable(c *qt.C, files, registry, allowed []string) []string {
	c.Helper()
	var offenders []string
	positions := token.NewFileSet()
	for _, path := range files {
		file, err := parser.ParseFile(positions, path, nil, parser.SkipObjectResolution)
		c.Assert(err, qt.IsNil)
		setting := settingArguments(file)
		ast.Inspect(file, func(node ast.Node) bool {
			literal, ok := node.(*ast.BasicLit)
			if !ok || literal.Kind != token.STRING || setting[literal] {
				return true
			}
			name, err := strconv.Unquote(literal.Value)
			if err == nil && (slices.Contains(registry, name) || addressName.MatchString(name) && !slices.Contains(allowed, name)) {
				offenders = append(offenders, fmt.Sprintf("%s: %s", positions.Position(literal.Pos()), name))
			}
			return true
		})
	}
	return offenders
}

// readsAddressVariable reports every Getenv or LookupEnv call in files whose
// argument names an address variable: one the registry declares, or one whose
// name ends in _URL or _DSN. The argument is a literal, or a constant the same
// file declares.
func readsAddressVariable(c *qt.C, files, registry []string) []string {
	c.Helper()
	var offenders []string
	positions := token.NewFileSet()
	for _, path := range files {
		file, err := parser.ParseFile(positions, path, nil, parser.SkipObjectResolution)
		c.Assert(err, qt.IsNil)
		constants := stringConstants(file)
		ast.Inspect(file, func(node ast.Node) bool {
			name, ok := environmentRead(node, constants)
			if ok && (slices.Contains(registry, name) || addressName.MatchString(name)) {
				offenders = append(offenders, fmt.Sprintf("%s: %s", positions.Position(node.Pos()), name))
			}
			return true
		})
	}
	return offenders
}

// environmentRead returns the variable node reads, when node is a Getenv or
// LookupEnv call whose argument the file itself spells.
func environmentRead(node ast.Node, constants map[string]string) (string, bool) {
	call, ok := node.(*ast.CallExpr)
	if !ok || len(call.Args) != 1 {
		return "", false
	}
	selector, ok := call.Fun.(*ast.SelectorExpr)
	if !ok || selector.Sel.Name != "Getenv" && selector.Sel.Name != "LookupEnv" {
		return "", false
	}
	switch argument := call.Args[0].(type) {
	case *ast.BasicLit:
		name, err := strconv.Unquote(argument.Value)
		return name, err == nil
	case *ast.Ident:
		name, declared := constants[argument.Name]
		return name, declared
	}
	return "", false
}

// stringConstants returns the values of the constants file declares with a
// string literal, at any level.
func stringConstants(file *ast.File) map[string]string {
	constants := make(map[string]string)
	ast.Inspect(file, func(node ast.Node) bool {
		declaration, ok := node.(*ast.GenDecl)
		if !ok || declaration.Tok != token.CONST {
			return true
		}
		for _, spec := range declaration.Specs {
			value, ok := spec.(*ast.ValueSpec)
			if !ok || len(value.Values) != len(value.Names) {
				continue
			}
			for i, name := range value.Names {
				literal, ok := value.Values[i].(*ast.BasicLit)
				if !ok {
					continue
				}
				if text, err := strconv.Unquote(literal.Value); err == nil {
					constants[name.Name] = text
				}
			}
		}
		return true
	})
	return constants
}

// settingArguments returns the literal each Setenv or Unsetenv call in file
// names its variable with, whichever value the call is made on: os, a
// *testing.T, or a quicktest checker.
func settingArguments(file *ast.File) map[*ast.BasicLit]bool {
	setting := make(map[*ast.BasicLit]bool)
	ast.Inspect(file, func(node ast.Node) bool {
		call, ok := node.(*ast.CallExpr)
		if !ok || len(call.Args) == 0 {
			return true
		}
		selector, ok := call.Fun.(*ast.SelectorExpr)
		if !ok || selector.Sel.Name != "Setenv" && selector.Sel.Name != "Unsetenv" {
			return true
		}
		if literal, ok := call.Args[0].(*ast.BasicLit); ok {
			setting[literal] = true
		}
		return true
	})
	return setting
}

// integrationTestFiles lists the test sources under integration/.
//
// It walks that subtree rather than the repository root on purpose: a linked
// git worktree parked under the repository is an ordinary directory to a walk,
// and walking from the root judges every checkout sharing the parent. Nothing
// parks a worktree inside integration/.
func integrationTestFiles(c *qt.C) []string {
	c.Helper()
	var files []string
	root := filepath.Join(repositoryRoot(c), "integration")
	err := filepath.WalkDir(root, func(path string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() || !strings.HasSuffix(path, "_test.go") {
			return nil
		}
		files = append(files, path)
		return nil
	})
	c.Assert(err, qt.IsNil)
	return files
}

// untaggedTestFiles lists the test sources outside integration/, which is where
// the tests that need a server live. It asks Git rather than walking the
// repository, so a linked worktree parked under it adds no file.
func untaggedTestFiles(c *qt.C) []string {
	c.Helper()
	root := repositoryRoot(c)
	listed, err := exec.CommandContext(c.Context(), "git", "-C", root,
		"ls-files", "-z", "--cached", "--others", "--exclude-standard", "--", "*_test.go").Output()
	c.Assert(err, qt.IsNil)
	var files []string
	for path := range strings.SplitSeq(strings.TrimSuffix(string(listed), "\x00"), "\x00") {
		_, err := os.Stat(filepath.Join(root, path))
		if strings.HasPrefix(path, "integration/") || err != nil {
			continue
		}
		files = append(files, filepath.Join(root, path))
	}
	return files
}

func repositoryRoot(c *qt.C) string {
	c.Helper()
	wd, err := os.Getwd()
	c.Assert(err, qt.IsNil)
	// The test runs in internal/dbtarget.
	root := filepath.Dir(filepath.Dir(wd))
	_, err = os.Stat(filepath.Join(root, "go.mod"))
	c.Assert(err, qt.IsNil)
	return root
}
