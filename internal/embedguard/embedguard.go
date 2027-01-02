// Package embedguard reports a decision the inference vertical makes nowhere.
//
// Twice in one epic a function carried a rule, carried its own tests, and had
// no caller outside them. `embedrun.ResolveWrite` held the row-level write rules
// -- a write never crosses generations, a stale answer does not win, a tombstone
// survives a late update -- and the write path rendered an unconditional UPDATE
// (stokaro/ptah#2391). `embedrun.Run.Advance` held the phase machine, and
// `status` reported whatever `prepare` wrote, forever (stokaro/ptah#2441).
//
// Neither was caught by a linter. `unused` counts a test as a use, which is
// exactly what these had: full coverage of behavior that was not in effect, so
// the suite was green and the rule was absent.
//
// This finds the shape. An exported function or method declared under
// internal/embed... and called from no non-test file in the module is reported,
// unless it is named in Exempt with a reason.
//
// A rule can also be called and still decide nothing. A request had a byte limit
// that split a batch, with tests, and no command ever set it, so the limit was
// always zero. [UnsetFields] reports that shape: a struct field that product code
// reads and never sets.
package embedguard

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"

	"ptah.run/internal/sourceguard"
)

// Finding is one declaration nothing outside a test calls.
type Finding struct {
	// Name is the function or method name, as a caller would write it.
	Name string
	// Package is the import path that declares it.
	//
	// Carried because the name alone is not enough to tell a call from a
	// coincidence: a caller has to be able to REACH the declaration, and a file
	// that neither imports the package nor belongs to it cannot.
	Package string
	// File is where it is declared, relative to the module root.
	File string
	// Line is the declaration's line.
	Line int
}

// hatchedByInterface reports whether the interface rule is what keeps a
// declaration out of the findings.
//
// It is a named predicate rather than a condition inside the loop because
// [Reading.HatchedByInterface] has to ask the same question, and the two answers have
// to be the same one: a breadth ratchet computed from a second spelling of the
// rule would ratchet a number the guard does not use.
func hatchedByInterface(
	declaration Finding, called map[string]map[string]bool, viaInterface map[string]bool,
) bool {
	return viaInterface[declaration.Name] && len(called[declaration.Name]) > 0
}

// HatchedByInterface names every declaration the interface rule alone keeps out
// of [Scan]'s findings, sorted.
//
// The rule above is a deliberate widening: it answers a name rather than a
// reach, because an interface exists so that a caller need not import the
// implementation. What it cannot do is tell one legitimate case from a name
// that merely collides.
//
// Many declarations carry a name that some interface declares, and the rule
// keeps out only a part of them. One interface with an ordinary method name --
// `Close`, `Run`, `Name` -- would silently take a large part of the guard's
// coverage with it.
//
// So a test compares the set with a written list. A declaration entering it is
// a decision, the same shape the emission census uses for the statement shapes
// it cannot classify.
func (tree *Reading) HatchedByInterface() []string {
	hatched := make([]string, 0)
	for _, declaration := range tree.declared {
		if tree.called[declaration.Name][declaration.Package] {
			continue
		}
		if !hatchedByInterface(declaration, tree.called, tree.viaInterface) {
			continue
		}
		hatched = append(hatched, declaration.Package+"."+declaration.Name)
	}
	sort.Strings(hatched)
	return slices.Compact(hatched)
}

// Exempt names the declarations that may have no non-test caller, and why.
//
// A reason rather than a bare list: the whole failure this package exists for
// was a rule nobody was applying, and an exemption with no reason is the same
// thing one level up. Each entry says what makes it legitimate, or which issue
// tracks the gap it stands for.
var Exempt = map[string]string{
	"NewMemory": "an in-memory store that exists for tests to drive the engine without a " +
		"server; a production caller would be the defect",

	// The shape this package is named for, found by running it.
	"Undetailed": "a self-check rather than a decision: it reports the facts a plan built " +
		"that owe an explanation and give none, and the only caller a self-check can have " +
		"is a test. embedreport's facts_internal_test.go runs it over the real assembly",

	// The name check asks whether a caller can reach the declaration
	// (stokaro/ptah#2682). Without that, `Check` is a common enough method name
	// that any `.Check(` in the module answers for it.
	"Check": "the policy half of the dual-write assessment, and it has no caller for the " +
		"reason embedcatchup/mode.go states at ModeDualWrite: DualWriteEvidence has no " +
		"producer in this build -- no verb, no table, no endpoint a writer could report " +
		"through -- so the mode is deliberately not selectable rather than selectable and " +
		"permanently unverifiable (stokaro/ptah#2632). The assessment is written and tested " +
		"and wants only a reporting surface",
}

// Scan reports every exported declaration under root's internal/embed... that
// no non-test file in root calls, leaving out the names [Exempt] holds.
func Scan(root string) ([]Finding, error) {
	tree, err := Read(root)
	if err != nil {
		return nil, err
	}
	return tree.Uncalled(Exempt), nil
}

// Uncalled reports every declaration the reading holds that no non-test file
// calls, leaving out the names exempt holds. [Scan] asks it with [Exempt].
func (tree *Reading) Uncalled(exempt map[string]string) []Finding {
	findings := make([]Finding, 0)
	for _, declaration := range tree.declared {
		if tree.called[declaration.Name][declaration.Package] {
			continue
		}
		// A name an interface declares is reachable from a package that never
		// imports the implementation -- that is what an interface is for. So
		// for those the reach question cannot be asked, and the older name-only
		// rule stands.
		//
		// Measured: `embedpg.Outbox.Since` is called by `embedengine`'s
		// catch-up loop through the `Changes` interface, and embedengine does
		// not import embedpg. Without this, the reach rule reported a method
		// the product calls on every catch-up -- a false positive, which is the
		// direction this package promises never to produce.
		if hatchedByInterface(declaration, tree.called, tree.viaInterface) {
			continue
		}
		if _, exempted := exempt[declaration.Name]; exempted {
			continue
		}
		findings = append(findings, declaration)
	}
	return findings
}

// Declarations lists the exported functions and methods the inference packages
// declare.
//
// Exported so the gate can assert it reached a corpus. A scan that walked the
// wrong directory reports zero findings and reads exactly like a clean tree.
//
// It parses the vertical's files and no others, so a file elsewhere in the
// module that does not parse fails [Scan] and not this.
func Declarations(root string) ([]Finding, error) {
	module, err := modulePath(root)
	if err != nil {
		return nil, err
	}
	files, err := goFiles(root)
	if err != nil {
		return nil, err
	}
	fset := token.NewFileSet()
	var declared []Finding
	for _, rel := range slices.DeleteFunc(files, func(rel string) bool { return !inVertical(rel) }) {
		file, err := parseFile(fset, root, rel)
		if err != nil {
			return nil, err
		}
		declared = append(declared, declarationsIn(module, rel, file, fset)...)
	}
	return declared, nil
}

// inferenceTree is where the inference packages live, as a prefix of a
// slash-separated path relative to the module root.
const inferenceTree = "internal/"

// inVertical reports whether the file at rel, a slash-separated path relative
// to the module root, belongs to the inference vertical: whether its exported
// functions are what the guard looks for.
func inVertical(rel string) bool {
	slashed := "/" + rel
	// This package is not the vertical it guards. Its exported surface is
	// the gate's own entry points, whose only caller a gate can have is the
	// test that runs it, so scanning itself reports every one of them --
	// which the name-only check hid behind some other `.Scan(` in the
	// module until it learned to ask about reach (stokaro/ptah#2682).
	return strings.HasPrefix(rel, inferenceTree) && strings.Contains(slashed, "/embed") &&
		!strings.Contains(slashed, "/internal/embedguard/")
}

// Reading is what one walk of the module answers: the inference packages'
// declarations, and for the whole module the names each file uses and the
// method names interfaces declare.
//
// called and viaInterface hold the declared names and no others. Both are
// asked only about a declaration, and noting every name the module uses is
// most of what a reading costs under -race.
type Reading struct {
	declared     []Finding
	called       map[string]map[string]bool
	viaInterface map[string]bool
}

// Read walks the module at root once. [Scan] and [Reading.HatchedByInterface] ask
// three questions of the same files, and parsing them is nearly all of what an
// answer costs, so the three are answered from one parse of each file. A
// caller asking [Reading.Uncalled] more than once reads the module once.
//
// The vertical's files are parsed first, so the names it declares are known
// before any file's uses are noted.
func Read(root string) (*Reading, error) {
	module, err := modulePath(root)
	if err != nil {
		return nil, err
	}
	files, err := goFiles(root)
	if err != nil {
		return nil, err
	}
	fset := token.NewFileSet()
	parsed := make(map[string]*ast.File)
	result := &Reading{called: make(map[string]map[string]bool), viaInterface: make(map[string]bool)}
	for _, rel := range files {
		if !inVertical(rel) {
			continue
		}
		file, err := parseFile(fset, root, rel)
		if err != nil {
			return nil, err
		}
		parsed[rel] = file
		result.declared = append(result.declared, declarationsIn(module, rel, file, fset)...)
	}
	declaredNames := make(map[string]bool, len(result.declared))
	for _, declaration := range result.declared {
		declaredNames[declaration.Name] = true
	}
	for _, rel := range files {
		file := parsed[rel]
		if file == nil {
			file, err = parseFile(fset, root, rel)
			if err != nil {
				return nil, err
			}
		}
		noteCalls(result.called, declaredNames, module, rel, file)
		noteInterfaceMethods(result.viaInterface, declaredNames, file)
	}
	return result, nil
}

// declarationsIn is the exported functions and methods one file of the
// inference vertical declares. rel is the file's slash-separated path relative
// to the module root.
func declarationsIn(module, rel string, file *ast.File, fset *token.FileSet) []Finding {
	var declared []Finding
	for _, decl := range file.Decls {
		function, isFunction := decl.(*ast.FuncDecl)
		if !isFunction || !function.Name.IsExported() {
			continue
		}
		declared = append(declared, Finding{
			Name:    function.Name.Name,
			Package: importPathOf(module, rel),
			File:    rel,
			Line:    fset.Position(function.Name.Pos()).Line,
		})
	}
	return declared
}

// noteCalls records, for every name in declared that one non-test file uses,
// the packages that file could have been naming.
//
// By name AND by reach, rather than by resolved symbol. The name alone was too
// coarse in one direction: any same-named identifier anywhere in the module
// counted as a use, so `embedplan.Plan.Runnable` read as called because
// internal/cli/atlas calls cobra's `Command.Runnable` -- an unrelated method on an
// unrelated type, in a package that has nothing to do with the inference
// vertical. The decision it carried was absent from the product and the guard
// was green (stokaro/ptah#2682, the cost measured in stokaro/ptah#2648).
//
// A caller has to be able to REACH what it names, so a use counts against a
// declaration only from a file that imports the declaring package or belongs to
// it. That is not type resolution and does not pretend to be: a same-named
// method or struct field of another type, used in a file that DOES import the
// package, still masks the declaration. The direction is unchanged -- a false negative
// stays possible and a false positive stays impossible -- and the set of
// coincidences that produce one is much smaller.
func noteCalls(called map[string]map[string]bool, declared map[string]bool, module, rel string, file *ast.File) {
	reachable := reachableFrom(module, rel, file)
	note := func(name string) {
		if !declared[name] {
			return
		}
		if called[name] == nil {
			called[name] = make(map[string]bool, len(reachable))
		}
		for path := range reachable {
			called[name][path] = true
		}
	}
	declaredHere := make(map[*ast.Ident]bool)
	for _, decl := range file.Decls {
		if function, isFunction := decl.(*ast.FuncDecl); isFunction {
			declaredHere[function.Name] = true
		}
	}
	ast.Inspect(file, func(node ast.Node) bool {
		switch typed := node.(type) {
		case *ast.SelectorExpr:
			note(typed.Sel.Name)
		case *ast.Ident:
			if !declaredHere[typed] {
				note(typed.Name)
			}
		}
		return true
	})
}

// reachableFrom is every package one file can name: the ones it imports, and
// its own.
//
// Its own is not an import and is the half that matters most here -- most calls
// to a package's declarations come from beside them.
func reachableFrom(module, rel string, file *ast.File) map[string]bool {
	reachable := make(map[string]bool, len(file.Imports)+1)
	for _, spec := range file.Imports {
		reachable[strings.Trim(spec.Path.Value, `"`)] = true
	}
	reachable[importPathOf(module, rel)] = true
	return reachable
}

// importPathOf is the import path of the package a file belongs to, from the
// file's slash-separated path relative to the module root.
func importPathOf(module, rel string) string {
	slash := strings.LastIndexByte(rel, '/')
	if slash < 0 {
		return module
	}
	return module + "/" + rel[:slash]
}

// modulePath reads the module's own import path out of go.mod.
//
// Read rather than assumed: the guard compares import paths, and a wrong prefix
// would make every declaration unreachable and every one of them a finding --
// which is the loud direction, but for a reason that has nothing to do with the
// product.
func modulePath(root string) (string, error) {
	source, err := os.ReadFile(filepath.Join(root, "go.mod"))
	if err != nil {
		return "", fmt.Errorf("read the module path: %w", err)
	}
	for line := range strings.SplitSeq(string(source), "\n") {
		if after, found := strings.CutPrefix(strings.TrimSpace(line), "module "); found {
			return strings.TrimSpace(after), nil
		}
	}
	return "", fmt.Errorf("no module directive in %s/go.mod", root)
}

// parseFile parses the Go file at rel, a slash-separated path relative to root.
func parseFile(fset *token.FileSet, root, rel string) (*ast.File, error) {
	file, err := parser.ParseFile(fset, filepath.Join(root, filepath.FromSlash(rel)), nil, parser.SkipObjectResolution)
	if err != nil {
		return nil, fmt.Errorf("parse %s: %w", rel, err)
	}
	return file, nil
}

func goFiles(root string) ([]string, error) {
	files, err := sourceguard.Files(root, "*.go")
	if err != nil {
		return nil, err
	}
	return slices.DeleteFunc(files, func(path string) bool { return strings.HasSuffix(path, "_test.go") || inSkippedTree(path) }), nil
}

// inSkippedTree reports whether a path runs through a directory the scan does
// not read.
func inSkippedTree(rel string) bool {
	return slices.ContainsFunc(strings.Split(rel, "/"), func(directory string) bool {
		switch directory {
		case "node_modules", "vendor", "dist", "testdata":
			return true
		}
		return false
	})
}

// noteInterfaceMethods records every method name in declared that an interface
// in one file declares.
//
// The module's own interfaces only. A dependency's interface is not scanned,
// and an interface here that embeds one is not followed, so a method
// implementing a third-party interface and named nowhere in this module is
// still reported. That is the loud direction, and the reason has to be written
// into Exempt rather than inferred.
func noteInterfaceMethods(names, declared map[string]bool, file *ast.File) {
	ast.Inspect(file, func(node ast.Node) bool {
		typed, isInterface := node.(*ast.InterfaceType)
		if !isInterface {
			return true
		}
		for _, method := range typed.Methods.List {
			for _, name := range method.Names {
				if declared[name.Name] {
					names[name.Name] = true
				}
			}
		}
		return true
	})
}
