package testcontour

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"ptah.run/internal/testcontour/shard"
)

// dbtargetImportPath is the package a live test asks for its database
// through. Its Engine constants are the vocabulary of an engine leg.
const dbtargetImportPath = "ptah.run/internal/dbtarget"

// legGraph holds what the package-level declarations of one package
// directory reference: engines directly, and other declarations by name.
//
// A function, a variable and a constant share the package namespace and the
// "decl:" prefix. Every method of one name is one "method:" node, because a
// selector x.Name(...) is resolved without types and so reaches each of them.
type legGraph struct {
	engines map[string]map[string]bool
	edges   map[string]map[string]bool
	// tests are the declared top-level tests, in the order go test runs them:
	// file name order, then declaration order.
	tests []string
}

// runLeg runs the tests whose requested engines are all on the leg, and at
// least one is. What a test requests is read from the source: the internal/dbtarget
// Engine constants it reaches through the declarations of its own package.
func runLeg(ctx context.Context, config Config, packages []packageFiles, declared []testID) error {
	known, err := dbtargetEngines(ctx, config)
	if err != nil {
		return err
	}
	var unknown []string
	for _, engine := range config.Engines {
		if !known[engine] {
			unknown = append(unknown, engine)
		}
	}
	if len(unknown) != 0 {
		return fmt.Errorf("engine leg names engines %s does not declare: %s", dbtargetImportPath, strings.Join(unknown, ", "))
	}
	leg := make(map[string]bool, len(config.Engines))
	for _, engine := range config.Engines {
		leg[engine] = true
	}
	engineList := strings.Join(config.Engines, ",")

	var listed []shard.Test
	var part shard.Part
	var assigned []testID
	for _, files := range packages {
		graph, err := buildLegGraph(files, known)
		if err != nil {
			return err
		}
		var names []string
		for _, name := range graph.tests {
			listed = append(listed, shard.Test{Package: files.ImportPath, Name: name})
			if requestsOnlyLeg(graph.reach(name), leg) {
				names = append(names, name)
			}
		}
		if len(graph.tests) == 0 {
			continue
		}
		_, _ = fmt.Fprintf(config.Stderr, "testcontour: engine leg %s selects %d of %d tests in %s\n",
			engineList, len(names), len(graph.tests), files.ImportPath)
		if len(names) == 0 {
			continue
		}
		sort.Strings(names)
		part.Units = append(part.Units, shard.Unit{Package: files.ImportPath, Tests: names})
		for _, name := range names {
			assigned = append(assigned, testID{Package: files.ImportPath, Name: name})
		}
	}
	if err := compareLegDeclarations(listed, declared); err != nil {
		return err
	}
	if len(assigned) == 0 {
		return fmt.Errorf("engine leg %s selects no test of %s: no declared test asks %s for these engines alone",
			engineList, config.Package, dbtargetImportPath)
	}
	if config.Shards != 0 {
		var selected []shard.Test
		for _, id := range assigned {
			selected = append(selected, shard.Test{Package: id.Package, Name: id.Name})
		}
		return runLegShard(ctx, config, listed, selected)
	}
	invocations := part.Invocations(listed, maxRunPattern)
	_, _ = fmt.Fprintf(config.Stderr, "testcontour: engine leg %s runs %d of %d tests in %d go test invocations\n",
		engineList, len(assigned), len(listed), len(invocations))
	label := fmt.Sprintf("%s engine leg %s", config.Package, engineList)
	return run(ctx, config, label, assigned, invocations)
}

// runLegShard runs one shard of the tests an engine leg selected. The
// partition covers the selection only, so every shard of the leg computes the
// same parts from the same inputs. listed is the whole listing, which orders
// the invocations.
func runLegShard(ctx context.Context, config Config, listed, selected []shard.Test) error {
	engineList := strings.Join(config.Engines, ",")
	partition, err := shard.Plan(selected, readTimings(config), config.Shards)
	if err != nil {
		return fmt.Errorf("partition engine leg %s of %s: %w", engineList, config.Package, err)
	}
	partition = selectedUnits(partition)
	if config.Manifest != nil {
		manifest := shard.Manifest{Shard: config.Shard, Shards: config.Shards, Partition: partition}
		if err := json.NewEncoder(config.Manifest).Encode(manifest); err != nil {
			return fmt.Errorf("write shard manifest: %w", err)
		}
	}
	part := partition.Parts[config.Shard-1]
	var assigned []testID
	for _, test := range part.Tests() {
		assigned = append(assigned, testID{Package: test.Package, Name: test.Name})
	}
	invocations := part.Invocations(listed, maxRunPattern)
	_, _ = fmt.Fprintf(
		config.Stderr,
		"testcontour: engine leg %s shard %d of %d runs %d of %d selected tests in %d go test invocations, planned at %s; partition %s, balanced by %s\n",
		engineList, config.Shard, config.Shards, len(assigned), len(selected), len(invocations),
		time.Duration(part.WeightMS)*time.Millisecond, partition.Digest, partition.Weighting,
	)
	label := fmt.Sprintf("%s engine leg %s shard %d of %d", config.Package, engineList, config.Shard, config.Shards)
	return run(ctx, config, label, assigned, invocations)
}

// selectedUnits marks every unit of the partition as a subset of its package
// and recomputes the digest. A whole unit runs its package without a -run
// filter, and an engine leg selects only some tests of a package, so a whole
// unit would run tests the leg did not select: tests that ask for engines the
// job never started. Every shard applies the same rewrite to the same plan, so
// the digests agree, and verification recomputes the digest from the manifest.
func selectedUnits(partition shard.Partition) shard.Partition {
	parts := make([]shard.Part, len(partition.Parts))
	for i, part := range partition.Parts {
		part.Units = slices.Clone(part.Units)
		for j := range part.Units {
			part.Units[j].Whole = false
		}
		parts[i] = part
	}
	partition.Parts = parts
	partition.Digest = partition.ComputeDigest()
	return partition
}

// requestsOnlyLeg is the leg's selection rule: the test asks for at least one
// engine, and for none the leg does not start.
func requestsOnlyLeg(requested, leg map[string]bool) bool {
	if len(requested) == 0 {
		return false
	}
	for engine := range requested {
		if !leg[engine] {
			return false
		}
	}
	return true
}

// compareLegDeclarations holds the leg's own parse to the declarations the
// contour validated, so a test the walk below missed cannot fall off the leg
// unseen.
func compareLegDeclarations(listed []shard.Test, declared []testID) error {
	fromLeg := make([]testID, 0, len(listed))
	for _, test := range listed {
		fromLeg = append(fromLeg, testID{Package: test.Package, Name: test.Name})
	}
	sortTestIDs(fromLeg)
	expected := slices.Clone(declared)
	sortTestIDs(expected)
	if slices.Equal(fromLeg, expected) {
		return nil
	}
	return fmt.Errorf("engine leg read tests [%s] where the contour declares [%s]",
		formatTestIDs(fromLeg), formatTestIDs(expected))
}

// reach returns the engines a declaration reaches, transitively. A package's
// TestMain runs around every test of the package, so a test also requests
// what TestMain reaches.
func (g legGraph) reach(test string) map[string]bool {
	reached := make(map[string]bool)
	visited := make(map[string]bool)
	stack := []string{"decl:" + test, "decl:TestMain"}
	for len(stack) != 0 {
		node := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if visited[node] {
			continue
		}
		visited[node] = true
		for engine := range g.engines[node] {
			reached[engine] = true
		}
		for next := range g.edges[node] {
			if !visited[next] {
				stack = append(stack, next)
			}
		}
	}
	return reached
}

// buildLegGraph parses every test file of one package directory into one
// namespace: an external test package and an internal one in the same
// directory can call each other's helpers only through exported API, and
// treating them as one can only add reach, never lose it.
func buildLegGraph(files packageFiles, known map[string]bool) (legGraph, error) {
	graph := legGraph{engines: make(map[string]map[string]bool), edges: make(map[string]map[string]bool)}
	names := slices.Concat(files.TestGoFiles, files.XTestGoFiles)
	sort.Strings(names)
	for _, name := range names {
		path := filepath.Join(files.Dir, name)
		parsed, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.SkipObjectResolution)
		if err != nil {
			return legGraph{}, fmt.Errorf("parse test file %s for the engine leg: %w", path, err)
		}
		graph.addFile(parsed, known)
	}
	return graph, nil
}

func (g *legGraph) addFile(file *ast.File, known map[string]bool) {
	walker := legWalker{graph: g, known: known, imports: make(map[string]bool)}
	for _, spec := range file.Imports {
		importPath, err := strconv.Unquote(spec.Path.Value)
		if err != nil {
			continue
		}
		name := importPath[strings.LastIndex(importPath, "/")+1:]
		if spec.Name != nil {
			name = spec.Name.Name
		}
		walker.imports[name] = true
		if importPath == dbtargetImportPath {
			walker.dbtarget = name
		}
	}
	for _, declaration := range file.Decls {
		switch declaration := declaration.(type) {
		case *ast.FuncDecl:
			node := "decl:" + declaration.Name.Name
			if declaration.Recv != nil {
				node = "method:" + declaration.Name.Name
			} else if declaration.Name.Name != "TestMain" && isTestName(declaration.Name.Name) {
				g.tests = append(g.tests, declaration.Name.Name)
			}
			if declaration.Body != nil {
				walker.walk(node, declaration.Body)
			}
		case *ast.GenDecl:
			walker.addGenDecl(declaration)
		}
	}
}

// legWalker records, for one file, what each declaration references.
type legWalker struct {
	graph *legGraph
	known map[string]bool
	// dbtarget is the name this file imports internal/dbtarget under, empty
	// when it does not.
	dbtarget string
	// imports are every package name the file imports, so pkg.Name is read as
	// a qualified identifier rather than as a method call.
	imports map[string]bool
}

func (w legWalker) addGenDecl(declaration *ast.GenDecl) {
	if declaration.Tok != token.VAR && declaration.Tok != token.CONST {
		return
	}
	for _, spec := range declaration.Specs {
		value, ok := spec.(*ast.ValueSpec)
		if !ok {
			continue
		}
		for _, name := range value.Names {
			for _, expression := range value.Values {
				w.walk("decl:"+name.Name, expression)
			}
		}
	}
}

// walk records the references below root as belonging to node. A function
// literal is part of the declaration that holds it.
func (w legWalker) walk(node string, root ast.Node) {
	ast.Inspect(root, func(current ast.Node) bool {
		switch current := current.(type) {
		case *ast.SelectorExpr:
			w.selector(node, current)
			return false
		case *ast.Ident:
			w.graph.edge(node, "decl:"+current.Name)
		}
		return true
	})
}

func (w legWalker) selector(node string, selector *ast.SelectorExpr) {
	if qualifier, ok := selector.X.(*ast.Ident); ok && w.imports[qualifier.Name] {
		if qualifier.Name == w.dbtarget && w.known[selector.Sel.Name] {
			w.graph.engine(node, selector.Sel.Name)
		}
		return
	}
	w.graph.edge(node, "method:"+selector.Sel.Name)
	w.walk(node, selector.X)
}

func (g *legGraph) edge(from, to string) {
	if g.edges[from] == nil {
		g.edges[from] = make(map[string]bool)
	}
	g.edges[from][to] = true
}

func (g *legGraph) engine(node, engine string) {
	if g.engines[node] == nil {
		g.engines[node] = make(map[string]bool)
	}
	g.engines[node][engine] = true
}

// dbtargetEngines reads the Engine constants internal/dbtarget declares, from
// its source, so the leg's vocabulary is the declaration and never a second
// list of it.
func dbtargetEngines(ctx context.Context, config Config) (map[string]bool, error) {
	cmd := exec.CommandContext(ctx, "go", "list", "-f", "{{.Dir}}", dbtargetImportPath)
	cmd.Dir = config.Dir
	output, err := cmd.Output()
	if err != nil {
		if exitErr, ok := errors.AsType[*exec.ExitError](err); ok {
			return nil, fmt.Errorf("locate %s: %s", dbtargetImportPath, strings.TrimSpace(string(exitErr.Stderr)))
		}
		return nil, fmt.Errorf("locate %s: %w", dbtargetImportPath, err)
	}
	dir := strings.TrimSpace(string(output))
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", dbtargetImportPath, err)
	}
	engines := make(map[string]bool)
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		path := filepath.Join(dir, name)
		parsed, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.SkipObjectResolution)
		if err != nil {
			return nil, fmt.Errorf("parse %s: %w", path, err)
		}
		collectEngineConstants(parsed, engines)
	}
	if len(engines) == 0 {
		return nil, fmt.Errorf("%s declares no Engine constants in %s", dbtargetImportPath, dir)
	}
	return engines, nil
}

// collectEngineConstants adds the constants of type Engine. A constant spec
// with neither a type nor a value repeats the one above it, type included, so
// an iota block names its type once.
func collectEngineConstants(file *ast.File, engines map[string]bool) {
	for _, declaration := range file.Decls {
		general, ok := declaration.(*ast.GenDecl)
		if !ok || general.Tok != token.CONST {
			continue
		}
		current := ""
		for _, spec := range general.Specs {
			value, ok := spec.(*ast.ValueSpec)
			if !ok {
				continue
			}
			if value.Type != nil || len(value.Values) != 0 {
				current = ""
				if typeName, ok := value.Type.(*ast.Ident); ok {
					current = typeName.Name
				}
			}
			if current != "Engine" {
				continue
			}
			for _, name := range value.Names {
				if name.Name != "_" {
					engines[name.Name] = true
				}
			}
		}
	}
}
