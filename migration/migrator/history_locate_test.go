package migrator_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
)

// TestEveryHistoryReaderLocatesIt reads this package's source and holds the
// rule locateHistory states: every exported method of *Migrator that takes a
// context and names a history table, through metadataTableSchemaName, reaches
// locateHistory too. A method that names the table without it names the
// connection's current schema, which a migration moves by creating a schema
// under the role's name, and reads an empty history beside the real one.
//
// Reachability is by name within the package, so a method reaches what any
// function it calls reaches. The floor keeps the rule from passing over a
// parse that found no such method.
func TestEveryHistoryReaderLocatesIt(t *testing.T) {
	c := qt.New(t)
	readers, skipping := historyReaders(c)
	c.Assert(len(readers) >= 30, qt.IsTrue, qt.Commentf("%d readers: %v", len(readers), readers))
	c.Assert(skipping, qt.HasLen, 0)
}

// historyReaders returns the exported *Migrator methods that take a context
// and reach metadataTableSchemaName, and those of them that do not reach
// locateHistory.
func historyReaders(c *qt.C) (readers, skipping []string) {
	c.Helper()
	fset := token.NewFileSet()
	entries, err := os.ReadDir(".")
	c.Assert(err, qt.IsNil)
	var files []*ast.File
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".go") || strings.HasSuffix(entry.Name(), "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, entry.Name(), nil, 0)
		c.Assert(err, qt.IsNil)
		files = append(files, file)
	}
	calls := make(map[string]map[string]bool)
	var contextual []string
	for _, file := range files {
		for _, decl := range file.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Body == nil {
				continue
			}
			name := fn.Name.Name
			if fn.Recv != nil {
				name = "." + name
			}
			if migratorMethod(fn) && fn.Name.IsExported() && takesContext(fn) {
				contextual = append(contextual, name)
			}
			called := make(map[string]bool)
			ast.Inspect(fn.Body, func(node ast.Node) bool {
				switch x := node.(type) {
				case *ast.SelectorExpr:
					called["."+x.Sel.Name] = true
				case *ast.Ident:
					called[x.Name] = true
				}
				return true
			})
			calls[name] = called
		}
	}
	for _, method := range contextual {
		if !reaches(calls, method, ".metadataTableSchemaName", make(map[string]bool)) {
			continue
		}
		readers = append(readers, method)
		if !reaches(calls, method, ".locateHistory", make(map[string]bool)) {
			skipping = append(skipping, method)
		}
	}
	slices.Sort(readers)
	slices.Sort(skipping)
	return readers, skipping
}

// migratorMethod reports a method declared on *Migrator.
func migratorMethod(fn *ast.FuncDecl) bool {
	if fn.Recv == nil || len(fn.Recv.List) == 0 {
		return false
	}
	star, ok := fn.Recv.List[0].Type.(*ast.StarExpr)
	if !ok {
		return false
	}
	ident, ok := star.X.(*ast.Ident)
	return ok && ident.Name == "Migrator"
}

// takesContext reports a function whose first parameter is a context.Context.
func takesContext(fn *ast.FuncDecl) bool {
	if fn.Type.Params == nil || len(fn.Type.Params.List) == 0 {
		return false
	}
	selector, ok := fn.Type.Params.List[0].Type.(*ast.SelectorExpr)
	if !ok {
		return false
	}
	pkg, ok := selector.X.(*ast.Ident)
	return ok && pkg.Name == "context" && selector.Sel.Name == "Context"
}

// reaches reports whether from calls target, directly or through the
// functions of the package it calls.
func reaches(calls map[string]map[string]bool, from, target string, seen map[string]bool) bool {
	if from == target {
		return true
	}
	if seen[from] {
		return false
	}
	seen[from] = true
	for callee := range calls[from] {
		if _, declared := calls[callee]; declared && reaches(calls, callee, target, seen) {
			return true
		}
	}
	return false
}
