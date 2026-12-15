package migrator_test

import (
	"go/ast"
	"go/token"
	"go/types"
	"maps"
	"slices"
	"strconv"
	"testing"

	qt "github.com/frankban/quicktest"
	"golang.org/x/tools/go/packages"
)

// TestEveryHistoryReaderLocatesIt type-checks this package and holds the rule
// locateHistory states: every exported function and method of the package
// that takes a context and names a history table, through
// metadataTableSchemaName, reaches locateHistory too. A function that names
// the table without it names the connection's current schema, which a
// migration moves by creating a schema under the role's name, and reads or
// writes a history beside the real one.
//
// Calls are resolved by go/types, so a method reaches what the function its
// call resolves to reaches, not what any method of the same name does. A
// function value counts as a call wherever the body names it, and a call
// through a struct field of function type reaches every function stored in
// that field anywhere in the package. The floor keeps the rule from passing
// over a load that found no reader.
func TestEveryHistoryReaderLocatesIt(t *testing.T) {
	c := qt.New(t)
	graph := loadCallGraph(c)
	readers, skipping, contextless := graph.historyReaders()
	c.Assert(len(readers) >= 30, qt.IsTrue, qt.Commentf("%d readers: %v", len(readers), readers))
	c.Assert(skipping, qt.HasLen, 0)
	c.Assert(contextless, qt.DeepEquals, contextlessHistoryReaders)
}

// TestHistoryIsLocatedBeforeAnyReturn holds the other half of the rule: in a
// function that calls locateHistory, the call dominates every return but one
// that returns an error, so a branch that returns early, such as a dry run or
// a run without the lock, cannot skip it and hand its caller a migrator that
// names an unlocated history. A returned error ends the run. Nested blocks
// are read, and a call under a condition locates only what follows it inside
// the condition.
func TestHistoryIsLocatedBeforeAnyReturn(t *testing.T) {
	c := qt.New(t)
	graph := loadCallGraph(c)
	callers, early := graph.locateCallers()
	c.Assert(len(callers) >= 4, qt.IsTrue, qt.Commentf("%d callers: %v", len(callers), callers))
	c.Assert(early, qt.HasLen, 0)
}

// contextlessHistoryReaders are the exported methods that name a history
// table and take no context, so they cannot locate it. Each names the schema
// the migrator's last located call found, and the connection's before one:
// callers name the table in a message, a shadow cleanup or a repair hint
// after a run read the history. The list may shrink and must not grow; a new
// reader takes a context.
var contextlessHistoryReaders = []string{
	"(*Migrator).MigrationLogTableIdentifier",
	"(*Migrator).MigrationsSchema",
	"(*Migrator).MigrationsTableIdentifier",
	"(*Migrator).RepeatableTableIdentifier",
	"(*Migrator).RevisionFailedStatementRunsSeveral",
}

// callGraph is the package's functions, keyed by name as [funcName] spells
// it, with what each one's body reaches, and their declarations.
type callGraph struct {
	edges map[string]map[string]bool
	decls map[string]*ast.FuncDecl
	info  *types.Info
}

// loadCallGraph type-checks the package without its tests and resolves every
// function each declaration names.
func loadCallGraph(c *qt.C) callGraph {
	c.Helper()
	pkgs, err := packages.Load(&packages.Config{
		Mode: packages.NeedName | packages.NeedSyntax | packages.NeedTypes | packages.NeedTypesInfo,
	}, "ptah.run/migration/migrator")
	c.Assert(err, qt.IsNil)
	c.Assert(pkgs, qt.HasLen, 1)
	pkg := pkgs[0]
	c.Assert(pkg.Errors, qt.HasLen, 0)
	graph := callGraph{edges: make(map[string]map[string]bool), decls: make(map[string]*ast.FuncDecl), info: pkg.TypesInfo}
	fields := make(map[string]map[string]bool)
	for _, file := range pkg.Syntax {
		for _, decl := range file.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Body == nil {
				continue
			}
			obj, ok := pkg.TypesInfo.Defs[fn.Name].(*types.Func)
			if !ok {
				continue
			}
			name := funcName(obj)
			graph.decls[name] = fn
			graph.edges[name] = graph.references(fn.Body, pkg.Types)
		}
		collectFieldStores(file, pkg, graph, fields)
	}
	maps.Copy(graph.edges, fields)
	return graph
}

// references lists the functions of pkg that node names, as calls or as
// values, and the function-typed fields it reads. A store into such a field
// and a comparison of one with nil are not reads: the field is written, and a function literal stored there
// runs where the field is called, so it counts for the field
// ([collectFieldStores]) and not for node.
func (g callGraph) references(node ast.Node, pkg *types.Package) map[string]bool {
	named := make(map[string]bool)
	stored := make(map[ast.Node]bool)
	ast.Inspect(node, func(n ast.Node) bool {
		if stored[n] {
			return false
		}
		switch x := n.(type) {
		case *ast.AssignStmt:
			for i, lhs := range x.Lhs {
				if g.funcField(lhs) != nil {
					stored[fieldIdent(lhs)] = true
					if i < len(x.Rhs) {
						stored[x.Rhs[i]] = true
					}
				}
			}
		case *ast.KeyValueExpr:
			if g.funcField(x.Key) != nil {
				stored[x.Key], stored[x.Value] = true, true
			}
		case *ast.BinaryExpr:
			// A comparison with nil asks whether the field holds a
			// function, and calls none.
			if x.Op == token.EQL || x.Op == token.NEQ {
				for _, side := range []ast.Expr{x.X, x.Y} {
					if g.funcField(side) != nil {
						stored[fieldIdent(side)] = true
					}
				}
			}
		}
		ident, ok := n.(*ast.Ident)
		if !ok {
			return true
		}
		switch obj := g.info.Uses[ident].(type) {
		case *types.Func:
			if obj.Pkg() == pkg {
				named[funcName(obj)] = true
			}
		case *types.Var:
			if obj.IsField() && obj.Pkg() == pkg && isFunc(obj.Type()) {
				named[fieldName(obj)] = true
			}
		}
		return true
	})
	return named
}

// funcField is the function-typed field expr names, or nil.
func (g callGraph) funcField(expr ast.Expr) *types.Var {
	ident := fieldIdent(expr)
	if ident == nil {
		return nil
	}
	field, _ := g.info.Uses[ident].(*types.Var)
	if field == nil || !field.IsField() || !isFunc(field.Type()) {
		return nil
	}
	return field
}

// fieldIdent is the identifier that names the field in expr, a selector or a
// composite literal key, or nil.
func fieldIdent(expr ast.Expr) *ast.Ident {
	switch k := expr.(type) {
	case *ast.SelectorExpr:
		return k.Sel
	case *ast.Ident:
		return k
	}
	return nil
}

// collectFieldStores records, for each function-typed field of the package,
// the functions stored in it by an assignment or a composite literal.
func collectFieldStores(file *ast.File, pkg *packages.Package, g callGraph, fields map[string]map[string]bool) {
	store := func(key ast.Expr, value ast.Expr) {
		field := g.funcField(key)
		if field == nil {
			return
		}
		name := fieldName(field)
		if fields[name] == nil {
			fields[name] = make(map[string]bool)
		}
		for reached := range g.references(value, pkg.Types) {
			fields[name][reached] = true
		}
	}
	ast.Inspect(file, func(n ast.Node) bool {
		switch x := n.(type) {
		case *ast.AssignStmt:
			for i, lhs := range x.Lhs {
				if i < len(x.Rhs) {
					store(lhs, x.Rhs[i])
				}
			}
		case *ast.KeyValueExpr:
			store(x.Key, x.Value)
		}
		return true
	})
}

// historyReaders returns the exported functions that reach
// metadataTableSchemaName and take a context, those of them that do not
// reach locateHistory, and the exported readers that take no context.
func (g callGraph) historyReaders() (readers, skipping, contextless []string) {
	for name, fn := range g.decls {
		if !fn.Name.IsExported() || !g.reaches(name, "(*Migrator).metadataTableSchemaName", make(map[string]bool)) {
			continue
		}
		if !g.takesContext(fn) {
			contextless = append(contextless, name)
			continue
		}
		readers = append(readers, name)
		if !g.reaches(name, "(*Migrator).locateHistory", make(map[string]bool)) {
			skipping = append(skipping, name)
		}
	}
	slices.Sort(readers)
	slices.Sort(skipping)
	slices.Sort(contextless)
	return readers, skipping, contextless
}

// locateCallers returns the functions that call locateHistory, and those of
// them with a path to a return that no call of it dominates
// ([callGraph.walkLocated]).
func (g callGraph) locateCallers() (callers, early []string) {
	for name, fn := range g.decls {
		if !g.edges[name]["(*Migrator).locateHistory"] || name == "(*Migrator).locateHistory" {
			continue
		}
		callers = append(callers, name)
		if _, unlocated := g.walkLocated(fn.Body.List); unlocated {
			early = append(early, name)
		}
	}
	slices.Sort(callers)
	slices.Sort(early)
	return callers, early
}

// walkLocated reads list, a statement list, in order: located reports that
// every path through it calls locateHistory, and unlocated that some path
// reaches a return that does not return an error ([returnsErr]) before such
// a call. A call dominates what follows it only where it runs on every path:
// a call inside an if without an else, a loop or a case of a switch locates
// the returns after it in that block and none after the block. So wrapping
// the call in a condition, such as a dry run's, reports every return that
// follows the condition.
func (g callGraph) walkLocated(list []ast.Stmt) (located, unlocated bool) {
	for _, stmt := range list {
		if g.locatesFirst(stmt) {
			return true, false
		}
		if g.returnsUnlocated(stmt) {
			return false, true
		}
	}
	return false, false
}

// locatesFirst reports a statement that calls locateHistory on every path
// through it before any return it holds.
func (g callGraph) locatesFirst(stmt ast.Stmt) bool {
	switch x := stmt.(type) {
	case *ast.ExprStmt:
		return g.locatesIn(x.X)
	case *ast.AssignStmt:
		return slices.ContainsFunc(x.Rhs, func(e ast.Expr) bool { return g.locatesIn(e) })
	case *ast.ReturnStmt:
		return slices.ContainsFunc(x.Results, func(e ast.Expr) bool { return g.locatesIn(e) })
	case *ast.DeclStmt:
		return g.locatesIn(x)
	case *ast.IfStmt:
		if x.Init != nil && g.locatesFirst(x.Init) || g.locatesIn(x.Cond) {
			return true
		}
		thenLocated, _ := g.walkLocated(x.Body.List)
		return thenLocated && x.Else != nil && g.locatesFirst(x.Else)
	case *ast.BlockStmt:
		located, _ := g.walkLocated(x.List)
		return located
	case *ast.LabeledStmt:
		return g.locatesFirst(x.Stmt)
	}
	return false
}

// locatesIn reports whether evaluating expr calls locateHistory: the call
// itself, or a function literal it passes to a call, which the callee runs,
// as a lock helper does. The right operand of && or || may not run, and a
// function literal stored or deferred runs later, so neither counts.
func (g callGraph) locatesIn(expr ast.Node) bool {
	found := false
	ast.Inspect(expr, func(n ast.Node) bool {
		switch x := n.(type) {
		case *ast.BinaryExpr:
			if x.Op == token.LAND || x.Op == token.LOR {
				found = found || g.locatesIn(x.X)
				return false
			}
		case *ast.FuncLit:
			return false
		case *ast.CallExpr:
			for _, arg := range x.Args {
				if lit, ok := arg.(*ast.FuncLit); ok {
					located, _ := g.walkLocated(lit.Body.List)
					found = found || located
				}
			}
		case *ast.Ident:
			if obj, ok := g.info.Uses[x].(*types.Func); ok && funcName(obj) == "(*Migrator).locateHistory" {
				found = true
			}
		}
		return !found
	})
	return found
}

// returnsUnlocated reports whether stmt, which does not locate the history
// on every path ([callGraph.locatesFirst]), holds a path to a return that
// does not return an error with no call of locateHistory before it. A return
// inside a function literal leaves the literal, not the function, and is not
// read.
func (g callGraph) returnsUnlocated(stmt ast.Stmt) bool {
	switch x := stmt.(type) {
	case *ast.ReturnStmt:
		return !returnsErr(x)
	case *ast.IfStmt:
		if _, unlocated := g.walkLocated(x.Body.List); unlocated {
			return true
		}
		return x.Else != nil && g.returnsUnlocated(x.Else)
	case *ast.BlockStmt:
		_, unlocated := g.walkLocated(x.List)
		return unlocated
	case *ast.LabeledStmt:
		return g.returnsUnlocated(x.Stmt)
	case *ast.ForStmt:
		return g.returnsUnlocated(x.Body)
	case *ast.RangeStmt:
		return g.returnsUnlocated(x.Body)
	case *ast.SwitchStmt:
		return g.returnsUnlocated(x.Body)
	case *ast.TypeSwitchStmt:
		return g.returnsUnlocated(x.Body)
	case *ast.SelectStmt:
		return g.returnsUnlocated(x.Body)
	case *ast.CaseClause:
		_, unlocated := g.walkLocated(x.Body)
		return unlocated
	case *ast.CommClause:
		_, unlocated := g.walkLocated(x.Body)
		return unlocated
	}
	return false
}

// returnsErr reports a return statement whose last result is an error that
// is not nil: the identifier err, or a call of errors.New or fmt.Errorf.
func returnsErr(stmt *ast.ReturnStmt) bool {
	if len(stmt.Results) == 0 {
		return false
	}
	switch last := stmt.Results[len(stmt.Results)-1].(type) {
	case *ast.Ident:
		return last.Name == "err"
	case *ast.CallExpr:
		selector, ok := last.Fun.(*ast.SelectorExpr)
		if !ok {
			return false
		}
		pkg, ok := selector.X.(*ast.Ident)
		return ok && (pkg.Name == "errors" && selector.Sel.Name == "New" || pkg.Name == "fmt" && selector.Sel.Name == "Errorf")
	}
	return false
}

// takesContext reports a function whose first parameter is a
// context.Context.
func (g callGraph) takesContext(fn *ast.FuncDecl) bool {
	if fn.Type.Params == nil || len(fn.Type.Params.List) == 0 {
		return false
	}
	named, ok := g.info.TypeOf(fn.Type.Params.List[0].Type).(*types.Named)
	return ok && named.Obj().Pkg() != nil && named.Obj().Pkg().Path() == "context" && named.Obj().Name() == "Context"
}

// reaches reports whether from names target, directly or through the
// functions and fields of the package it names.
func (g callGraph) reaches(from, target string, seen map[string]bool) bool {
	if from == target {
		return true
	}
	if seen[from] {
		return false
	}
	seen[from] = true
	for callee := range g.edges[from] {
		if g.reaches(callee, target, seen) {
			return true
		}
	}
	return false
}

// funcName is obj as "(*T).M", "T.M" or "F".
func funcName(obj *types.Func) string {
	obj = obj.Origin()
	recv := obj.Signature().Recv()
	if recv == nil {
		return obj.Name()
	}
	pointer, base := "", recv.Type()
	if ptr, ok := base.(*types.Pointer); ok {
		pointer, base = "*", ptr.Elem()
	}
	named, ok := base.(*types.Named)
	if !ok {
		return obj.Name()
	}
	if pointer == "" {
		return named.Obj().Name() + "." + obj.Name()
	}
	return "(" + pointer + named.Obj().Name() + ")." + obj.Name()
}

// fieldName is a struct field of function type, keyed by the field object's
// position so two fields of one name on two types stay apart.
func fieldName(field *types.Var) string {
	return "field " + field.Name() + "@" + strconv.Itoa(int(field.Pos()))
}

// isFunc reports a function type.
func isFunc(t types.Type) bool {
	_, ok := t.Underlying().(*types.Signature)
	return ok
}
