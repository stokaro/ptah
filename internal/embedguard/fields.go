package embedguard

import (
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"go/types"
	"maps"
	"path"
	"path/filepath"
	"slices"
	"strings"

	"golang.org/x/tools/go/packages"
)

// ExemptFields names the struct fields product code may read without setting, and
// why. A key is package.Type.Field, or package.Type for every field of a struct.
// The rule for a reason is the one [Exempt] states.
var ExemptFields = map[string]string{
	"embedcatchup.DualWriteEvidence": "no verb, table or endpoint lets a writer report it, so the " +
		"dual-write mode is not selectable; embedcatchup/mode.go says so at ModeDualWrite",
	"embedcatchup.DualWritePolicy": "the limits for DualWriteEvidence, which has no producer; " +
		"Check, which reads them, is in Exempt for the same reason",
}

// fieldUse is what product code does with one struct field.
type fieldUse struct {
	finding Finding
	set     bool
	read    bool
}

// FieldReading is what one typed walk answers about the struct fields the
// inference packages declare.
type FieldReading struct {
	uses map[string]*fieldUse
}

// UnsetFields reports the struct fields of the inference packages that product
// code reads and never sets, leaving out the ones [ExemptFields] holds.
//
// Such a field always holds its zero value, so the decision behind it has one
// answer. The check looks active: it has tests, which set the field by hand, and
// [Scan] does not see it because the function around it is called.
func UnsetFields(root string) ([]Finding, error) {
	reading, err := ReadFields(root)
	if err != nil {
		return nil, err
	}
	return reading.Unset(ExemptFields), nil
}

// ReadFields loads the inference packages and every package that imports one of
// them, and notes how each struct field is used.
//
// Types are resolved, unlike in [Read]. A field name such as MaxBytes or Now
// occurs on many structs, so an answer by name would hide most of what this
// looks for.
func ReadFields(root string) (*FieldReading, error) {
	module, err := modulePath(root)
	if err != nil {
		return nil, err
	}
	patterns, err := fieldPatterns(root, module)
	if err != nil {
		return nil, err
	}
	loaded, err := packages.Load(&packages.Config{
		Dir: root,
		Mode: packages.NeedName | packages.NeedFiles | packages.NeedCompiledGoFiles |
			packages.NeedImports | packages.NeedSyntax | packages.NeedTypes | packages.NeedTypesInfo,
	}, patterns...)
	if err != nil {
		return nil, fmt.Errorf("load the inference packages: %w", err)
	}
	reading := &FieldReading{uses: make(map[string]*fieldUse)}
	for _, pkg := range loaded {
		for _, problem := range pkg.Errors {
			err = errors.Join(err, fmt.Errorf("load %s: %w", pkg.PkgPath, problem))
		}
		if rel, inside := strings.CutPrefix(pkg.PkgPath, module+"/"); inside && inVertical(rel+"/") {
			reading.declare(pkg, rel)
		}
	}
	if err != nil {
		return nil, err
	}
	for _, pkg := range loaded {
		noter := fieldNoter{info: pkg.TypesInfo, uses: reading.uses, written: make(map[ast.Expr]bool)}
		for _, file := range pkg.Syntax {
			ast.Inspect(file, noter.note)
		}
	}
	return reading, nil
}

// fieldPatterns is the package pattern of every directory of the module whose
// product code belongs to the inference vertical or imports it.
func fieldPatterns(root, module string) ([]string, error) {
	files, err := goFiles(root)
	if err != nil {
		return nil, err
	}
	fset := token.NewFileSet()
	directories := make(map[string]bool)
	for _, rel := range files {
		if inVertical(rel) {
			directories[path.Dir(rel)] = true
			continue
		}
		file, err := parser.ParseFile(fset, filepath.Join(root, filepath.FromSlash(rel)), nil, parser.ImportsOnly)
		if err != nil {
			return nil, fmt.Errorf("parse the imports of %s: %w", rel, err)
		}
		if slices.ContainsFunc(file.Imports, func(spec *ast.ImportSpec) bool {
			imported, inside := strings.CutPrefix(strings.Trim(spec.Path.Value, `"`), module+"/")
			return inside && inVertical(imported+"/")
		}) {
			directories[path.Dir(rel)] = true
		}
	}
	patterns := make([]string, 0, len(directories))
	for _, directory := range slices.Sorted(maps.Keys(directories)) {
		patterns = append(patterns, "./"+directory)
	}
	return patterns, nil
}

// declare notes the fields of every struct type the package declares.
func (r *FieldReading) declare(pkg *packages.Package, rel string) {
	scope := pkg.Types.Scope()
	for _, name := range scope.Names() {
		declared, isType := scope.Lookup(name).(*types.TypeName)
		if !isType || declared.IsAlias() {
			continue
		}
		structure, isStruct := declared.Type().Underlying().(*types.Struct)
		if !isStruct {
			continue
		}
		for field := range structure.Fields() {
			position := pkg.Fset.Position(field.Pos())
			r.uses[fieldName(declared, field)] = &fieldUse{finding: Finding{
				Name: name + "." + field.Name(), Package: pkg.PkgPath,
				File: rel + "/" + filepath.Base(position.Filename), Line: position.Line,
			}}
		}
	}
}

// fieldName is how a reading and [ExemptFields] name a field.
func fieldName(declared *types.TypeName, field *types.Var) string {
	return declared.Pkg().Name() + "." + declared.Name() + "." + field.Name()
}

// Declared names every struct field the walk found, sorted, so a gate can assert
// that it reached a corpus and that an exemption names something in it.
func (r *FieldReading) Declared() []string {
	return slices.Sorted(maps.Keys(r.uses))
}

// Unset reports every field that product code reads and never sets, in the order
// of their names, leaving out the names exempt holds.
func (r *FieldReading) Unset(exempt map[string]string) []Finding {
	findings := make([]Finding, 0)
	for _, name := range slices.Sorted(maps.Keys(r.uses)) {
		use := r.uses[name]
		if use.set || !use.read || exemptField(exempt, name) {
			continue
		}
		findings = append(findings, use.finding)
	}
	return findings
}

// exemptField reports whether exempt names a field or the struct it is in.
func exemptField(exempt map[string]string, name string) bool {
	if _, named := exempt[name]; named {
		return true
	}
	_, named := exempt[name[:strings.LastIndexByte(name, '.')]]
	return named
}

// fieldNoter notes the uses of fields in the files of one package.
type fieldNoter struct {
	info *types.Info
	uses map[string]*fieldUse
	// written holds the selectors that stand on the left of an assignment, so
	// that visiting them later does not count as a read.
	written map[ast.Expr]bool
}

// note records what one syntax node does with a field. Where a use is unclear it
// counts as setting the field: the guard may miss a field, and it must not
// report one that the product sets.
func (n *fieldNoter) note(node ast.Node) bool {
	switch typed := node.(type) {
	case *ast.AssignStmt:
		for _, target := range typed.Lhs {
			n.write(target)
		}
	case *ast.IncDecStmt:
		n.write(typed.X)
	case *ast.RangeStmt:
		n.write(typed.Key)
		n.write(typed.Value)
	case *ast.UnaryExpr:
		if typed.Op == token.AND {
			n.write(typed.X)
		}
	case *ast.CompositeLit:
		n.literal(typed)
	case *ast.CallExpr:
		n.call(typed)
	case *ast.SelectorExpr:
		n.selector(typed)
	}
	return true
}

// selector notes a field read, and a method call that can change the field it is
// called on, such as Lock on a mutex.
func (n *fieldNoter) selector(expression *ast.SelectorExpr) {
	selection := n.info.Selections[expression]
	if selection == nil {
		return
	}
	if selection.Kind() == types.FieldVal {
		if !n.written[expression] {
			n.each(selection, func(use *fieldUse) { use.read = true })
		}
		return
	}
	method, isFunction := selection.Obj().(*types.Func)
	if !isFunction {
		return
	}
	if receiver := method.Signature().Recv(); receiver != nil && isPointer(receiver.Type()) && !isPointer(selection.Recv()) {
		n.write(expression.X)
	}
}

// write notes that an expression is assigned to or has its address taken. An
// assignment to a.b.c also changes a.b when b is a struct, and only follows it
// when b is a pointer.
func (n *fieldNoter) write(expression ast.Expr) {
	for {
		switch typed := expression.(type) {
		case *ast.ParenExpr:
			expression = typed.X
		case *ast.IndexExpr:
			if _, isArray := n.info.TypeOf(typed.X).Underlying().(*types.Array); !isArray {
				return
			}
			expression = typed.X
		case *ast.SelectorExpr:
			selection := n.info.Selections[typed]
			if selection == nil || selection.Kind() != types.FieldVal {
				return
			}
			n.written[typed] = true
			n.each(selection, func(use *fieldUse) { use.set = true })
			if isPointer(n.info.TypeOf(typed.X)) {
				return
			}
			expression = typed.X
		default:
			return
		}
	}
}

// each visits the field a selection names, and the embedded fields it passes on
// the way.
func (n *fieldNoter) each(selection *types.Selection, visit func(*fieldUse)) {
	current := selection.Recv()
	for _, index := range selection.Index() {
		structure, isStruct := dereference(current).Underlying().(*types.Struct)
		if !isStruct {
			return
		}
		field := structure.Field(index)
		if use := n.useOf(current, field); use != nil {
			visit(use)
		}
		current = field.Type()
	}
}

// useOf is the record of a field of owner, or nil when the vertical does not
// declare owner.
func (n *fieldNoter) useOf(owner types.Type, field *types.Var) *fieldUse {
	named, isNamed := types.Unalias(dereference(owner)).(*types.Named)
	if !isNamed || named.Obj().Pkg() == nil {
		return nil
	}
	return n.uses[fieldName(named.Obj(), field)]
}

// literal notes the fields a composite literal sets.
func (n *fieldNoter) literal(expression *ast.CompositeLit) {
	owner := n.info.TypeOf(expression)
	structure, isStruct := dereference(owner).Underlying().(*types.Struct)
	if !isStruct {
		return
	}
	named := make(map[string]bool, len(expression.Elts))
	for _, element := range expression.Elts {
		pair, keyed := element.(*ast.KeyValueExpr)
		if !keyed {
			n.setAll(owner, make(map[types.Type]bool))
			return
		}
		if key, isName := pair.Key.(*ast.Ident); isName {
			named[key.Name] = true
		}
	}
	for field := range structure.Fields() {
		if use := n.useOf(owner, field); use != nil && named[field.Name()] {
			use.set = true
		}
	}
}

// call notes the two calls that set the fields of a struct without naming them:
// a conversion from another type, and a decoder that takes a pointer as any.
func (n *fieldNoter) call(expression *ast.CallExpr) {
	if function := n.info.Types[expression.Fun]; function.IsType() {
		n.setAll(function.Type, make(map[types.Type]bool))
		return
	}
	signature, isCall := n.info.TypeOf(expression.Fun).Underlying().(*types.Signature)
	if !isCall {
		return
	}
	for i, argument := range expression.Args {
		if isPointer(n.info.TypeOf(argument)) && isEmptyInterface(parameterType(signature, i)) {
			n.setAll(n.info.TypeOf(argument), make(map[types.Type]bool))
		}
	}
}

// setAll marks every field of a type as set, and the fields of the types it
// holds.
func (n *fieldNoter) setAll(owner types.Type, seen map[types.Type]bool) {
	if owner == nil || seen[owner] {
		return
	}
	seen[owner] = true
	switch underlying := owner.Underlying().(type) {
	case *types.Pointer:
		n.setAll(underlying.Elem(), seen)
	case *types.Slice:
		n.setAll(underlying.Elem(), seen)
	case *types.Array:
		n.setAll(underlying.Elem(), seen)
	case *types.Map:
		n.setAll(underlying.Elem(), seen)
	case *types.Struct:
		for field := range underlying.Fields() {
			if use := n.useOf(owner, field); use != nil {
				use.set = true
			}
			n.setAll(field.Type(), seen)
		}
	}
}

// parameterType is the type of the parameter that argument i is passed to.
func parameterType(signature *types.Signature, i int) types.Type {
	parameters := signature.Params()
	last := parameters.Len() - 1
	if signature.Variadic() && i >= last {
		if elements, isSlice := parameters.At(last).Type().Underlying().(*types.Slice); isSlice {
			return elements.Elem()
		}
	}
	if i > last {
		return nil
	}
	return parameters.At(i).Type()
}

// isEmptyInterface reports whether a type is an interface any value satisfies.
func isEmptyInterface(candidate types.Type) bool {
	if candidate == nil {
		return false
	}
	if _, isParameter := types.Unalias(candidate).(*types.TypeParam); isParameter {
		return false
	}
	declared, isInterface := candidate.Underlying().(*types.Interface)
	return isInterface && declared.Empty()
}

// isPointer reports whether a type is a pointer. A missing type is not one.
func isPointer(candidate types.Type) bool {
	if candidate == nil {
		return false
	}
	_, pointer := candidate.Underlying().(*types.Pointer)
	return pointer
}

// dereference is the type a pointer points to, or the type itself.
func dereference(candidate types.Type) types.Type {
	if pointer, isPointer := candidate.Underlying().(*types.Pointer); isPointer {
		return pointer.Elem()
	}
	return candidate
}
