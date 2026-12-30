package atlashcl

import (
	"encoding/csv"
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"

	"github.com/hashicorp/hcl/v2"
	"github.com/hashicorp/hcl/v2/ext/tryfunc"
	"github.com/hashicorp/hcl/v2/hclsyntax"
	ctyyaml "github.com/zclconf/go-cty-yaml"
	"github.com/zclconf/go-cty/cty"
	"github.com/zclconf/go-cty/cty/convert"
	"github.com/zclconf/go-cty/cty/function"
	"github.com/zclconf/go-cty/cty/function/stdlib"

	"ptah.run/internal/hcldiag"
)

const (
	variableBlockType = "variable"
	localsBlockType   = "locals"
)

// varNamespace and localNamespace are the two root names an expression can use
// to reach the evaluation context. Everything else a schema file writes as a
// traversal -- schema.x, column.c, enum.status, a bare type keyword -- is a
// reference this package resolves from source text, not a value.
const (
	varNamespace   = "var"
	localNamespace = "local"
)

// newEvalContext builds the evaluation context an HCL schema file is parsed
// against: the `var.` namespace from its `variable` blocks, the `local.`
// namespace from its `locals` blocks, and the function set.
//
// Before this existed every attribute was evaluated against a nil context, so
// `var.status` could not resolve and the raw source text "var.status" was
// written into the schema IR and out as DDL -- issue #926.
func newEvalContext(
	body *hclsyntax.Body,
	opts Options,
	printLine func(string),
) (*hcl.EvalContext, error) {
	if shared := opts.SchemaNames.bindings; shared != nil {
		return &hcl.EvalContext{Variables: maps.Clone(shared), Functions: documentFunctions(printLine)}, nil
	}
	overrides, err := parseVarOverrides(opts.Vars, exactString)
	if err != nil {
		return nil, err
	}
	// Applied after the flag text, per [Options.VarValues]: a decoded value is
	// the more specific statement of the two, and it must not be appended to an
	// existing entry the way a repeated --var occurrence is.
	for name, value := range opts.VarValues {
		overrides[name] = exactString(value)
	}
	maps.Copy(overrides, opts.ProjectVars)
	ctx := &hcl.EvalContext{
		Variables: make(map[string]cty.Value),
		Functions: documentFunctions(printLine),
	}
	if err := bindVariables(ctx, body, overrides); err != nil {
		return nil, err
	}
	return bindLocals(ctx, body)
}

// varOverrideRule says how an override is read, for a refusal of one.
const varOverrideRule = `an override is a CSV record of name=value fields, so a field that holds a comma or a double quote has to be quoted: "name=a,b"`

// varOverrideName is the start of an override that names its variable.
var varOverrideName = regexp.MustCompile(`^"?([A-Za-z_][A-Za-z0-9_-]*)=`)

// ParseVarOverrides decodes the overrides of --var and PTAH_VAR into values. It
// is the one grammar for them: a schema file, a project file and a `.test.hcl`
// file read their variables through it.
//
// One occurrence carries comma-separated assignments, matching the pinned Atlas
// community binary: `--var a=1,b=2` sets both. Repeating the flag for one
// name collects a list, which then fails the variable's declared scalar type the
// way that binary fails it ("variable \"v\": string required").
//
// A refusal names the variable or the position of the field, and never the
// text: a variable can hold a password, a comma in it starts a new field, and
// nothing here knows which variables a file declares sensitive.
func ParseVarOverrides(vars []string) (map[string]cty.Value, error) {
	return parseVarOverrides(vars, cty.StringVal)
}

// parseVarOverrides is [ParseVarOverrides] with text making the value of one
// assignment.
func parseVarOverrides(vars []string, text func(string) cty.Value) (map[string]cty.Value, error) {
	overrides := make(map[string]cty.Value)
	for idx, raw := range vars {
		fields, err := csv.NewReader(strings.NewReader(raw)).Read()
		if err != nil {
			return nil, fmt.Errorf("parse %s: %w; %s", unreadableOverride(raw, idx, err), err, varOverrideRule)
		}
		for field, assignment := range fields {
			name, assigned, ok := strings.Cut(assignment, "=")
			if !ok {
				return nil, fmt.Errorf("field %d of variable override %d is not name=value; %s", field+1, idx+1, varOverrideRule)
			}
			if strings.TrimSpace(name) == "" {
				return nil, fmt.Errorf("field %d of variable override %d has an empty name; %s", field+1, idx+1, varOverrideRule)
			}
			value := text(assigned)
			if existing, found := overrides[name]; found {
				value = appendVarValue(existing, value)
			}
			overrides[name] = value
		}
	}
	return overrides, nil
}

// unreadableOverride says which part of raw, the override at idx, the CSV reader
// refused with err: the variable by its name in the first field, and a later
// field by its position. What stands before a "=" there may be the rest of a
// value that holds a comma.
func unreadableOverride(raw string, idx int, err error) string {
	before := 0
	if refused, ok := errors.AsType[*csv.ParseError](err); ok && refused.Line == 1 {
		for at := range min(refused.Column-1, len(raw)) {
			if raw[at] != ',' {
				continue
			}
			if fields, prefixErr := csv.NewReader(strings.NewReader(raw[:at])).Read(); prefixErr == nil {
				before = len(fields)
			}
		}
	}
	if before > 0 {
		return fmt.Sprintf("field %d of variable override %d", before+1, idx+1)
	}
	if name := varOverrideName.FindStringSubmatch(raw); name != nil {
		return fmt.Sprintf("the override of variable %q", name[1])
	}
	return fmt.Sprintf("variable override %d", idx+1)
}

func appendVarValue(existing, value cty.Value) cty.Value {
	if existing.Type().IsListType() {
		return cty.ListVal(append(existing.AsValueSlice(), value))
	}
	return cty.ListVal([]cty.Value{existing, value})
}

// schemaVariable is one parsed top-level `variable` block.
type schemaVariable struct {
	name       string
	typ        cty.Type
	defValue   cty.Value
	hasDefault bool
}

func bindVariables(ctx *hcl.EvalContext, body *hclsyntax.Body, overrides map[string]cty.Value) error {
	values := make(map[string]cty.Value)
	for _, block := range body.Blocks {
		if block.Type != variableBlockType {
			continue
		}
		variable, err := parseVariableBlock(ctx, block)
		if err != nil {
			return err
		}
		value, err := variableValue(variable, overrides)
		if err != nil {
			return err
		}
		// Last declaration wins, with no duplicate diagnostic: measured on the
		// pinned binary, two `variable "v"` blocks parse at exit 0 and the
		// second block's default is the one that reaches the DDL.
		values[variable.name] = value
	}
	if len(values) > 0 {
		ctx.Variables[varNamespace] = cty.ObjectVal(values)
	}
	return ValidateVariables(ctx, body.Blocks, nil)
}

// variableAttrs are the attributes a schema-file `variable` block accepts.
//
// `sensitive` is deliberately absent. It is valid in an atlas.hcl PROJECT file
// but the pinned binary refuses it in a schema file ("An argument named
// \"sensitive\" is not expected here"), so accepting it here would be a
// looser-than-oracle break in a spot no schema needs.
var variableAttrs = []string{"default", "description", "type"}

func parseVariableBlock(ctx *hcl.EvalContext, block *hclsyntax.Block) (schemaVariable, error) {
	if len(block.Labels) != 1 {
		return schemaVariable{}, fmt.Errorf(
			"parse HCL schema at %s: variable block requires exactly one label",
			block.TypeRange.String(),
		)
	}
	for _, nested := range block.Body.Blocks {
		if nested.Type == "validation" {
			continue
		}
		return schemaVariable{}, fmt.Errorf(
			"parse HCL schema at %s: unsupported variable block %q",
			nested.TypeRange.String(), nested.Type,
		)
	}
	for _, name := range sortedAttrNames(block.Body.Attributes) {
		if !slices.Contains(variableAttrs, name) {
			return schemaVariable{}, fmt.Errorf(
				"parse HCL schema at %s: unsupported variable attribute %q",
				block.Body.Attributes[name].NameRange.String(), name,
			)
		}
	}
	return variableFromAttrs(ctx, block)
}

func variableFromAttrs(ctx *hcl.EvalContext, block *hclsyntax.Block) (schemaVariable, error) {
	variable := schemaVariable{name: block.Labels[0]}
	typeAttr, ok := block.Body.Attributes["type"]
	if !ok {
		// Measured: the pinned binary refuses a schema-file variable with no
		// type ("The argument \"type\" is required"). Accepting one exits 0 on
		// a file that binary refuses.
		return schemaVariable{}, fmt.Errorf(
			"parse HCL schema at %s: variable %q requires a type",
			block.TypeRange.String(), variable.name,
		)
	}
	typ, err := variableType(variable.name, typeAttr)
	if err != nil {
		return schemaVariable{}, err
	}
	variable.typ = typ

	defaultAttr, ok := block.Body.Attributes["default"]
	if !ok {
		return variable, nil
	}
	value, diags := defaultAttr.Expr.Value(ctx)
	if diags.HasErrors() {
		return schemaVariable{}, fmt.Errorf(
			"parse HCL schema: variable %q default: %s", variable.name, hcldiag.Stable(diags).Error(),
		)
	}
	converted, err := convertVariable(value, variable.typ)
	if err != nil {
		return schemaVariable{}, fmt.Errorf("variable %q: %s", variable.name, err)
	}
	variable.defValue = converted
	variable.hasDefault = true
	return variable, nil
}

func variableValue(variable schemaVariable, overrides map[string]cty.Value) (cty.Value, error) {
	override, ok := overrides[variable.name]
	if ok {
		converted, err := convertVariable(override, variable.typ)
		if err != nil {
			return cty.NilVal, fmt.Errorf("variable %q: %s", variable.name, err)
		}
		return converted, nil
	}
	if !variable.hasDefault {
		// Byte-identical to the pinned binary's diagnostic, so a script that
		// matches on it keeps working across the two.
		return cty.NilVal, fmt.Errorf("missing value for required variable %q", variable.name)
	}
	return variable.defValue, nil
}

// variableTypeKeywords are the scalar type constraints a schema-file variable
// block accepts, measured one keyword at a time against the pinned binary.
// `float`, `any`, `integer`, `object` and `tuple` are NOT among them: that
// binary reports "There is no variable named \"float\"" for each, and the
// negative control `nosuchkeyword` reports the same, so the list is the
// measured boundary rather than a guess.
var variableTypeKeywords = map[string]cty.Type{
	"bool":   cty.Bool,
	"int":    cty.Number,
	"number": cty.Number,
	"string": cty.String,
}

// variableTypeConstructors are the collection constraints: list(T), set(T) and
// map(T), each over another type constraint.
var variableTypeConstructors = map[string]func(cty.Type) cty.Type{
	"list": cty.List,
	"map":  cty.Map,
	"set":  cty.Set,
}

func variableType(name string, attr *hclsyntax.Attribute) (cty.Type, error) {
	if typ, ok := VariableType(attr.Expr); ok {
		return typ, nil
	}
	return cty.NilType, fmt.Errorf("parse HCL schema at %s: variable %q type is not supported: supported types are %s", attr.NameRange.String(), name, VariableTypes)
}

// rootTraversalName returns the single-step traversal name an expression is,
// such as `string` in `type = string`.
func rootTraversalName(expr hclsyntax.Expression) (string, bool) {
	scope, ok := expr.(*hclsyntax.ScopeTraversalExpr)
	if !ok || len(scope.Traversal) != 1 {
		return "", false
	}
	root, ok := scope.Traversal[0].(hcl.TraverseRoot)
	if !ok {
		return "", false
	}
	return root.Name, true
}

func localDependencies(expr hclsyntax.Expression) []string {
	var names []string
	for _, path := range expr.Variables() {
		if len(path) < 2 || path.RootName() != localNamespace {
			continue
		}
		if ref, ok := traversalPart(path[1]); ok {
			names = append(names, ref)
		}
	}
	return names
}

// A successful try or can says nothing about whether a declared dependency
// has a value yet. Follow references first, leaving undeclared names for HCL.
func bindLocals(ctx *hcl.EvalContext, body *hclsyntax.Body) (*hcl.EvalContext, error) {
	pending := hclsyntax.Attributes{}
	for _, block := range body.Blocks {
		if block.Type != localsBlockType {
			continue
		}
		if err := collectLocals(block, pending); err != nil {
			return nil, err
		}
	}
	values := make(map[string]cty.Value)
	var budget hcldiag.LocalsBudget
	var stack []string
	var bind func(string) error
	bind = func(name string) error {
		attr := pending[name]
		if attr == nil {
			return nil
		}
		if i := slices.Index(stack, name); i >= 0 {
			return fmt.Errorf("parse HCL schema: local dependency cycle: %s -> %s", strings.Join(stack[i:], " -> "), name)
		}
		stack = append(stack, name)
		for _, ref := range localDependencies(attr.Expr) {
			if err := bind(ref); err != nil {
				return err
			}
		}
		stack = stack[:len(stack)-1]
		value, diags := attr.Expr.Value(ctx)
		if diags.HasErrors() {
			return fmt.Errorf("parse HCL schema: local %q: %s", name, hcldiag.Stable(diags).Error())
		}
		if err := budget.Add(value, attr.NameRange); err != nil {
			return err
		}
		values[name] = value
		ctx.Variables[localNamespace] = cty.ObjectVal(values)
		delete(pending, name)
		return nil
	}
	for _, name := range sortedAttrNames(pending) {
		if err := bind(name); err != nil {
			return nil, err
		}
	}
	return ctx, nil
}

func collectLocals(block *hclsyntax.Block, pending hclsyntax.Attributes) error {
	if len(block.Labels) > 0 {
		return fmt.Errorf(
			"parse HCL schema at %s: locals block does not take a label",
			block.TypeRange.String(),
		)
	}
	for _, nested := range block.Body.Blocks {
		if nested.Type == "validation" {
			continue
		}
		return fmt.Errorf(
			"parse HCL schema at %s: unsupported locals block %q",
			nested.TypeRange.String(), nested.Type,
		)
	}
	maps.Copy(pending, block.Body.Attributes)
	return nil
}

func sortedAttrNames(attrs hclsyntax.Attributes) []string {
	names := make([]string, 0, len(attrs))
	for name := range attrs {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

// schemaFunctions is the function set an HCL schema file is evaluated against.
//
// The names come from a measurement, not a guess: each candidate was called
// with no arguments in a column default and run through the pinned Atlas
// community binary v1.3.0. "There is no function named X" means absent;
// anything else -- including an arity complaint -- means present. The negative
// control `nosuchfnxyz` came back absent, so the probe discriminates.
//
// Four names measured PRESENT on that binary are deliberately not here:
// `yamldecode` and `yamlencode` would add a module dependency for a spelling no
// schema needs, and `uuid` and `print` are a nondeterministic generator and a
// debug tap, neither of which belongs in a schema that has to diff stably. A
// file using one of those four is refused here and planned there.
func schemaFunctions(printLine func(string)) map[string]function.Function {
	fns := map[string]function.Function{
		"abs":         stdlib.AbsoluteFunc,
		"can":         tryfunc.CanFunc,
		"ceil":        stdlib.CeilFunc,
		"chomp":       stdlib.ChompFunc,
		"chunklist":   stdlib.ChunklistFunc,
		"compact":     stdlib.CompactFunc,
		"concat":      stdlib.ConcatFunc,
		"contains":    stdlib.ContainsFunc,
		"csvdecode":   stdlib.CSVDecodeFunc,
		"distinct":    stdlib.DistinctFunc,
		"element":     stdlib.ElementFunc,
		"flatten":     stdlib.FlattenFunc,
		"floor":       stdlib.FloorFunc,
		"format":      stdlib.FormatFunc,
		"indent":      stdlib.IndentFunc,
		"index":       stdlib.IndexFunc,
		"join":        stdlib.JoinFunc,
		"keys":        stdlib.KeysFunc,
		"length":      stdlib.LengthFunc,
		"log":         stdlib.LogFunc,
		"lower":       stdlib.LowerFunc,
		"max":         stdlib.MaxFunc,
		"merge":       stdlib.MergeFunc,
		"min":         stdlib.MinFunc,
		"parseint":    stdlib.ParseIntFunc,
		"pow":         stdlib.PowFunc,
		"range":       stdlib.RangeFunc,
		"regex":       stdlib.RegexFunc,
		"regexall":    stdlib.RegexAllFunc,
		"replace":     stdlib.ReplaceFunc,
		"reverse":     stdlib.ReverseListFunc,
		"signum":      stdlib.SignumFunc,
		"slice":       stdlib.SliceFunc,
		"sort":        stdlib.SortFunc,
		"split":       stdlib.SplitFunc,
		"substr":      stdlib.SubstrFunc,
		"timeadd":     stdlib.TimeAddFunc,
		"title":       stdlib.TitleFunc,
		"trim":        stdlib.TrimFunc,
		"trimspace":   stdlib.TrimSpaceFunc,
		"try":         tryfunc.TryFunc,
		"upper":       stdlib.UpperFunc,
		"urlescape":   urlEscapeFunc,
		"urlqueryset": urlQuerySetFunc,
		"urlsetpath":  urlSetPathFunc,
		"urluserinfo": urlUserInfoFunc,
		"values":      stdlib.ValuesFunc,
		"zipmap":      stdlib.ZipmapFunc,
	}
	maps.Copy(fns, valueFunctions())
	maps.Copy(fns, schemaCollectionFunctions())
	maps.Copy(fns, schemaMeasuredExtraFunctions(printLine))
	return fns
}

// schemaMeasuredExtraFunctions holds the three names stokaro/ptah#1627 found
// present in the pinned community binary v1.3.0 and unimplemented here.
//
// The reasons recorded against them were "would add a module dependency" for
// the YAML pair and "a debug tap" for print. The first is answered by using the
// library that produces the same bytes rather than a hand-rolled encoder -- the
// quoting is the tell, since `yamlencode({a = 1})` renders `"a": 1` on that
// binary with the key quoted, which is go-cty-yaml's style and not what a
// marshal of a Go map produces. The second is not an argument against
// implementing a function that an operator debugging a schema file reaches for
// and finds missing.
//
// `uuid` is deliberately absent, and it is not a divergence. It was recorded as
// measured-present because calling `uuid()` on that binary does not answer with
// the absent-marker; measured again for #1627, the answer is `Type "uuid" does
// not accept attributes`, and `type = uuid` renders a `uuid` column at exit 0.
// It is a type keyword, which Ptah already accepts, and never was a function --
// the original probe read one non-absent answer as presence.
func schemaMeasuredExtraFunctions(printLine func(string)) map[string]function.Function {
	return map[string]function.Function{
		"yamldecode": ctyyaml.YAMLDecodeFunc,
		"yamlencode": ctyyaml.YAMLEncodeFunc,
		"print":      printFunc(printLine),
	}
}

// printFunc returns its argument unchanged. Only the compatibility command
// requests the debug output that the community binary sends to stdout.
//
// Returning the argument is what makes it usable inside an expression being
// debugged rather than beside it, and it is what keeps a schema file that calls
// it deterministic: the rendered DDL is the same with the call and without.
func printFunc(printLine func(string)) function.Function {
	return function.New(&function.Spec{
		Params: []function.Parameter{{
			Name:             "value",
			Type:             cty.DynamicPseudoType,
			AllowNull:        true,
			AllowDynamicType: true,
		}},
		Type: func(args []cty.Value) (cty.Type, error) {
			return args[0].Type(), nil
		},
		Impl: func(args []cty.Value, _ cty.Type) (cty.Value, error) {
			printLine(printValueText(args[0]))
			return args[0], nil
		},
	})
}

// printValueText renders one value the way that binary prints it: a string
// unquoted, everything else through cty's own formatting.
func printValueText(value cty.Value) string {
	if value.IsKnown() && !value.IsNull() && value.Type() == cty.String {
		return value.AsString()
	}
	return value.GoString()
}

func schemaCollectionFunctions() map[string]function.Function {
	return map[string]function.Function{
		"alltrue":         allTrueFunc,
		"coalescelist":    stdlib.CoalesceListFunc,
		"endswith":        affixFunc(strings.HasSuffix),
		"formatdate":      stdlib.FormatDateFunc,
		"formatlist":      stdlib.FormatListFunc,
		"jsondecode":      stdlib.JSONDecodeFunc,
		"jsonencode":      stdlib.JSONEncodeFunc,
		"setintersection": stdlib.SetIntersectionFunc,
		"setproduct":      stdlib.SetProductFunc,
		"setsubtract":     stdlib.SetSubtractFunc,
		"setunion":        stdlib.SetUnionFunc,
		"startswith":      affixFunc(strings.HasPrefix),
		// reverse is the LIST reverse and strrev the STRING reverse, measured:
		// `reverse("abc")` is refused ("can only reverse list or tuple values")
		// while `strrev("abc")` renders "cba". go-cty spells them the other way
		// round -- ReverseFunc is the string one -- so a mechanical name match
		// here would have swapped both.
		"strrev":     stdlib.ReverseFunc,
		"tobool":     stdlib.MakeToFunc(cty.Bool),
		"tolist":     stdlib.MakeToFunc(cty.List(cty.DynamicPseudoType)),
		"tonumber":   stdlib.MakeToFunc(cty.Number),
		"toset":      stdlib.MakeToFunc(cty.Set(cty.DynamicPseudoType)),
		"tostring":   stdlib.MakeToFunc(cty.String),
		"trimprefix": stdlib.TrimPrefixFunc,
		"trimsuffix": stdlib.TrimSuffixFunc,
	}
}

// affixFunc builds startswith/endswith, which go-cty's stdlib does not export.
func affixFunc(match func(string, string) bool) function.Function {
	return function.New(&function.Spec{
		Params: []function.Parameter{
			{Name: "str", Type: cty.String},
			{Name: "affix", Type: cty.String},
		},
		Type: function.StaticReturnType(cty.Bool),
		Impl: func(args []cty.Value, _ cty.Type) (cty.Value, error) {
			return cty.BoolVal(match(args[0].AsString(), args[1].AsString())), nil
		},
	})
}

// allTrueFunc reports whether every element of a list of bools is true, which
// go-cty's stdlib does not export either.
var allTrueFunc = function.New(&function.Spec{
	Params: []function.Parameter{{Name: "list", Type: cty.List(cty.Bool)}},
	Type:   function.StaticReturnType(cty.Bool),
	Impl: func(args []cty.Value, _ cty.Type) (cty.Value, error) {
		for _, item := range args[0].AsValueSlice() {
			if item.IsNull() || !item.True() {
				return cty.False, nil
			}
		}
		return cty.True, nil
	},
})

// TestFunctions returns a fresh set for a test document. Test output belongs
// to log steps, so evaluating an expression cannot write into the report.
func TestFunctions() map[string]function.Function {
	return schemaFunctions(func(string) {})
}

// TypedVariable evaluates a typed test variable with schema conversion rules.
// The test reader validates the label and permits untyped declarations too.
func TypedVariable(ctx *hcl.EvalContext, block *hclsyntax.Block, supplied map[string]cty.Value) (cty.Value, error) {
	declaration, err := parseVariableBlock(ctx, block)
	if err != nil {
		return cty.NilVal, err
	}
	return variableValue(declaration, supplied)
}

func convertVariable(value cty.Value, target cty.Type) (cty.Value, error) {
	if (target.IsListType() || target.IsSetType()) && value.Type().IsPrimitiveType() && !value.IsNull() {
		value = cty.TupleVal([]cty.Value{value})
	}
	return convert.Convert(value, target)
}

// DocumentBindings reads typed variables and locals in a script document.
// It returns a fresh namespace. The caller supplies functions for runtime expressions.
func DocumentBindings(body *hclsyntax.Body, supplied map[string]cty.Value) (map[string]cty.Value, error) {
	ctx := &hcl.EvalContext{Variables: make(map[string]cty.Value), Functions: ProjectFunctions()}
	if err := bindVariables(ctx, body, supplied); err != nil {
		return nil, err
	}
	if _, err := bindLocals(ctx, body); err != nil {
		return nil, err
	}
	return ctx.Variables, nil
}
