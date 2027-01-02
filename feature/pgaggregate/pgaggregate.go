// Package pgaggregate owns the user-defined aggregates of PostgreSQL: the
// functions CREATE AGGREGATE makes of a state function and a state type, in
// the ordinary, ordered-set and hypothetical-set forms, with their
// moving-aggregate half. It holds the desired and observed models with their
// codecs, the change and the operation, every stage's service and the render
// handler, which engine/builtin registers on PostgreSQL and YugabyteDB.
//
// An aggregate shares the names of its schema's functions and is told apart
// from them, and from another aggregate, by its argument types. A query calls
// it as it calls a function, and it calls functions itself, so each value
// says so through [schemaext.RoutineDefiner], which is how a host orders
// functions and views around it without importing this package.
//
// CockroachDB has aggregates of its own and no CREATE AGGREGATE: 25.4 and 26.4
// both answer the statement with "unimplemented" (SQLSTATE 0A000).
package pgaggregate

import (
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/internal/routineargs"
	"ptah.run/internal/tableref"
)

// Owner is the provider identity the bundled runtime registers this owner
// under.
const Owner = "ptah.run/pgaggregate"

// Kind identifies one aggregate.
const Kind schemaext.Kind = "ptah.run/pgaggregate/aggregate"

// The values of FINALFUNC_MODIFY and PARALLEL.
const (
	ReadOnly   = "READ_ONLY"
	Shareable  = "SHAREABLE"
	ReadWrite  = "READ_WRITE"
	Safe       = "SAFE"
	Restricted = "RESTRICTED"
	Unsafe     = "UNSAFE"
)

// Definition is an aggregate as CREATE AGGREGATE states it. Its schema and
// its name are the identity of its object, never fields here. A function, a
// type and an operator are written as the statement takes them, a name of one
// part being one the search path of the session finds.
type Definition struct {
	// Arguments is the argument list, as CREATE AGGREGATE takes it between its
	// parentheses: `x double precision`, `VARIADIC "any"`, or the direct
	// arguments, ORDER BY and the aggregated ones of an ordered-set aggregate.
	// Empty is the `*` of an aggregate over no argument.
	Arguments string `json:"arguments,omitempty"`
	// StateFunc is the state transition function, and StateType the type of
	// the state it keeps.
	StateFunc string `json:"state_func"`
	StateType string `json:"state_type"`
	// StateSize is the approximate size of the state in bytes the planner
	// assumes, or 0 for the size PostgreSQL assumes for the type. PostgreSQL
	// stores a negative size too, and has aggregates of its own with -1.
	StateSize int `json:"state_size,omitempty"`
	// FinalFunc computes the result from the state. Without one the result is
	// the state. FinalFuncExtra passes it the arguments as NULLs of their
	// types, and FinalFuncModify is [ReadOnly], [Shareable] or [ReadWrite],
	// empty for the default of the form: READ_WRITE for an ordered-set
	// aggregate and READ_ONLY for any other.
	FinalFunc       string `json:"final_func,omitempty"`
	FinalFuncExtra  bool   `json:"final_func_extra,omitempty"`
	FinalFuncModify string `json:"final_func_modify,omitempty"`
	// CombineFunc joins two states, and SerialFunc and DeserialFunc carry a
	// state of the type internal between processes.
	CombineFunc  string `json:"combine_func,omitempty"`
	SerialFunc   string `json:"serial_func,omitempty"`
	DeserialFunc string `json:"deserial_func,omitempty"`
	// InitialValue is the text of the first state. Nil starts from NULL.
	InitialValue *string `json:"initial_value,omitempty"`
	// The Moving fields are the same settings of the moving-aggregate half,
	// which a window with a moving frame uses. MovingInverseFunc takes a row
	// out of the state. An aggregate has the half when MovingStateFunc is set.
	MovingStateFunc       string  `json:"moving_state_func,omitempty"`
	MovingInverseFunc     string  `json:"moving_inverse_func,omitempty"`
	MovingStateType       string  `json:"moving_state_type,omitempty"`
	MovingStateSize       int     `json:"moving_state_size,omitempty"`
	MovingFinalFunc       string  `json:"moving_final_func,omitempty"`
	MovingFinalFuncExtra  bool    `json:"moving_final_func_extra,omitempty"`
	MovingFinalFuncModify string  `json:"moving_final_func_modify,omitempty"`
	MovingInitialValue    *string `json:"moving_initial_value,omitempty"`
	// SortOperator is the operator whose first row in its order the aggregate
	// returns, such as `>` for a maximum: an operator, or schema.operator.
	SortOperator string `json:"sort_operator,omitempty"`
	// Parallel is [Safe] or [Restricted], empty for [Unsafe], the default.
	Parallel string `json:"parallel,omitempty"`
	// Hypothetical makes an ordered-set aggregate a hypothetical-set one.
	Hypothetical bool `json:"hypothetical,omitempty"`
}

// Desired is an aggregate a declaration asks for. An option it leaves out has
// the default of the statement, so leaving one out asks for its removal.
type Desired struct {
	Definition
	// Comment is the aggregate's comment, empty for none.
	Comment string `json:"comment,omitempty"`
	// StructName is the Go struct that declared the aggregate, empty for
	// another source.
	StructName string `json:"struct_name,omitempty"`
}

// Observed is an aggregate as pg_aggregate reports it. The name of a function
// or an operator has the schema pg_catalog where it is of that schema, and none
// where it is of the connection's default schema and no function of pg_catalog
// has the name, which a name without a schema finds first.
type Observed struct {
	Definition
	// ResultType is the type a call returns, which CREATE OR REPLACE cannot
	// change.
	ResultType string `json:"result_type,omitempty"`
	Comment    string `json:"comment,omitempty"`
}

// Kind returns the owned identity.
func (*Desired) Kind() schemaext.Kind { return Kind }

// Kind returns the owned identity.
func (*Observed) Kind() schemaext.Kind { return Kind }

// Clone returns an independent declaration. A nil receiver remains typed nil.
func (v *Desired) Clone() schemaext.Value { return v.Copy() }

// Copy is [Desired.Clone] without the interface. A nil receiver returns nil.
func (v *Desired) Copy() *Desired {
	if v == nil {
		return nil
	}
	copied := *v
	copied.Definition = v.Definition.copied()
	return &copied
}

// Clone returns an independent observation. A nil receiver remains typed nil.
func (v *Observed) Clone() schemaext.Value { return v.Copy() }

// Copy is [Observed.Clone] without the interface. A nil receiver returns nil.
func (v *Observed) Copy() *Observed {
	if v == nil {
		return nil
	}
	copied := *v
	copied.Definition = v.Definition.copied()
	return &copied
}

func (d Definition) copied() Definition {
	for _, text := range []**string{&d.InitialValue, &d.MovingInitialValue} {
		if *text != nil {
			*text = new(**text)
		}
	}
	return d
}

// Equal reports whether other declares the same aggregate in the same words.
func (v *Desired) Equal(other schemaext.Value) bool {
	w, ok := other.(*Desired)
	if !ok || v == nil || w == nil {
		return ok && v == nil && w == nil
	}
	return v.Comment == w.Comment && v.StructName == w.StructName && v.Definition.equal(w.Definition)
}

// Equal reports whether other observes the same aggregate.
func (v *Observed) Equal(other schemaext.Value) bool {
	w, ok := other.(*Observed)
	if !ok || v == nil || w == nil {
		return ok && v == nil && w == nil
	}
	return v.ResultType == w.ResultType && v.Comment == w.Comment && v.Definition.equal(w.Definition)
}

// equal compares two definitions as written, byte for byte.
func (d Definition) equal(w Definition) bool {
	sameText := func(a, b *string) bool { return (a == nil) == (b == nil) && (a == nil || *a == *b) }
	if !sameText(d.InitialValue, w.InitialValue) || !sameText(d.MovingInitialValue, w.MovingInitialValue) {
		return false
	}
	other := w
	other.InitialValue, other.MovingInitialValue = d.InitialValue, d.MovingInitialValue
	return d == other
}

// Desired captures an observation as the declaration that keeps it. A function
// or an operator of pg_catalog loses its schema: a name without one finds it
// there first. A nil receiver remains nil.
func (v *Observed) Desired() *Desired {
	if v == nil {
		return nil
	}
	declared := &Desired{Definition: v.Definition.copied(), Comment: v.Comment}
	for _, name := range []*string{
		&declared.StateFunc, &declared.FinalFunc, &declared.CombineFunc, &declared.SerialFunc, &declared.DeserialFunc,
		&declared.MovingStateFunc, &declared.MovingInverseFunc, &declared.MovingFinalFunc, &declared.SortOperator,
	} {
		*name = strings.TrimPrefix(*name, systemSchema+".")
	}
	return declared
}

// Observed projects a declaration as the aggregate its statement leaves. The
// result type is the state type without a final function, and unknown with one,
// since only the server holds what that function returns.
func (v *Desired) Observed() *Observed {
	if v == nil {
		return nil
	}
	observed := &Observed{Definition: v.Definition.copied(), Comment: v.Comment}
	if v.FinalFunc == "" {
		observed.ResultType = v.StateType
	}
	return observed
}

// Functions are the functions the definition names, as written, without the
// options it leaves out.
func (d Definition) Functions() []string {
	return slices.DeleteFunc([]string{
		d.StateFunc, d.FinalFunc, d.CombineFunc, d.SerialFunc, d.DeserialFunc, d.MovingStateFunc, d.MovingInverseFunc, d.MovingFinalFunc,
	}, func(name string) bool { return name == "" })
}

// Types are the types the definition names, as written: its arguments', its
// state's and its moving state's.
func (d Definition) Types() []string {
	direct, ordered, _ := d.splitArguments()
	types := slices.Concat(routineargs.ArgumentTypes(direct), routineargs.ArgumentTypes(ordered), []string{d.StateType})
	if d.MovingStateType != "" {
		types = append(types, d.MovingStateType)
	}
	return types
}

// DefinedRoutine reports the aggregate as a function of its name and argument
// types, calling the functions of its definition; see
// [schemaext.RoutineDefiner].
func (v *Desired) DefinedRoutine(ref objectidentity.ID) schemaext.DefinedRoutine {
	return definedRoutine(ref, v.Definition)
}

// DefinedRoutine reports the aggregate as a function of its name and argument
// types, calling the functions of its definition; see
// [schemaext.RoutineDefiner].
func (v *Observed) DefinedRoutine(ref objectidentity.ID) schemaext.DefinedRoutine {
	return definedRoutine(ref, v.Definition)
}

func definedRoutine(ref objectidentity.ID, definition Definition) schemaext.DefinedRoutine {
	ref.Kind = objectidentity.KindFunction
	return schemaext.DefinedRoutine{ID: ref, Label: "aggregate " + Name(ref), Calls: definition.Functions(), Types: definition.Types()}
}

// splitArguments divides the argument list at the ORDER BY of an ordered-set
// aggregate. Without one every argument is an aggregated one and ordered is
// false.
func (d Definition) splitArguments() (direct, aggregated string, ordered bool) {
	return splitOrderBy(d.Arguments)
}

// splitOrderBy divides an argument list at a top-level ORDER BY.
func splitOrderBy(arguments string) (direct, aggregated string, ordered bool) {
	quoted := false
	for i := 0; i < len(arguments); i++ {
		if arguments[i] == '"' {
			quoted = !quoted
		}
		if quoted || i > 0 && !isSpace(arguments[i-1]) {
			continue
		}
		rest := arguments[i:]
		if len(rest) < len("ORDER") || !strings.EqualFold(rest[:len("ORDER")], "ORDER") {
			continue
		}
		after := strings.TrimLeft(rest[len("ORDER"):], " \t\r\n")
		if len(after) == len(rest)-len("ORDER") || len(after) < len("BY ") || !strings.EqualFold(after[:len("BY")], "BY") || !isSpace(after[len("BY")]) {
			continue
		}
		return strings.TrimSpace(arguments[:i]), strings.TrimSpace(after[len("BY"):]), true
	}
	return "", strings.TrimSpace(arguments), false
}

func isSpace(character byte) bool { return strings.IndexByte(" \t\r\n", character) >= 0 }

// Ordered reports whether the aggregate is an ordered-set one.
func (d Definition) Ordered() bool {
	_, _, ordered := d.splitArguments()
	return ordered
}

// signature is the argument types that identify the aggregate, as
// pg_proc.proargtypes holds them: the direct arguments and then the aggregated
// ones. A final VARIADIC "any" among both is one argument there.
func signature(arguments string) string {
	list := ParseArguments(arguments)
	direct, aggregated := list.Direct, list.Aggregated
	if variadicAny(direct) && variadicAny(aggregated) {
		aggregated = nil
	}
	var types []string
	for _, argument := range slices.Concat(direct, aggregated) {
		types = append(types, routineargs.AddressedTypes(argument.Type))
	}
	return strings.Join(types, ", ")
}

// variadicAny reports whether the last argument of a list is VARIADIC "any".
func variadicAny(list []Argument) bool {
	return len(list) > 0 && list[len(list)-1].Variadic && list[len(list)-1].Type == `"any"`
}

// Ref builds the identity of the aggregate schema.name over arguments under
// PostgreSQL's identifier rules. An empty schema leaves it to the connection's
// default schema, which the identity records as defaulted.
func Ref(schema, name, arguments string) objectidentity.ID {
	return RefWith(identifier.ForDialect(platform.Postgres), schema, name, arguments)
}

// RefWith is [Ref] under explicit identifier rules, which is how a comparison
// pairs a declaration and an observation that spelled the schema differently.
func RefWith(semantics identifier.Semantics, schema, name, arguments string) objectidentity.ID {
	builder := objectidentity.NewBuilder(semantics)
	ref := builder.TablePartsVerbatim(schema, name)
	ref.Kind = objectidentity.Kind(Kind)
	ref.Signature = builder.Function("f", signature(arguments)).Signature
	return ref
}

// ValidateRef requires a schema-scoped identity of this kind with a name.
func ValidateRef(ref objectidentity.ID) error {
	if ref.Kind != objectidentity.Kind(Kind) || ref.Name.Source == "" || ref.Name.Normalized == "" || !ref.Parent.Empty() || !ref.Database.Empty() ||
		!ref.Namespace.IsZero() || !ref.Catalog.Empty() {
		return fmt.Errorf("%w: an aggregate requires a schema-scoped identity with a name", schemaext.ErrInvalidValue)
	}
	return schemaext.ValidText("aggregate name", ref.Name.Source)
}

// QualifiedName is the aggregate's name as its source spelled it: schema.name
// where the schema was written, and the bare name where it was defaulted. A
// part that needs quotes is written in double quotes.
func QualifiedName(ref objectidentity.ID) string {
	return tableref.CanonicalExact(ref.Schema.Authored(), ref.Name.Source)
}

// Name is how a statement and a report name the aggregate: its qualified name
// and its argument types.
func Name(ref objectidentity.ID) string {
	var types []string
	for _, part := range ref.Signature.Values() {
		types = append(types, part.Source)
	}
	if len(types) == 0 {
		return QualifiedName(ref) + "(*)"
	}
	return QualifiedName(ref) + "(" + strings.Join(types, ", ") + ")"
}

// DesiredObject records a declared aggregate under its identity.
func DesiredObject(schema, name string, value *Desired) (schemaext.Object, error) {
	if err := ValidateDesired(value); err != nil {
		return schemaext.Object{}, err
	}
	object := schemaext.Object{Ref: Ref(schema, name, value.Arguments), Value: value.Copy()}
	return object, ValidateRef(object.Ref)
}

// DeclaredObject is [DesiredObject] bound to the targets that have
// user-defined aggregates, which every source but one that states targets of
// its own uses: a schema rendered or planned for another target is refused by
// the runtime's policy rather than by a renderer.
func DeclaredObject(schema, name string, value *Desired, targets []string) (schemaext.Object, error) {
	object, err := DesiredObject(schema, name, value)
	object.Targets = slices.Clone(targets)
	return object, err
}

// ObservedObject records an aggregate a read found.
func ObservedObject(schema, name string, value *Observed) (schemaext.Object, error) {
	if err := ValidateObserved(value); err != nil {
		return schemaext.Object{}, err
	}
	object := schemaext.Object{Ref: Ref(schema, name, value.Arguments), Value: value.Copy()}
	return object, ValidateRef(object.Ref)
}

// ValidateDesired refuses a declaration CREATE AGGREGATE takes in no form; see
// [Definition.Validate]. Nil is invalid.
func ValidateDesired(v *Desired) error {
	if v == nil {
		return invalid(schemaext.Desired, fmt.Errorf("%w: nil aggregate declaration", schemaext.ErrInvalidValue))
	}
	for _, text := range [][2]string{{"comment", v.Comment}, {"struct name", v.StructName}} {
		if err := schemaext.ValidText("aggregate "+text[0], text[1]); err != nil {
			return invalid(schemaext.Desired, err)
		}
	}
	return invalid(schemaext.Desired, v.Definition.Validate())
}

// ValidateObserved refuses an observation no catalog reports; see
// [Definition.Validate]. Nil is invalid.
func ValidateObserved(v *Observed) error {
	if v == nil {
		return invalid(schemaext.Observed, fmt.Errorf("%w: nil aggregate observation", schemaext.ErrInvalidValue))
	}
	for _, text := range [][2]string{{"comment", v.Comment}, {"result type", v.ResultType}} {
		if err := schemaext.ValidText("aggregate "+text[0], text[1]); err != nil {
			return invalid(schemaext.Observed, err)
		}
	}
	return invalid(schemaext.Observed, v.Definition.Validate())
}

// Validate refuses what the server refuses whatever the database holds: a
// definition without a state function or a state type, an option of a half the
// definition does not have, and a value its option does not take.
func (d Definition) Validate() error {
	for _, text := range [][2]string{
		{"arguments", d.Arguments}, {"state function", d.StateFunc}, {"state type", d.StateType}, {"final function", d.FinalFunc},
		{"combine function", d.CombineFunc}, {"serialization function", d.SerialFunc}, {"deserialization function", d.DeserialFunc},
		{"moving state function", d.MovingStateFunc}, {"moving inverse function", d.MovingInverseFunc}, {"moving state type", d.MovingStateType},
		{"moving final function", d.MovingFinalFunc}, {"sort operator", d.SortOperator}, {"initial value", textOf(d.InitialValue)},
		{"moving initial value", textOf(d.MovingInitialValue)},
	} {
		if err := schemaext.ValidText("aggregate "+text[0], text[1]); err != nil {
			return err
		}
	}
	if err := d.validateArguments(); err != nil {
		return err
	}
	if err := d.validateOptions(); err != nil {
		return err
	}
	return d.validateMoving()
}

func refused(format string, values ...any) error {
	return fmt.Errorf("%w: "+format, append([]any{schemaext.ErrInvalidValue}, values...)...)
}

// validateArguments refuses an argument the server takes in no aggregate: one
// that returns a value, and one whose type the list leaves out.
func (d Definition) validateArguments() error {
	direct, aggregated, _ := d.splitArguments()
	for _, text := range slices.Concat(routineargs.Split(direct), routineargs.Split(aggregated)) {
		switch argument := routineargs.ParseArgument(text); {
		case argument.Mode == "out" || argument.Mode == "inout":
			return refused("the argument %s of an aggregate cannot have the mode %s", text, strings.ToUpper(argument.Mode))
		case argument.Type == "":
			return refused("the argument %s of an aggregate has no type", text)
		}
	}
	return nil
}

// validateOptions refuses an impossible set of options of the plain half.
func (d Definition) validateOptions() error {
	switch {
	case strings.TrimSpace(d.StateFunc) == "":
		return refused("an aggregate needs a state function")
	case strings.TrimSpace(d.StateType) == "":
		return refused("an aggregate needs a state type")
	case d.FinalFunc == "" && (d.FinalFuncExtra || d.FinalFuncModify != ""):
		return refused("an aggregate without a final function cannot state how one is called")
	case (d.SerialFunc == "") != (d.DeserialFunc == ""):
		return refused("an aggregate needs a serialization function and a deserialization function together")
	case d.Hypothetical && !d.Ordered():
		return refused("a hypothetical-set aggregate needs ORDER BY in its arguments")
	case d.Parallel != "" && !slices.Contains([]string{Safe, Restricted, Unsafe}, d.Parallel):
		return refused("aggregate parallel is SAFE, RESTRICTED or UNSAFE, not %q", d.Parallel)
	}
	return validateModify(d.FinalFuncModify)
}

// validateMoving refuses an impossible set of options of the moving half.
func (d Definition) validateMoving() error {
	switch {
	case d.MovingStateFunc == "" && d.moving():
		return refused("an aggregate needs a moving state function to have the other moving options")
	case d.MovingStateFunc != "" && (d.MovingInverseFunc == "" || d.MovingStateType == ""):
		return refused("a moving state function needs a moving inverse function and a moving state type")
	case d.MovingFinalFunc == "" && (d.MovingFinalFuncExtra || d.MovingFinalFuncModify != ""):
		return refused("an aggregate without a moving final function cannot state how one is called")
	}
	return validateModify(d.MovingFinalFuncModify)
}

func validateModify(modify string) error {
	if modify != "" && !slices.Contains([]string{ReadOnly, Shareable, ReadWrite}, modify) {
		return refused("the final function of an aggregate is READ_ONLY, SHAREABLE or READ_WRITE, not %q", modify)
	}
	return nil
}

// moving reports whether the definition states an option of the
// moving-aggregate half beside its state function.
func (d Definition) moving() bool {
	return d.MovingInverseFunc != "" || d.MovingStateType != "" || d.MovingStateSize != 0 || d.MovingFinalFunc != "" || d.MovingFinalFuncExtra ||
		d.MovingFinalFuncModify != "" || d.MovingInitialValue != nil
}

func textOf(value *string) string {
	if value == nil {
		return ""
	}
	return *value
}

// Targets returns the targets with user-defined aggregates, in a new slice.
func Targets() []string { return []string{platform.Postgres, platform.YugabyteDB} }

func supported(target string) bool {
	return slices.Contains(Targets(), platform.NormalizeDialect(target))
}

func invalid(representation schemaext.Representation, err error) error {
	if err == nil {
		return nil
	}
	return &schemaext.InvalidModelError{Kind: Kind, Representation: representation, Message: err.Error()}
}
