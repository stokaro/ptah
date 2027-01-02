package pgaggregate

import (
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/objectidentity"
	"ptah.run/core/ptaherr"
	"ptah.run/core/renderer"
	"ptah.run/core/schemaext"
	"ptah.run/internal/tableref"
)

// OperationKind identifies the statements that make one change.
const OperationKind schemaext.Kind = "ptah.run/pgaggregate/operation"

// Action is what an [Operation] does.
type Action string

// Replace changes the aggregate with CREATE OR REPLACE, and Recreate drops it
// and creates it again. SetComment changes the comment alone.
const (
	Create     Action = "create"
	Replace    Action = "replace"
	Recreate   Action = "recreate"
	SetComment Action = "comment"
	Drop       Action = "drop"
)

// Operation creates, changes or drops the aggregate Schema.Name over the
// argument types of Aggregate. Commented says that the statements set the
// comment as well, which one left as it is does not need. IfExists applies to
// a drop.
type Operation struct {
	Action    Action  `json:"action"`
	Schema    string  `json:"schema,omitempty"`
	Name      string  `json:"name"`
	Aggregate Desired `json:"aggregate"`
	Commented bool    `json:"commented,omitempty"`
	IfExists  bool    `json:"if_exists,omitempty"`
}

// Kind returns the stable operation identity.
func (*Operation) Kind() schemaext.Kind { return OperationKind }

// Subject is the identity of the aggregate the statements name; a nil
// operation has the zero identity.
func (v *Operation) Subject() objectidentity.ID {
	if v == nil {
		return objectidentity.ID{}
	}
	return Ref(v.Schema, v.Name, v.Aggregate.Arguments)
}

// CloneExtension returns an independent operation; a nil receiver remains
// typed nil.
func (v *Operation) CloneExtension() ast.ExtensionPayload { return v.Copy() }

// Copy is [Operation.CloneExtension] without the interface.
func (v *Operation) Copy() *Operation {
	if v == nil {
		return nil
	}
	copied := *v
	copied.Aggregate = *v.Aggregate.Copy()
	return &copied
}

// Effect classifies the statements. None of them reads or writes a row of a
// table.
func (v *Operation) Effect() schemaext.Effect {
	switch {
	case v != nil && v.Action == Drop:
		return schemaext.Effect{Impact: schemaext.Destructive, Reason: "dropping an aggregate takes it away from every query that calls it"}
	case v != nil && v.Action == Recreate:
		return schemaext.Effect{Impact: schemaext.Destructive,
			Reason: "the server cannot replace this aggregate in place: it is dropped and created again, a view that calls it refuses the drop, and the new aggregate belongs to the role that runs the statement"}
	case v != nil && v.Action == Replace:
		return schemaext.Effect{Impact: schemaext.Behavioral, Reason: "a replaced aggregate computes its result by another definition"}
	case v != nil && v.Action == SetComment:
		return schemaext.Effect{Impact: schemaext.Additive, Reason: "a comment changes no result"}
	default:
		return schemaext.Effect{Impact: schemaext.Additive, Reason: "creating an aggregate adds a function queries can call"}
	}
}

// Validate requires a known action, a name and a valid aggregate.
func (v *Operation) Validate() error {
	if v == nil {
		return fmt.Errorf("%w: aggregate operation is nil", schemaext.ErrInvalidValue)
	}
	if !slices.Contains([]Action{Create, Replace, Recreate, SetComment, Drop}, v.Action) {
		return fmt.Errorf("%w: aggregate operation has action %q", schemaext.ErrInvalidValue, v.Action)
	}
	for _, text := range [][2]string{{"schema", v.Schema}, {"name", v.Name}} {
		if err := schemaext.ValidText("aggregate "+text[0], text[1]); err != nil {
			return err
		}
	}
	if v.Name == "" {
		return fmt.Errorf("%w: aggregate operation names no aggregate", schemaext.ErrInvalidValue)
	}
	return ValidateDesired(&v.Aggregate)
}

func operationCodec() schemaext.Codec {
	shape := schemaext.ObjectShape{Name: "aggregate operation", Allowed: []string{"action", "schema", "name", "aggregate", "commented", "if_exists"},
		Required: []string{"action", "name", "aggregate"}, NonEmpty: []string{"schema", "name", "commented", "if_exists"}}
	return schemaext.ModelCodec[*Operation]{
		Prototype: &Operation{}, Representation: schemaext.Operation, Version: 1,
		Definition: json.RawMessage(`{"action":"create, replace, recreate, comment or drop","schema":"omitted for the default schema","name":"the aggregate",` +
			`"aggregate":"the declared aggregate the statements name","commented":"true where the comment is set","if_exists":"true for a guarded drop"}`),
		Shape: func(data json.RawMessage) error {
			fields, err := schemaext.DecodeObject(data, shape)
			if err != nil {
				return err
			}
			_, err = Codecs()[0].Decode(fields["aggregate"])
			return err
		},
		Validate: (*Operation).Validate,
		Clone:    (*Operation).Copy,
	}.Codec()
}

// Handlers returns the render descriptor of an [Operation].
func Handlers() []renderer.ExtensionHandler {
	return []renderer.ExtensionHandler{renderer.TypedHandler(&Operation{}, ast.StatementExtension, validateRender, render)}
}

func validateRender(ctx renderer.ExtensionContext, value *Operation) error {
	if !supported(ctx.Target) {
		return renderer.UnsupportedExtension(ctx.Target, OperationKind, ast.StatementExtension)
	}
	if err := value.Validate(); err != nil {
		return &ptaherr.RenderError{Dialect: ctx.Target, Err: ptaherr.ErrInvalidSchemaDiff, Message: err.Error()}
	}
	return nil
}

// render writes the statements of one operation. CREATE AGGREGATE names its
// arguments as declared, and DROP AGGREGATE and COMMENT ON AGGREGATE find the
// aggregate by the same list, in which the server reads the types alone.
func render(_ renderer.ExtensionContext, value *Operation) ([]string, error) {
	named := quotedName(value.Schema, value.Name) + "(" + argumentList(value.Aggregate.Arguments) + ")"
	drop := "DROP AGGREGATE " + named + ";"
	if value.IfExists {
		drop = "DROP AGGREGATE IF EXISTS " + named + ";"
	}
	create := named + " (\n  " + strings.Join(options(value.Aggregate.Definition), ",\n  ") + "\n);"
	comment := "COMMENT ON AGGREGATE " + named + " IS NULL;"
	if value.Aggregate.Comment != "" {
		comment = "COMMENT ON AGGREGATE " + named + " IS " + literal(value.Aggregate.Comment) + ";"
	}
	var statements []string
	switch value.Action {
	case Drop:
		return []string{drop}, nil
	case SetComment:
		return []string{comment}, nil
	case Replace:
		statements = append(statements, "CREATE OR REPLACE AGGREGATE "+create)
	case Recreate:
		statements = append(statements, drop, "CREATE AGGREGATE "+create)
	default:
		statements = append(statements, "CREATE AGGREGATE "+create)
	}
	if value.Commented {
		statements = append(statements, comment)
	}
	return statements, nil
}

// argumentList is the list between the parentheses, `*` for no argument.
func argumentList(arguments string) string {
	if strings.TrimSpace(arguments) == "" {
		return "*"
	}
	return strings.TrimSpace(arguments)
}

// options are the options of CREATE AGGREGATE a definition states, in the
// order the PostgreSQL manual gives them.
func options(d Definition) []string {
	var written []string
	add := func(name, value string) {
		if value != "" {
			written = append(written, name+" = "+value)
		}
	}
	flag := func(name string, set bool) {
		if set {
			written = append(written, name)
		}
	}
	size := func(name string, bytes int) {
		if bytes != 0 {
			add(name, strconv.Itoa(bytes))
		}
	}
	text := func(name string, value *string) {
		if value != nil {
			add(name, literal(*value))
		}
	}
	add("SFUNC", functionName(d.StateFunc))
	add("STYPE", d.StateType)
	size("SSPACE", d.StateSize)
	add("FINALFUNC", functionName(d.FinalFunc))
	flag("FINALFUNC_EXTRA", d.FinalFuncExtra)
	add("FINALFUNC_MODIFY", d.FinalFuncModify)
	add("COMBINEFUNC", functionName(d.CombineFunc))
	add("SERIALFUNC", functionName(d.SerialFunc))
	add("DESERIALFUNC", functionName(d.DeserialFunc))
	text("INITCOND", d.InitialValue)
	add("MSFUNC", functionName(d.MovingStateFunc))
	add("MINVFUNC", functionName(d.MovingInverseFunc))
	add("MSTYPE", d.MovingStateType)
	size("MSSPACE", d.MovingStateSize)
	add("MFINALFUNC", functionName(d.MovingFinalFunc))
	flag("MFINALFUNC_EXTRA", d.MovingFinalFuncExtra)
	add("MFINALFUNC_MODIFY", d.MovingFinalFuncModify)
	text("MINITCOND", d.MovingInitialValue)
	add("SORTOP", operatorName(d.SortOperator))
	add("PARALLEL", d.Parallel)
	flag("HYPOTHETICAL", d.Hypothetical)
	return written
}

// functionName quotes each part of a function's name the source found.
func functionName(written string) string {
	if strings.TrimSpace(written) == "" {
		return ""
	}
	schema, name := splitName(written)
	return quotedName(schema, name)
}

// operatorName is an operator as SORTOP takes it, in OPERATOR(...) where it
// has a schema.
func operatorName(written string) string {
	if strings.TrimSpace(written) == "" {
		return ""
	}
	schema, name := splitName(written)
	if schema == "" {
		return name
	}
	return "OPERATOR(" + quote(schema) + "." + name + ")"
}

func quotedName(schema, name string) string {
	if schema == "" {
		return quote(name)
	}
	return quote(schema) + "." + quote(name)
}

func quote(name string) string { return `"` + strings.ReplaceAll(name, `"`, `""`) + `"` }

// literal is value as a string constant whatever standard_conforming_strings
// says: with the E prefix where it holds a backslash.
func literal(value string) string {
	quoted := strings.ReplaceAll(value, "'", "''")
	if strings.Contains(value, `\`) {
		return "E'" + strings.ReplaceAll(quoted, `\`, `\\`) + "'"
	}
	return "'" + quoted + "'"
}

// WithReferences returns an independent copy of the declaration with each
// function and type it names replaced by respell's answer for it. An option
// the declaration leaves out stays empty.
func (v *Desired) WithReferences(respell func(string) string) schemaext.Value {
	return v.withReferences(respell)
}

func (v *Desired) withReferences(respell func(string) string) *Desired {
	copied := v.Copy()
	for _, reference := range []*string{
		&copied.StateFunc, &copied.StateType, &copied.FinalFunc, &copied.CombineFunc, &copied.SerialFunc, &copied.DeserialFunc,
		&copied.MovingStateFunc, &copied.MovingInverseFunc, &copied.MovingStateType, &copied.MovingFinalFunc,
	} {
		if *reference != "" {
			*reference = respell(*reference)
		}
	}
	return copied
}

// ComposeDeclaration combines identical aggregate declarations from
// independent sources. A Go struct name does not change the aggregate.
// Different definitions wrap [schemaext.ErrDuplicate]; neither operand is
// mutated.
func (v *Desired) ComposeDeclaration(other schemaext.Value) (schemaext.Value, error) {
	right, ok := other.(*Desired)
	if !ok || v == nil || right == nil {
		return nil, fmt.Errorf("%w: incompatible aggregate declaration", schemaext.ErrInvalidValue)
	}
	compared := right.Copy()
	compared.StructName = v.StructName
	if !v.Equal(compared) {
		return nil, fmt.Errorf("%w: conflicting aggregate definitions", schemaext.ErrDuplicate)
	}
	return v.Copy(), nil
}

// WithSchemaRenamed returns the identity and a copy of the declaration with the
// aggregate, and the functions and types it names, moved from the schema from
// to the schema to; see [schemaext.SchemaRenamer].
func (v *Desired) WithSchemaRenamed(subject objectidentity.ID, from, to string) (objectidentity.ID, schemaext.Value) {
	if v == nil {
		return subject, (*Desired)(nil)
	}
	moved := v.withReferences(func(name string) string {
		if ref, ok := tableref.Parse(name); ok && ref.Qualified && ref.Schema == from {
			return tableref.CanonicalExact(to, ref.Name)
		}
		return name
	})
	schema := subject.Schema.Authored()
	if schema == from {
		schema = to
	}
	return Ref(schema, subject.Name.Source, moved.Arguments), moved
}
