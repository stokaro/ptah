// Package pgaggregatesource reads and writes PostgreSQL aggregates in the four
// schema sources: the CREATE AGGREGATE and COMMENT ON AGGREGATE statements of
// a SQL document, the `aggregate` block of an HCL document, the
// `ptah:schema:aggregate` annotation and the `aggregates` section of a YAML
// document. One table of options names each option in every format, so a format
// cannot come to state less than another.
package pgaggregatesource

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	"ptah.run/core/schemaext"
	"ptah.run/feature/pgaggregate"
)

// value is the kind of value an option takes.
type value string

const (
	functionValue value = "function"
	typeValue     value = "type"
	numberValue   value = "number"
	flagValue     value = "flag"
	wordValue     value = "word"
	textValue     value = "text"
)

// option is one option of an aggregate: its name in HCL, YAML and a Go
// annotation, its names in CREATE AGGREGATE, upper case and the current one
// first, and where a declaration holds it.
type option struct {
	name        string
	sql         []string
	value       value
	description string
	text        func(*pgaggregate.Definition) *string
	pointer     func(*pgaggregate.Definition) **string
	number      func(*pgaggregate.Definition) *int
	flag        func(*pgaggregate.Definition) *bool
}

// options are the options in the order the PostgreSQL manual gives them.
var options = []option{
	{name: "state_func", sql: []string{"SFUNC", "SFUNC1"}, value: functionValue, description: "State transition function.",
		text: func(d *pgaggregate.Definition) *string { return &d.StateFunc }},
	{name: "state_type", sql: []string{"STYPE", "STYPE1"}, value: typeValue, description: "Type of the state.",
		text: func(d *pgaggregate.Definition) *string { return &d.StateType }},
	{name: "state_size", sql: []string{"SSPACE"}, value: numberValue, description: "Approximate size of the state in bytes.",
		number: func(d *pgaggregate.Definition) *int { return &d.StateSize }},
	{name: "final_func", sql: []string{"FINALFUNC"}, value: functionValue, description: "Function that computes the result from the state.",
		text: func(d *pgaggregate.Definition) *string { return &d.FinalFunc }},
	{name: "final_func_extra", sql: []string{"FINALFUNC_EXTRA"}, value: flagValue, description: "Passes the final function the arguments as NULLs.",
		flag: func(d *pgaggregate.Definition) *bool { return &d.FinalFuncExtra }},
	{name: "final_func_modify", sql: []string{"FINALFUNC_MODIFY"}, value: wordValue, description: "What the final function does to the state: READ_ONLY, SHAREABLE or READ_WRITE.",
		text: func(d *pgaggregate.Definition) *string { return &d.FinalFuncModify }},
	{name: "combine_func", sql: []string{"COMBINEFUNC"}, value: functionValue, description: "Function that joins two states.",
		text: func(d *pgaggregate.Definition) *string { return &d.CombineFunc }},
	{name: "serial_func", sql: []string{"SERIALFUNC"}, value: functionValue, description: "Function that writes a state of the type internal as bytea.",
		text: func(d *pgaggregate.Definition) *string { return &d.SerialFunc }},
	{name: "deserial_func", sql: []string{"DESERIALFUNC"}, value: functionValue, description: "Function that reads a state back from bytea.",
		text: func(d *pgaggregate.Definition) *string { return &d.DeserialFunc }},
	{name: "initial_value", sql: []string{"INITCOND", "INITCOND1"}, value: textValue, description: "Text of the first state; omitted for NULL.",
		pointer: func(d *pgaggregate.Definition) **string { return &d.InitialValue }},
	{name: "moving_state_func", sql: []string{"MSFUNC"}, value: functionValue, description: "State transition function of the moving-aggregate mode.",
		text: func(d *pgaggregate.Definition) *string { return &d.MovingStateFunc }},
	{name: "moving_inverse_func", sql: []string{"MINVFUNC"}, value: functionValue, description: "Function that takes a row out of the moving state.",
		text: func(d *pgaggregate.Definition) *string { return &d.MovingInverseFunc }},
	{name: "moving_state_type", sql: []string{"MSTYPE"}, value: typeValue, description: "Type of the moving state.",
		text: func(d *pgaggregate.Definition) *string { return &d.MovingStateType }},
	{name: "moving_state_size", sql: []string{"MSSPACE"}, value: numberValue, description: "Approximate size of the moving state in bytes.",
		number: func(d *pgaggregate.Definition) *int { return &d.MovingStateSize }},
	{name: "moving_final_func", sql: []string{"MFINALFUNC"}, value: functionValue, description: "Final function of the moving-aggregate mode.",
		text: func(d *pgaggregate.Definition) *string { return &d.MovingFinalFunc }},
	{name: "moving_final_func_extra", sql: []string{"MFINALFUNC_EXTRA"}, value: flagValue, description: "Passes the moving final function the arguments as NULLs.",
		flag: func(d *pgaggregate.Definition) *bool { return &d.MovingFinalFuncExtra }},
	{name: "moving_final_func_modify", sql: []string{"MFINALFUNC_MODIFY"}, value: wordValue, description: "What the moving final function does to the state: READ_ONLY, SHAREABLE or READ_WRITE.",
		text: func(d *pgaggregate.Definition) *string { return &d.MovingFinalFuncModify }},
	{name: "moving_initial_value", sql: []string{"MINITCOND"}, value: textValue, description: "Text of the first moving state; omitted for NULL.",
		pointer: func(d *pgaggregate.Definition) **string { return &d.MovingInitialValue }},
	{name: "sort_operator", sql: []string{"SORTOP"}, value: textValue, description: "Operator whose first row in its order the aggregate returns, such as `>`.",
		text: func(d *pgaggregate.Definition) *string { return &d.SortOperator }},
	{name: "parallel", sql: []string{"PARALLEL"}, value: wordValue, description: "Parallel safety: SAFE, RESTRICTED or UNSAFE, the default.",
		text: func(d *pgaggregate.Definition) *string { return &d.Parallel }},
	{name: "hypothetical", sql: []string{"HYPOTHETICAL"}, value: flagValue, description: "Makes an ordered-set aggregate a hypothetical-set one.",
		flag: func(d *pgaggregate.Definition) *bool { return &d.Hypothetical }},
}

// set gives the option the value written as text. An empty value is refused
// but for a text, whose empty string is a value.
func (o option) set(definition *pgaggregate.Definition, text string) error {
	if o.value != textValue && strings.TrimSpace(text) == "" {
		return fmt.Errorf("%w: aggregate option %s needs a value", schemaext.ErrInvalidValue, o.name)
	}
	switch {
	case o.pointer != nil:
		*o.pointer(definition) = &text
	case o.number != nil:
		number, err := strconv.Atoi(strings.TrimSpace(text))
		if err != nil {
			return fmt.Errorf("%w: aggregate option %s is a number of bytes, not %q", schemaext.ErrInvalidValue, o.name, text)
		}
		*o.number(definition) = number
	case o.flag != nil:
		written, err := strconv.ParseBool(strings.ToLower(strings.TrimSpace(text)))
		if err != nil {
			return fmt.Errorf("%w: aggregate option %s is true or false, not %q", schemaext.ErrInvalidValue, o.name, text)
		}
		*o.flag(definition) = written
	case o.value == wordValue:
		*o.text(definition) = strings.ToUpper(strings.TrimSpace(text))
	default:
		*o.text(definition) = strings.TrimSpace(text)
	}
	return nil
}

// written is the option's value as text, and false where the definition does
// not state it.
func (o option) written(definition *pgaggregate.Definition) (string, bool) {
	switch {
	case o.pointer != nil:
		if text := *o.pointer(definition); text != nil {
			return *text, true
		}
		return "", false
	case o.number != nil:
		return strconv.Itoa(*o.number(definition)), *o.number(definition) != 0
	case o.flag != nil:
		return "true", *o.flag(definition)
	default:
		return *o.text(definition), *o.text(definition) != ""
	}
}

// declare builds the object of one declaration from its options, each present
// where the source writes it.
func declare(schema, name, arguments, comment, structName string, written map[string]string, targets []string) (schemaext.Object, error) {
	declared := &pgaggregate.Desired{Comment: comment, StructName: structName}
	declared.Arguments = normalizedArguments(arguments)
	for _, option := range options {
		text, present := written[option.name]
		if !present {
			continue
		}
		if err := option.set(&declared.Definition, text); err != nil {
			return schemaext.Object{}, err
		}
	}
	if len(targets) == 0 {
		targets = pgaggregate.Targets()
	}
	object, err := pgaggregate.DeclaredObject(schema, name, declared, targets)
	if err != nil {
		return schemaext.Object{}, err
	}
	// A list a SQL document writes with the mode IN says what an HCL document
	// says without it.
	declared.Arguments = pgaggregate.ParseArguments(declared.Arguments).String()
	object.Value = declared
	return object, nil
}

// normalizedArguments is an argument list without the `*` of an aggregate over
// no argument, which the model writes as an empty list.
func normalizedArguments(arguments string) string {
	if arguments = strings.TrimSpace(arguments); arguments == "*" {
		return ""
	}
	return arguments
}

// complete is the claim of a source that can declare every aggregate.
func complete() (schemaext.Coverage, error) {
	return pgaggregate.Coverage(schemaext.Desired, schemaext.Knowledge{State: schemaext.Complete}, nil)
}

// ownTargets reports whether the scope of an object is every target with
// aggregates, which a source that names none gives it.
func ownTargets(targets []string) bool {
	own := pgaggregate.Targets()
	return len(targets) == 0 || len(targets) == len(own) && !slices.ContainsFunc(own, func(target string) bool { return !slices.Contains(targets, target) })
}
