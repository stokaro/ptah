package pgaggregate

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/internal/routineargs"
	"ptah.run/internal/tableref"
)

// ChangeKind identifies a change of one aggregate.
const ChangeKind schemaext.Kind = "ptah.run/pgaggregate/change"

// Change retains the aggregate the database holds and the one the declaration
// asks for. A nil Before adds the aggregate and a nil After drops it. Recreate
// says that the two differ in something CREATE OR REPLACE AGGREGATE cannot
// change, so the aggregate is dropped and created again, and CommentOnly that
// they differ in nothing but the comment.
type Change struct {
	Before      *Observed `json:"before,omitzero"`
	After       *Desired  `json:"after,omitzero"`
	Recreate    bool      `json:"recreate,omitempty"`
	CommentOnly bool      `json:"comment_only,omitempty"`
}

// Kind returns the owned change identity.
func (*Change) Kind() schemaext.Kind { return ChangeKind }

// CloneChange returns independent operands. A nil receiver remains typed nil.
func (v *Change) CloneChange() schemaext.ChangeValue { return v.Copy() }

// Copy is [Change.CloneChange] without the interface. A nil receiver returns
// nil.
func (v *Change) Copy() *Change {
	if v == nil {
		return nil
	}
	return &Change{Before: v.Before.Copy(), After: v.After.Copy(), Recreate: v.Recreate, CommentOnly: v.CommentOnly}
}

// RemovesState reports whether the change drops an aggregate the declaration
// does not name.
func (v *Change) RemovesState() bool { return v != nil && v.After == nil }

// CreatedRoutine reports the aggregate a change creates, or drops and creates
// again; see [schemaext.RoutineCreator]. A drop, and a change in place, creates
// none: the functions and views that call the aggregate keep calling it.
func (v *Change) CreatedRoutine(subject objectidentity.ID) (schemaext.DefinedRoutine, bool) {
	if v == nil || v.After == nil || v.Before != nil && !v.Recreate {
		return schemaext.DefinedRoutine{}, false
	}
	created := v.After.DefinedRoutine(subject)
	created.Recreated = v.Before != nil
	return created, true
}

// RemovedRoutine reports the aggregate a change drops for good; see
// [schemaext.RoutineRemover].
func (v *Change) RemovedRoutine(subject objectidentity.ID) (schemaext.DefinedRoutine, bool) {
	if !v.RemovesState() || v.Before == nil {
		return schemaext.DefinedRoutine{}, false
	}
	return v.Before.DefinedRoutine(subject), true
}

// ValidateChange requires an operand, valid operands over the same argument
// types, and both of them for a recreation.
func ValidateChange(v *Change) error {
	if v == nil || v.Before == nil && v.After == nil {
		return fmt.Errorf("%w: an aggregate change requires an operand", schemaext.ErrInvalidValue)
	}
	if v.Before != nil {
		if err := ValidateObserved(v.Before); err != nil {
			return err
		}
	}
	if v.After != nil {
		if err := ValidateDesired(v.After); err != nil {
			return err
		}
	}
	if (v.Recreate || v.CommentOnly) && (v.Before == nil || v.After == nil) {
		return fmt.Errorf("%w: only an aggregate on both sides of a change is created again or changes its comment", schemaext.ErrInvalidValue)
	}
	if v.Recreate && v.CommentOnly {
		return fmt.Errorf("%w: an aggregate that changes its comment alone is not created again", schemaext.ErrInvalidValue)
	}
	return nil
}

// sameAggregate reports whether the declaration asks for what the database
// holds, its comment aside.
func sameAggregate(semantics identifier.Semantics, declared *Desired, held *Observed) bool {
	wanted, current := canonical(declared.Definition), canonical(held.Definition)
	if !argumentNamesStand(wanted.Arguments, current.Arguments) || addsArgumentName(wanted.Arguments, current.Arguments) ||
		wanted.Ordered() != current.Ordered() || wanted.Hypothetical != current.Hypothetical {
		return false
	}
	for _, pair := range [][2]string{{wanted.StateType, current.StateType}, {wanted.MovingStateType, current.MovingStateType}} {
		if !sameType(semantics, pair[0], pair[1]) {
			return false
		}
	}
	for _, pair := range [][2]string{
		{wanted.StateFunc, current.StateFunc}, {wanted.FinalFunc, current.FinalFunc}, {wanted.CombineFunc, current.CombineFunc},
		{wanted.SerialFunc, current.SerialFunc}, {wanted.DeserialFunc, current.DeserialFunc}, {wanted.MovingStateFunc, current.MovingStateFunc},
		{wanted.MovingInverseFunc, current.MovingInverseFunc}, {wanted.MovingFinalFunc, current.MovingFinalFunc}, {wanted.SortOperator, current.SortOperator},
	} {
		if !sameName(semantics, pair[0], pair[1]) {
			return false
		}
	}
	// What is left is compared as written: the sizes, the flags, the
	// settings with their defaults taken out, and the initial values.
	return wanted.settings().equal(current.settings())
}

// settings is the definition without the names and the types, which have a
// comparison of their own.
func (d Definition) settings() Definition {
	return Definition{StateSize: d.StateSize, FinalFuncExtra: d.FinalFuncExtra, FinalFuncModify: d.FinalFuncModify, InitialValue: d.InitialValue,
		MovingStateSize: d.MovingStateSize, MovingFinalFuncExtra: d.MovingFinalFuncExtra, MovingFinalFuncModify: d.MovingFinalFuncModify,
		MovingInitialValue: d.MovingInitialValue, Parallel: d.Parallel}
}

// canonical takes out of a definition what states a default: PARALLEL UNSAFE,
// and the FINALFUNC_MODIFY the form of the aggregate has without the option.
func canonical(d Definition) Definition {
	d = d.copied()
	if d.Parallel == Unsafe {
		d.Parallel = ""
	}
	modify := ReadOnly
	if d.Ordered() {
		modify = ReadWrite
	}
	for _, setting := range []*string{&d.FinalFuncModify, &d.MovingFinalFuncModify} {
		if *setting == modify {
			*setting = ""
		}
	}
	return d
}

// needsRecreation reports whether CREATE OR REPLACE AGGREGATE refuses to make
// declared out of held. Measured alike on PostgreSQL 13 and 19 and on
// YugabyteDB 2026.1, it gives an argument a name where it has none and changes
// neither a name an argument has, nor the kind of the aggregate, its number of
// direct arguments or the type of its result.
//
// The result is the state without a final function. With one, only the server
// knows the type the function returns, so a changed final function takes the
// drop: a replacement that keeps the result type would have run in place, and
// one that changes it would have failed.
func needsRecreation(semantics identifier.Semantics, declared *Desired, held *Observed) bool {
	directWanted, _, orderedWanted := declared.splitArguments()
	directHeld, _, orderedHeld := held.splitArguments()
	if orderedWanted != orderedHeld || declared.Hypothetical != held.Hypothetical ||
		len(routineargs.Split(directWanted)) != len(routineargs.Split(directHeld)) || !argumentNamesStand(declared.Arguments, held.Arguments) {
		return true
	}
	if declared.FinalFunc == "" {
		return !sameType(semantics, declared.StateType, held.ResultType)
	}
	return !sameName(semantics, declared.FinalFunc, held.FinalFunc)
}

// argumentNames are the names of the arguments of a list in order, empty for
// an argument without one.
func argumentNames(arguments string) []string {
	list := ParseArguments(arguments)
	var names []string
	for _, argument := range slices.Concat(list.Direct, list.Aggregated) {
		names = append(names, argument.StoredName())
	}
	return names
}

// argumentName is the name the server stores for one an argument is written
// with: without its quotes, or in lower case where it has none.
func argumentName(written string) string {
	if len(written) > 1 && written[0] == '"' && written[len(written)-1] == '"' {
		return strings.ReplaceAll(written[1:len(written)-1], `""`, `"`)
	}
	return strings.ToLower(written)
}

// argumentNamesStand reports whether every name an argument of held has is the
// one declared gives it, or one declared leaves out. A name is part of no call
// of an aggregate, so a declaration without one leaves it to the database.
func argumentNamesStand(declared, held string) bool {
	wanted, current := argumentNames(declared), argumentNames(held)
	for i := range min(len(wanted), len(current)) {
		if current[i] != "" && wanted[i] != "" && wanted[i] != current[i] {
			return false
		}
	}
	return true
}

// addsArgumentName reports whether declared names an argument held leaves
// without a name, which a replacement adds.
func addsArgumentName(declared, held string) bool {
	wanted, current := argumentNames(declared), argumentNames(held)
	for i := range min(len(wanted), len(current)) {
		if current[i] == "" && wanted[i] != "" {
			return true
		}
	}
	return false
}

// takesArgumentName reports whether declared leaves out or changes a name an
// argument of held has, which CREATE OR REPLACE AGGREGATE refuses.
func takesArgumentName(declared, held string) bool {
	wanted, current := argumentNames(declared), argumentNames(held)
	for i := range min(len(wanted), len(current)) {
		if current[i] != "" && wanted[i] != current[i] {
			return true
		}
	}
	return false
}

// withHeldNames is the argument list declared with the name held gives each
// argument that declared leaves without one. A declaration without a name leaves
// it to the database, and a replacement has to state the name the database
// holds.
func withHeldNames(declared, held string) string {
	if !takesArgumentName(declared, held) {
		return declared
	}
	wanted, current := ParseArguments(declared), ParseArguments(held)
	if len(wanted.Direct) != len(current.Direct) || len(wanted.Aggregated) != len(current.Aggregated) {
		return declared
	}
	for _, pair := range [][2][]Argument{{wanted.Direct, current.Direct}, {wanted.Aggregated, current.Aggregated}} {
		for i := range pair[0] {
			if pair[0][i].Name == "" {
				pair[0][i].Name = pair[1][i].Name
			}
		}
	}
	return wanted.String()
}

// sameType reports whether two spellings name one type: `float8` and `double
// precision`, or a type of the connection's default schema with the schema and
// without it.
func sameType(semantics identifier.Semantics, a, b string) bool {
	return typeKey(semantics, a) == typeKey(semantics, b)
}

func typeKey(semantics identifier.Semantics, name string) string {
	key := routineargs.InputTypes(name)
	if semantics.DefaultSchema != "" {
		key = strings.TrimPrefix(key, strings.ToLower(tableref.CanonicalExact("", semantics.DefaultSchema))+".")
	}
	return key
}

// systemSchema holds the functions, types and operators of the server.
const systemSchema = "pg_catalog"

// sameName reports whether two names of a function or an operator find one. A
// name without a schema finds what the search path finds, so it is the same as
// a name in the connection's default schema or in pg_catalog, which the path
// always holds.
func sameName(semantics identifier.Semantics, a, b string) bool {
	schemaA, nameA := splitName(a)
	schemaB, nameB := splitName(b)
	if nameA != nameB {
		return false
	}
	found := func(schema string) bool { return schema == systemSchema || schema == semantics.DefaultSchema }
	return schemaA == schemaB || schemaA == "" && found(schemaB) || schemaB == "" && found(schemaA)
}

// splitName reads the schema and the name of a function or an operator as the
// server finds it: without quotes, and in lower case where it has none. An
// operator may be written as OPERATOR(schema.name).
func splitName(written string) (schema, name string) {
	written = strings.TrimSpace(written)
	if rest, ok := cutPrefixFold(written, "OPERATOR"); ok {
		rest = strings.TrimSpace(rest)
		if strings.HasPrefix(rest, "(") && strings.HasSuffix(rest, ")") {
			written = strings.TrimSpace(rest[1 : len(rest)-1])
		}
	}
	if ref, ok := tableref.Parse(written); ok {
		if ref.Qualified {
			return foldName(written, ref.Schema), foldName(written, ref.Name)
		}
		return "", foldName(written, ref.Name)
	}
	if before, after, qualified := strings.Cut(written, "."); qualified {
		return argumentName(strings.TrimSpace(before)), strings.TrimSpace(after)
	}
	return "", written
}

// foldName is part in lower case, unless written holds it in double quotes.
func foldName(written, part string) string {
	if strings.Contains(written, `"`+strings.ReplaceAll(part, `"`, `""`)+`"`) {
		return part
	}
	return strings.ToLower(part)
}

func cutPrefixFold(text, prefix string) (string, bool) {
	if len(text) < len(prefix) || !strings.EqualFold(text[:len(prefix)], prefix) {
		return text, false
	}
	return text[len(prefix):], true
}

const definitionWire = `"arguments":"the argument list between the parentheses; omitted for *",` +
	`"state_func":"function","state_type":"type","state_size":"bytes","final_func":"function","final_func_extra":"true",` +
	`"final_func_modify":"READ_ONLY, SHAREABLE or READ_WRITE","combine_func":"function","serial_func":"function","deserial_func":"function",` +
	`"initial_value":"text; omitted for NULL","moving_state_func":"function","moving_inverse_func":"function","moving_state_type":"type",` +
	`"moving_state_size":"bytes","moving_final_func":"function","moving_final_func_extra":"true","moving_final_func_modify":"as final_func_modify",` +
	`"moving_initial_value":"text; omitted for NULL","sort_operator":"operator","parallel":"SAFE, RESTRICTED or UNSAFE","hypothetical":"true"`

var (
	definitionKeys = []string{"arguments", "state_func", "state_type", "state_size", "final_func", "final_func_extra", "final_func_modify",
		"combine_func", "serial_func", "deserial_func", "initial_value", "moving_state_func", "moving_inverse_func", "moving_state_type",
		"moving_state_size", "moving_final_func", "moving_final_func_extra", "moving_final_func_modify", "moving_initial_value",
		"sort_operator", "parallel", "hypothetical"}
	nonEmptyKeys = []string{"arguments", "state_size", "final_func", "final_func_extra", "final_func_modify", "combine_func", "serial_func",
		"deserial_func", "moving_state_func", "moving_inverse_func", "moving_state_type", "moving_state_size", "moving_final_func",
		"moving_final_func_extra", "moving_final_func_modify", "sort_operator", "parallel", "hypothetical"}
)

func modelShape(name string, extra ...string) schemaext.ObjectShape {
	return schemaext.ObjectShape{Name: name, Allowed: slices.Concat(definitionKeys, extra),
		Required: []string{"state_func", "state_type"}, NonEmpty: slices.Concat(nonEmptyKeys, extra)}
}

func shapeOf(shape schemaext.ObjectShape) func(json.RawMessage) error {
	return func(data json.RawMessage) error {
		_, err := schemaext.DecodeObject(data, shape)
		return err
	}
}

// Codecs returns the version-one desired and observed aggregate codecs, the
// change codec and the operation codec. A decoder accepts only what the
// encoder writes. Every refusal is a [schemaext.InvalidModelError].
func Codecs() []schemaext.Codec {
	definition := json.RawMessage(`{"$id":"ptah.run/pgaggregate/v1","definition":{` + definitionWire + `},` +
		`"desired":{"comment":"text","struct_name":"the Go struct that declared it"},"observed":{"comment":"text","result_type":"type"}}`)
	return []schemaext.Codec{
		schemaext.ModelCodec[*Desired]{
			Prototype: &Desired{}, Representation: schemaext.Desired, Version: 1, Definition: definition,
			Shape: shapeOf(modelShape("aggregate", "comment", "struct_name")), Validate: ValidateDesired,
		}.Codec(),
		schemaext.ModelCodec[*Observed]{
			Prototype: &Observed{}, Representation: schemaext.Observed, Version: 1, Definition: definition,
			Shape: shapeOf(modelShape("aggregate observation", "comment", "result_type")), Validate: ValidateObserved,
		}.Codec(),
		changeCodec(),
		operationCodec(),
		dropCommandCodec(),
	}
}

// Coverage records what one source knows about aggregates: knowledge for every
// aggregate, with subjects overriding it. A source that can declare them
// records complete knowledge, which makes an aggregate it leaves out one the
// plan drops.
func Coverage(representation schemaext.Representation, knowledge schemaext.Knowledge, subjects []schemaext.SubjectCoverage) (schemaext.Coverage, error) {
	return schemaext.OwnedCoverage(Owner, Codecs()[:2], Kind, representation, knowledge, subjects)
}

func changeCodec() schemaext.Codec {
	shape := schemaext.ObjectShape{Name: "aggregate change", Allowed: []string{"before", "after", "recreate", "comment_only"}, NonEmpty: []string{"recreate", "comment_only"}}
	return schemaext.ModelCodec[*Change]{
		Prototype: &Change{}, Representation: schemaext.Change, Version: 1,
		Definition: json.RawMessage(`{"before":"the observed aggregate; omitted when the change adds it","after":"the declared aggregate; omitted when the change drops it",` +
			`"recreate":"true where the server cannot replace it in place","comment_only":"true where nothing but the comment changes"}`),
		Shape: func(data json.RawMessage) error {
			fields, err := schemaext.DecodeObject(data, shape)
			if err != nil {
				return err
			}
			codecs := Codecs()
			for index, key := range []string{"after", "before"} {
				if raw, found := fields[key]; found {
					if _, err := codecs[index].Decode(raw); err != nil {
						return err
					}
				}
			}
			return nil
		},
		Validate: ValidateChange,
		Clone:    (*Change).Copy,
	}.Codec()
}
