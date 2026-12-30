package mssqlstorage

import (
	"encoding/json"
	"fmt"

	"ptah.run/core/schemaext"
)

// ChangeKind identifies a change of one storage object.
const ChangeKind schemaext.Kind = "ptah.run/mssql/storage-change"

// OperationKind identifies the statements that make one change.
const OperationKind schemaext.Kind = "ptah.run/mssql/storage-operation"

const (
	filegroupDefinition = `{"$id":"ptah.run/mssql/filegroup/v1","name":"the filegroup name",` +
		`"files":[{"name":"the logical file name","path":"the absolute path on the server; omitted in a declaration ` +
		`to place the file beside the database's primary data file"}]}`
	functionDefinition = `{"$id":"ptah.run/mssql/partition-function/v1","name":"the function name","input":"the parameter type",` +
		`"range":"LEFT or RIGHT; omitted for LEFT","values":["each boundary value as a SQL literal"]}`
	schemeDefinition = `{"$id":"ptah.run/mssql/partition-scheme/v1","name":"the scheme name","function":"the partition function",` +
		`"filegroups":["one filegroup per partition, or one for every partition"]}`
)

var (
	filegroupShape = schemaext.ObjectShape{Name: "SQL Server filegroup", Allowed: []string{"name", "files"}, Required: []string{"name"}}
	functionShape  = schemaext.ObjectShape{Name: "SQL Server partition function", Allowed: []string{"name", "input", "range", "values"},
		Required: []string{"name", "input"}, NonEmpty: []string{"range"}}
	schemeShape = schemaext.ObjectShape{Name: "SQL Server partition scheme", Allowed: []string{"name", "function", "filegroups"},
		Required: []string{"name", "function", "filegroups"}}
)

func shaped(shape schemaext.ObjectShape) func(json.RawMessage) error {
	return func(data json.RawMessage) error { _, err := schemaext.DecodeObject(data, shape); return err }
}

// modelCodecs are the six desired and observed codecs, in [Kinds] order, the
// desired codec of a kind before its observed one.
func modelCodecs() []schemaext.Codec {
	return []schemaext.Codec{
		schemaext.ModelCodec[*DesiredFilegroup]{Prototype: &DesiredFilegroup{}, Representation: schemaext.Desired, Version: 1,
			Definition: json.RawMessage(filegroupDefinition), Shape: shaped(filegroupShape), Validate: ValidateDesiredFilegroup}.Codec(),
		schemaext.ModelCodec[*ObservedFilegroup]{Prototype: &ObservedFilegroup{}, Representation: schemaext.Observed, Version: 1,
			Definition: json.RawMessage(filegroupDefinition), Shape: shaped(filegroupShape), Validate: ValidateObservedFilegroup}.Codec(),
		schemaext.ModelCodec[*DesiredFunction]{Prototype: &DesiredFunction{}, Representation: schemaext.Desired, Version: 1,
			Definition: json.RawMessage(functionDefinition), Shape: shaped(functionShape), Validate: ValidateDesiredFunction}.Codec(),
		schemaext.ModelCodec[*ObservedFunction]{Prototype: &ObservedFunction{}, Representation: schemaext.Observed, Version: 1,
			Definition: json.RawMessage(functionDefinition), Shape: shaped(functionShape), Validate: ValidateObservedFunction}.Codec(),
		schemaext.ModelCodec[*DesiredScheme]{Prototype: &DesiredScheme{}, Representation: schemaext.Desired, Version: 1,
			Definition: json.RawMessage(schemeDefinition), Shape: shaped(schemeShape), Validate: ValidateDesiredScheme}.Codec(),
		schemaext.ModelCodec[*ObservedScheme]{Prototype: &ObservedScheme{}, Representation: schemaext.Observed, Version: 1,
			Definition: json.RawMessage(schemeDefinition), Shape: shaped(schemeShape), Validate: ValidateObservedScheme}.Codec(),
	}
}

// Codecs returns the version-one desired and observed codecs of every kind,
// the change codec and the operation codec. A decoder accepts only what the
// encoder writes: a key in another letter case, a null, and a required key
// left out are refused. Every refusal is a [schemaext.InvalidModelError].
func Codecs() []schemaext.Codec {
	return append(modelCodecs(), changeCodec(), operationCodec())
}

// Coverage records what one source knows about storage objects: knowledge
// for every object of every kind, with subjects overriding it. A source that
// can declare them records complete knowledge, which makes an object it
// leaves out one the plan drops.
func Coverage(representation schemaext.Representation, knowledge schemaext.Knowledge, subjects []schemaext.SubjectCoverage) (schemaext.Coverage, error) {
	codecs := modelCodecs()
	owned := make([]schemaext.OwnedCodec, 0, len(codecs))
	for _, codec := range codecs {
		owned = append(owned, schemaext.OwnedCodec{Owner: Owner, Codec: codec})
	}
	registry, err := schemaext.NewRegistry(owned...)
	if err != nil {
		return schemaext.Coverage{}, err
	}
	var kinds []schemaext.KindCoverage
	for _, model := range registry.Definitions() {
		if model.Representation == representation {
			kinds = append(kinds, schemaext.KindCoverage{Model: model, Knowledge: schemaext.GlobalKnowledge(knowledge)})
		}
	}
	if len(kinds) == 0 {
		return schemaext.Coverage{}, fmt.Errorf("%w: SQL Server storage coverage requires a schema representation", schemaext.ErrInvalidValue)
	}
	return schemaext.NewCoverage(representation, kinds, subjects)
}

// Change retains the object the database holds and the one the declaration
// asks for, of one kind: exactly one pair of fields is set. A nil Before adds
// the object and a nil After drops it; with both, the object changes.
type Change struct {
	FilegroupBefore *ObservedFilegroup `json:"filegroup_before,omitzero"`
	FilegroupAfter  *DesiredFilegroup  `json:"filegroup_after,omitzero"`
	FunctionBefore  *ObservedFunction  `json:"function_before,omitzero"`
	FunctionAfter   *DesiredFunction   `json:"function_after,omitzero"`
	SchemeBefore    *ObservedScheme    `json:"scheme_before,omitzero"`
	SchemeAfter     *DesiredScheme     `json:"scheme_after,omitzero"`
}

// Kind returns the owned change identity.
func (*Change) Kind() schemaext.Kind { return ChangeKind }

// CloneChange returns independent operands. A nil receiver remains typed nil.
func (v *Change) CloneChange() schemaext.ChangeValue { return v.Copy() }

// Copy is [Change.CloneChange] without the interface: it shares nothing with
// v, and a nil receiver returns nil.
func (v *Change) Copy() *Change {
	if v == nil {
		return nil
	}
	return &Change{
		FilegroupBefore: cloned[*ObservedFilegroup](v.FilegroupBefore), FilegroupAfter: cloned[*DesiredFilegroup](v.FilegroupAfter),
		FunctionBefore: cloned[*ObservedFunction](v.FunctionBefore), FunctionAfter: cloned[*DesiredFunction](v.FunctionAfter),
		SchemeBefore: cloned[*ObservedScheme](v.SchemeBefore), SchemeAfter: cloned[*DesiredScheme](v.SchemeAfter),
	}
}

func cloned[V interface {
	schemaext.Value
	comparable
}](value V) V {
	var zero V
	if value == zero {
		return zero
	}
	clone, _ := value.Clone().(V)
	return clone
}

// ObjectKind is the kind of the one object the change names, empty for a
// change that names none or more than one.
func (v *Change) ObjectKind() schemaext.Kind {
	if v == nil {
		return ""
	}
	var kinds []schemaext.Kind
	if v.FilegroupBefore != nil || v.FilegroupAfter != nil {
		kinds = append(kinds, FilegroupKind)
	}
	if v.FunctionBefore != nil || v.FunctionAfter != nil {
		kinds = append(kinds, FunctionKind)
	}
	if v.SchemeBefore != nil || v.SchemeAfter != nil {
		kinds = append(kinds, SchemeKind)
	}
	if len(kinds) != 1 {
		return ""
	}
	return kinds[0]
}

// Name is the name of the object the change names, as the declaration spells
// it where there is one.
func (v *Change) Name() string {
	switch {
	case v == nil:
		return ""
	case v.FilegroupAfter != nil:
		return v.FilegroupAfter.Name
	case v.FilegroupBefore != nil:
		return v.FilegroupBefore.Name
	case v.FunctionAfter != nil:
		return v.FunctionAfter.Name
	case v.FunctionBefore != nil:
		return v.FunctionBefore.Name
	case v.SchemeAfter != nil:
		return v.SchemeAfter.Name
	case v.SchemeBefore != nil:
		return v.SchemeBefore.Name
	default:
		return ""
	}
}

// ValidateChange requires operands of exactly one kind and valid operands
// that name one object.
func ValidateChange(v *Change) error {
	if v.ObjectKind() == "" {
		return fmt.Errorf("%w: a SQL Server storage change requires operands of exactly one kind", schemaext.ErrInvalidValue)
	}
	var before, after schemaext.Value
	switch v.ObjectKind() {
	case FilegroupKind:
		before, after = optional(v.FilegroupBefore), optional(v.FilegroupAfter)
	case FunctionKind:
		before, after = optional(v.FunctionBefore), optional(v.FunctionAfter)
	default:
		before, after = optional(v.SchemeBefore), optional(v.SchemeAfter)
	}
	for _, operand := range []schemaext.Value{before, after} {
		if operand == nil {
			continue
		}
		if err := validateValue(operand); err != nil {
			return err
		}
	}
	if before != nil && after != nil && loose(nameOf(before)) != loose(nameOf(after)) {
		return fmt.Errorf("%w: SQL Server storage change operands name %q and %q", schemaext.ErrInvalidValue, nameOf(before), nameOf(after))
	}
	return nil
}

// optional is a typed operand as a value, or nil for a nil operand, so a
// typed nil pointer never stands for a present one.
func optional[V interface {
	schemaext.Value
	comparable
}](value V) schemaext.Value {
	var zero V
	if value == zero {
		return nil
	}
	return value
}

func changeCodec() schemaext.Codec {
	shape := schemaext.ObjectShape{Name: "SQL Server storage change",
		Allowed: []string{"filegroup_before", "filegroup_after", "function_before", "function_after", "scheme_before", "scheme_after"}}
	return schemaext.ModelCodec[*Change]{
		Prototype: &Change{}, Representation: schemaext.Change, Version: 1,
		Definition: json.RawMessage(`{"<kind>_before":"the observed object; omitted when the change adds it",` +
			`"<kind>_after":"the declared object; omitted when the change drops it"}`),
		Shape: func(data json.RawMessage) error {
			fields, err := schemaext.DecodeObject(data, shape)
			if err != nil {
				return err
			}
			codecs := modelCodecs()
			for key, codec := range map[string]schemaext.Codec{
				"filegroup_after": codecs[0], "filegroup_before": codecs[1], "function_after": codecs[2],
				"function_before": codecs[3], "scheme_after": codecs[4], "scheme_before": codecs[5],
			} {
				if raw, found := fields[key]; found {
					if _, err := codec.Decode(raw); err != nil {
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

// RemovesState reports a drop of a storage object. Changes to a declared
// filegroup still reconcile its files.
func (v *Change) RemovesState() bool {
	return v != nil && (v.FilegroupBefore != nil && v.FilegroupAfter == nil ||
		v.FunctionBefore != nil && v.FunctionAfter == nil ||
		v.SchemeBefore != nil && v.SchemeAfter == nil)
}
