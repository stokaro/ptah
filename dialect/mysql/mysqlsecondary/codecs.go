package mysqlsecondary

import (
	_ "embed" // Embed the definition that identifies the wire formats.
	"encoding/json"
	"fmt"
	"slices"

	"ptah.run/core/schemaext"
)

//go:embed codecs.json
var wireDefinition []byte

// WireDefinition returns an independent description of the wire models of
// both facets, in both representations.
func WireDefinition() json.RawMessage { return slices.Clone(wireDefinition) }

// Codecs returns the version-one desired and observed codecs of the secondary
// engine and of the column exclusion. A decoder accepts only the spelling the
// encoder writes. Every refusal is a [schemaext.InvalidModelError] wrapping
// [schemaext.ErrInvalidValue].
func Codecs() []schemaext.Codec {
	return []schemaext.Codec{
		schemaext.ModelCodec[*DesiredEngine]{
			Prototype: &DesiredEngine{}, Representation: schemaext.Desired, Version: 1, Definition: WireDefinition(),
			Shape: shape("MySQL secondary engine", "engine"), Validate: ValidateDesiredEngine,
		}.Codec(),
		schemaext.ModelCodec[*ObservedEngine]{
			Prototype: &ObservedEngine{}, Representation: schemaext.Observed, Version: 1, Definition: WireDefinition(),
			Shape: shape("MySQL secondary engine observation", "engine"), Validate: ValidateObservedEngine,
		}.Codec(),
		schemaext.ModelCodec[*DesiredColumn]{
			Prototype: &DesiredColumn{}, Representation: schemaext.Desired, Version: 1, Definition: WireDefinition(),
			Shape: shape("MySQL secondary column", "excluded"), Validate: ValidateDesiredColumn,
		}.Codec(),
		schemaext.ModelCodec[*ObservedColumn]{
			Prototype: &ObservedColumn{}, Representation: schemaext.Observed, Version: 1, Definition: WireDefinition(),
			Shape: shape("MySQL secondary column observation", "excluded"), Validate: ValidateObservedColumn,
		}.Codec(),
	}
}

var coverageSource = schemaext.OwnedCoverageSource(Owner, Codecs)

// Coverage is the complete claim about both facets in one representation: a
// source that can spell both clauses, or a read of a MySQL server, which
// reports both. A table or a column it holds no facet for states nothing,
// which the comparison never reads as a request to remove what the other side
// has.
func Coverage(representation schemaext.Representation) (schemaext.Coverage, error) {
	complete := schemaext.Knowledge{State: schemaext.Complete}
	engine, err := coverageSource(EngineKind, representation, complete, nil)
	if err != nil {
		return schemaext.Coverage{}, err
	}
	column, err := coverageSource(ColumnKind, representation, complete, nil)
	if err != nil {
		return schemaext.Coverage{}, err
	}
	return engine.Combine(column)
}

// shape is the strict shape of an object with one required key.
func shape(name, key string) func(json.RawMessage) error {
	object := schemaext.ObjectShape{Name: name, Allowed: []string{key}, Required: []string{key}}
	return func(data json.RawMessage) error {
		_, err := schemaext.DecodeObject(data, object)
		return err
	}
}

// EngineChangeKind identifies a change of a surviving table's secondary
// engine.
const EngineChangeKind schemaext.Kind = "ptah.run/mysql/secondary-engine-change"

// EngineChange retains the secondary engine a table names and the one a
// declaration states. Empty is no secondary engine; the sides differ.
type EngineChange struct {
	Before string `json:"before"`
	After  string `json:"after"`
}

// Kind returns the owned change identity.
func (*EngineChange) Kind() schemaext.Kind { return EngineChangeKind }

// CloneChange returns an independent change. A nil receiver remains typed
// nil.
func (v *EngineChange) CloneChange() schemaext.ChangeValue { return cloneOf(v) }

// ValidateEngineChange requires two different engine names, each one a
// statement can write.
func ValidateEngineChange(v *EngineChange) error {
	if v == nil || v.Before == v.After {
		return fmt.Errorf("%w: a MySQL secondary engine change requires two different engines", schemaext.ErrInvalidValue)
	}
	if err := validEngine(schemaext.Observed, v.Before); err != nil {
		return err
	}
	return validEngine(schemaext.Desired, v.After)
}

// EngineChangeCodec returns the secondary engine change codec.
func EngineChangeCodec() schemaext.Codec {
	object := schemaext.ObjectShape{Name: "MySQL secondary engine change", Allowed: []string{"before", "after"}, Required: []string{"before", "after"}}
	return schemaext.ModelCodec[*EngineChange]{
		Prototype: &EngineChange{}, Representation: schemaext.Change, Version: 1,
		Definition: json.RawMessage(`{"before":"the secondary engine the table names, empty for none","after":"the declared one, empty for none"}`),
		Shape: func(data json.RawMessage) error {
			_, err := schemaext.DecodeObject(data, object)
			return err
		},
		Validate: ValidateEngineChange,
		Clone:    cloneOf[EngineChange],
	}.Codec()
}
