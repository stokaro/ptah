package chcollection

import (
	"encoding/json"
	"slices"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/renderer"
	"ptah.run/core/schemaext"
	"ptah.run/internal/chddl"
)

// ChangeKind identifies a change of one named collection, and OperationKind the
// statement that makes it.
const (
	ChangeKind    schemaext.Kind = "ptah.run/chcollection/change"
	OperationKind schemaext.Kind = "ptah.run/chcollection/operation"
)

// Change retains the collection the server holds and the one the declaration
// asks for. A nil Before creates the collection and a nil After drops it, which
// only the reversal of a creation asks for.
//
// A change of a collection the server holds names its keys, since neither
// operand holds a value to compare again: Set are the keys it writes, with
// their values, and Delete the ones it deletes.
type Change struct {
	Before *Observed `json:"before,omitzero"`
	After  *Desired  `json:"after,omitzero"`
	Set    []string  `json:"set,omitempty"`
	Delete []string  `json:"delete,omitempty"`
	// NotCompared says what the comparison could not compare beside the change,
	// for a note in the plan. Empty says it compared everything.
	NotCompared string `json:"not_compared,omitempty"`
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
	return &Change{Before: v.Before.Copy(), After: v.After.Copy(), Set: slices.Clone(v.Set), Delete: slices.Clone(v.Delete), NotCompared: v.NotCompared}
}

// RemovesState reports a drop.
func (v *Change) RemovesState() bool { return v != nil && v.Before != nil && v.After == nil }

// Effect reports what the change does to what uses the collection.
func (v *Change) Effect() schemaext.Effect {
	switch {
	case v == nil:
		return schemaext.Effect{}
	case v.Before == nil:
		return schemaext.Effect{Impact: schemaext.Additive, Reason: "a new named collection is used by nothing yet"}
	case v.After == nil:
		return schemaext.Effect{Impact: schemaext.Destructive, Reason: "dropping a named collection deletes its values, which Ptah cannot read back, and a table that names it can no longer reach its source"}
	case len(v.Delete) > 0:
		return schemaext.Effect{Impact: schemaext.Destructive, Reason: "deleting a key of a named collection deletes its value, which Ptah cannot read back"}
	default:
		return schemaext.Effect{Impact: schemaext.Behavioral, Reason: "writing a key of a named collection replaces its value for every table and query that names the collection"}
	}
}

// ValidateChange requires an operand, valid ones, and keys to write or delete
// for a collection on both sides and for no other.
func ValidateChange(v *Change) error {
	if v == nil || v.Before == nil && v.After == nil {
		return refused("a named collection change requires an operand")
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
	if err := schemaext.ValidText("the note of a named collection change", v.NotCompared); err != nil {
		return err
	}
	named := len(v.Set)+len(v.Delete) > 0
	if inPlace := v.Before != nil && v.After != nil; inPlace != named {
		return refused("a change of a named collection the server holds names the keys it writes and deletes, and no other change does")
	}
	for _, key := range v.Set {
		if !slices.ContainsFunc(v.After.Items, func(item Item) bool { return item.Key == key }) {
			return refused("a named collection change writes the key %q, which the declaration does not state", key)
		}
	}
	for _, key := range v.Delete {
		if !slices.ContainsFunc(v.Before.Items, func(item Held) bool { return item.Key == key }) {
			return refused("a named collection change deletes the key %q, which the server does not hold", key)
		}
	}
	return nil
}

// Operation creates, alters or drops the collection Name.
type Operation struct {
	Name   string `json:"name"`
	Change Change `json:"change"`
}

// Kind returns the stable operation identity.
func (*Operation) Kind() schemaext.Kind { return OperationKind }

// Subject is the identity of the collection the statement names; a nil
// operation has the zero identity.
func (v *Operation) Subject() objectidentity.ID {
	if v == nil {
		return objectidentity.ID{}
	}
	return Ref(v.Name)
}

// CloneExtension returns an independent operation; a nil receiver remains typed
// nil.
func (v *Operation) CloneExtension() ast.ExtensionPayload { return v.Copy() }

// Copy is [Operation.CloneExtension] without the interface.
func (v *Operation) Copy() *Operation {
	if v == nil {
		return nil
	}
	return &Operation{Name: v.Name, Change: *v.Change.Copy()}
}

// Effect is the change's effect.
func (v *Operation) Effect() schemaext.Effect {
	if v == nil {
		return schemaext.Effect{}
	}
	return v.Change.Effect()
}

// SchemaChange reports the logical action for schema-change reports.
func (v *Operation) SchemaChange() ast.ExtensionChange {
	switch {
	case v.Change.Before == nil:
		return ast.ExtensionChange{Action: ast.ExtensionAdd, Name: v.Name}
	case v.Change.After == nil:
		return ast.ExtensionChange{Action: ast.ExtensionDrop, Name: v.Name}
	default:
		return ast.ExtensionChange{Action: ast.ExtensionModify, Name: v.Name}
	}
}

// Validate requires a name and a valid change.
func (v *Operation) Validate() error {
	if v == nil {
		return refused("named collection operation is nil")
	}
	if err := ValidateRef(v.Subject()); err != nil {
		return err
	}
	return ValidateChange(&v.Change)
}

// Handlers returns the render descriptor of an [Operation].
func Handlers() []renderer.ExtensionHandler {
	return []renderer.ExtensionHandler{renderer.TypedHandler(&Operation{}, ast.StatementExtension, validateRender, render)}
}

func validateRender(ctx renderer.ExtensionContext, value *Operation) error {
	if ctx.Target != platform.ClickHouse {
		return renderer.UnsupportedExtension(ctx.Target, OperationKind, ast.StatementExtension)
	}
	if err := value.Validate(); err != nil {
		return &ptaherr.RenderError{Dialect: ctx.Target, Err: ptaherr.ErrInvalidSchemaDiff, Message: err.Error()}
	}
	return nil
}

// render writes one statement, with a reference to a variable where each value
// stands. ALTER NAMED COLLECTION changes the keys it names and keeps the
// others.
func render(_ renderer.ExtensionContext, value *Operation) ([]string, error) {
	name := quote(value.Name)
	switch change := value.Change; {
	case change.After == nil:
		return []string{"DROP NAMED COLLECTION " + name + ";"}, nil
	case change.Before == nil:
		return []string{"CREATE NAMED COLLECTION " + name + " AS " + FormatItems(value.Name, change.After.Items) + ";"}, nil
	default:
		statement := "ALTER NAMED COLLECTION " + name
		written := slices.DeleteFunc(slices.Clone(change.After.Items), func(item Item) bool { return !slices.Contains(change.Set, item.Key) })
		if len(written) > 0 {
			statement += " SET " + FormatItems(value.Name, written)
		}
		if len(change.Delete) > 0 {
			keys := make([]string, len(change.Delete))
			for i, key := range change.Delete {
				keys[i] = quote(key)
			}
			statement += " DELETE " + strings.Join(keys, ", ")
		}
		return []string{statement + ";"}, nil
	}
}

// FormatItems writes the items of the collection name as its statement takes
// them, each value as the reference to its variable.
func FormatItems(name string, items []Item) string {
	written := make([]string, len(items))
	for i, item := range items {
		written[i] = quote(item.Key) + " = $" + VariableOf(name, item)
		switch {
		case item.Overridable == nil:
		case *item.Overridable:
			written[i] += " OVERRIDABLE"
		default:
			written[i] += " NOT OVERRIDABLE"
		}
	}
	return strings.Join(written, ", ")
}

// reserved are the words of the statement, which a name is quoted to be.
var reserved = map[string]bool{
	"AS": true, "COLLECTION": true, "DELETE": true, "EXISTS": true, "IF": true, "NAMED": true, "NOT": true, "ON": true, "OVERRIDABLE": true, "SET": true,
}

func quote(name string) string { return chddl.Quote(name, reserved) }

// Codecs returns the version-one desired and observed collection codecs, the
// change codec, the operation codec and the command codec. None of them writes a
// value. A decoder accepts only what the encoder writes. Every refusal is a
// [schemaext.InvalidModelError].
func Codecs() []schemaext.Codec {
	definition := json.RawMessage(`{"$id":"ptah.run/chcollection/v1","items":"[{key, variable, overridable}]; the variable holds the value, which is never here",` +
		`"desired":{"struct_name":"the Go struct that declared it"},"observed":{"flagless":"true where the server shows no OVERRIDABLE flag"}}`)
	desired := schemaext.ModelCodec[*Desired]{
		Prototype: &Desired{}, Representation: schemaext.Desired, Version: 1, Definition: definition,
		Shape:    shapeOf(schemaext.ObjectShape{Name: "named collection", Allowed: []string{"items", "struct_name"}, Required: []string{"items"}, NonEmpty: []string{"items", "struct_name"}}),
		Validate: ValidateDesired,
	}.Codec()
	observed := schemaext.ModelCodec[*Observed]{
		Prototype: &Observed{}, Representation: schemaext.Observed, Version: 1, Definition: definition,
		Shape:    shapeOf(schemaext.ObjectShape{Name: "named collection observation", Allowed: []string{"items", "flagless"}, Required: []string{"items"}, NonEmpty: []string{"items", "flagless"}}),
		Validate: ValidateObserved,
	}.Codec()
	change := changeCodec(desired, observed)
	return []schemaext.Codec{desired, observed, change, operationCodec(change), commandCodec()}
}

func shapeOf(shape schemaext.ObjectShape) func(json.RawMessage) error {
	return func(data json.RawMessage) error {
		_, err := schemaext.DecodeObject(data, shape)
		return err
	}
}

// Coverage records what one source knows about named collections: knowledge for
// every collection, with subjects overriding it.
func Coverage(representation schemaext.Representation, knowledge schemaext.Knowledge, subjects []schemaext.SubjectCoverage) (schemaext.Coverage, error) {
	return schemaext.OwnedCoverage(Owner, Codecs()[:2], Kind, representation, knowledge, subjects)
}

func changeCodec(desired, observed schemaext.Codec) schemaext.Codec {
	shape := schemaext.ObjectShape{Name: "named collection change", Allowed: []string{"before", "after", "set", "delete", "not_compared"}, NonEmpty: []string{"set", "delete", "not_compared"}}
	return schemaext.ModelCodec[*Change]{
		Prototype: &Change{}, Representation: schemaext.Change, Version: 1,
		Definition: json.RawMessage(`{"before":"the observed collection; omitted when the change creates it","after":"the declared collection; omitted when the change drops it",` +
			`"set":"the keys written in place","delete":"the keys deleted in place","not_compared":"what the comparison could not compare"}`),
		Shape: func(data json.RawMessage) error {
			fields, err := schemaext.DecodeObject(data, shape)
			if err != nil {
				return err
			}
			for key, codec := range map[string]schemaext.Codec{"before": observed, "after": desired} {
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

func operationCodec(change schemaext.Codec) schemaext.Codec {
	shape := schemaext.ObjectShape{Name: "named collection operation", Allowed: []string{"name", "change"}, Required: []string{"name", "change"}}
	return schemaext.ModelCodec[*Operation]{
		Prototype: &Operation{}, Representation: schemaext.Operation, Version: 1,
		Definition: json.RawMessage(`{"name":"the collection","change":"the change of it"}`),
		Shape: func(data json.RawMessage) error {
			fields, err := schemaext.DecodeObject(data, shape)
			if err != nil {
				return err
			}
			_, err = change.Decode(fields["change"])
			return err
		},
		Validate: (*Operation).Validate,
		Clone:    (*Operation).Copy,
	}.Codec()
}
