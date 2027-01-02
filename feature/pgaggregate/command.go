package pgaggregate

import (
	"encoding/json"
	"fmt"

	"ptah.run/core/ast"
	"ptah.run/core/objectidentity"
	"ptah.run/core/schemaext"
)

// DropCommandKind identifies an authored DROP AGGREGATE. Unlike an [Operation]
// it has no definition of the aggregate it drops.
const DropCommandKind schemaext.Kind = "ptah.run/pgaggregate/drop-command"

// DropCommand is a DROP AGGREGATE a migration holds.
type DropCommand struct {
	// Schema is empty for the default schema.
	Schema string `json:"schema,omitempty"`
	Name   string `json:"name"`
	// Arguments is the argument list as [Definition.Arguments] has it, empty
	// for (*).
	Arguments string `json:"arguments,omitempty"`
}

// Kind returns the stable command identity.
func (*DropCommand) Kind() schemaext.Kind { return DropCommandKind }

// CloneExtension returns an independent command; a nil receiver remains typed
// nil.
func (v *DropCommand) CloneExtension() ast.ExtensionPayload { return v.Copy() }

// Copy is [DropCommand.CloneExtension] without the interface.
func (v *DropCommand) Copy() *DropCommand {
	if v == nil {
		return nil
	}
	return new(*v)
}

// Subject is the identity of the aggregate the statement names; a nil command
// has the zero identity.
func (v *DropCommand) Subject() objectidentity.ID {
	if v == nil {
		return objectidentity.ID{}
	}
	return Ref(v.Schema, v.Name, v.Arguments)
}

// Effect is the effect of a drop; see [Operation.Effect].
func (*DropCommand) Effect() schemaext.Effect { return (&Operation{Action: Drop}).Effect() }

// SchemaChange reports the logical action for schema-change reports.
func (v *DropCommand) SchemaChange() ast.ExtensionChange {
	return ast.ExtensionChange{Action: ast.ExtensionDrop, Name: Name(v.Subject())}
}

// Validate requires a name.
func (v *DropCommand) Validate() error {
	if v == nil {
		return fmt.Errorf("%w: aggregate command is nil", schemaext.ErrInvalidValue)
	}
	return ValidateRef(v.Subject())
}

func dropCommandCodec() schemaext.Codec {
	shape := schemaext.ObjectShape{Name: "aggregate command", Allowed: []string{"schema", "name", "arguments"}, Required: []string{"name"},
		NonEmpty: []string{"schema", "name", "arguments"}}
	return schemaext.ModelCodec[*DropCommand]{
		Prototype: &DropCommand{}, Representation: schemaext.Operation, Version: 1,
		Definition: json.RawMessage(`{"schema":"omitted for the default schema","name":"the aggregate","arguments":"its argument list, omitted for (*)"}`),
		Shape: func(data json.RawMessage) error {
			_, err := schemaext.DecodeObject(data, shape)
			return err
		},
		Validate: (*DropCommand).Validate, Clone: (*DropCommand).Copy,
	}.Codec()
}
