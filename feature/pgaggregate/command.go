package pgaggregate

import (
	"encoding/json"
	"fmt"

	"ptah.run/core/ast"
	"ptah.run/core/objectidentity"
	"ptah.run/core/schemaext"
)

// CommandKind identifies an authored DROP AGGREGATE, or a COMMENT ON AGGREGATE of
// an aggregate the document does not create. Unlike an [Operation] it has no
// definition of the aggregate.
const CommandKind schemaext.Kind = "ptah.run/pgaggregate/command"

// Command is a DROP AGGREGATE or a COMMENT ON AGGREGATE a migration holds.
type Command struct {
	// Schema is empty for the default schema.
	Schema string `json:"schema,omitempty"`
	Name   string `json:"name"`
	// Arguments is the argument list as [Definition.Arguments] has it, empty
	// for (*).
	Arguments string `json:"arguments,omitempty"`
	Drop      bool   `json:"drop,omitempty"`
}

// Kind returns the stable command identity.
func (*Command) Kind() schemaext.Kind { return CommandKind }

// CloneExtension returns an independent command; a nil receiver remains typed
// nil.
func (v *Command) CloneExtension() ast.ExtensionPayload { return v.Copy() }

// Copy is [Command.CloneExtension] without the interface.
func (v *Command) Copy() *Command {
	if v == nil {
		return nil
	}
	return new(*v)
}

// Subject is the identity of the aggregate the statement names; a nil command
// has the zero identity.
func (v *Command) Subject() objectidentity.ID {
	if v == nil {
		return objectidentity.ID{}
	}
	return Ref(v.Schema, v.Name, v.Arguments)
}

// Effect is the effect of the statement; see [Operation.Effect].
func (v *Command) Effect() schemaext.Effect {
	if v != nil && v.Drop {
		return (&Operation{Action: Drop}).Effect()
	}
	return (&Operation{Action: SetComment}).Effect()
}

// SchemaChange reports the logical action for schema-change reports.
func (v *Command) SchemaChange() ast.ExtensionChange {
	change := ast.ExtensionChange{Action: ast.ExtensionModify, Name: Name(v.Subject())}
	if v.Drop {
		change.Action = ast.ExtensionDrop
	}
	return change
}

// Validate requires a name.
func (v *Command) Validate() error {
	if v == nil {
		return fmt.Errorf("%w: aggregate command is nil", schemaext.ErrInvalidValue)
	}
	return ValidateRef(v.Subject())
}

func commandCodec() schemaext.Codec {
	shape := schemaext.ObjectShape{Name: "aggregate command", Allowed: []string{"schema", "name", "arguments", "drop"}, Required: []string{"name"},
		NonEmpty: []string{"schema", "name", "arguments", "drop"}}
	return schemaext.ModelCodec[*Command]{
		Prototype: &Command{}, Representation: schemaext.Operation, Version: 1,
		Definition: json.RawMessage(`{"schema":"omitted for the default schema","name":"the aggregate","arguments":"its argument list, omitted for (*)","drop":"true for DROP, omitted for COMMENT ON"}`),
		Shape: func(data json.RawMessage) error {
			_, err := schemaext.DecodeObject(data, shape)
			return err
		},
		Validate: (*Command).Validate, Clone: (*Command).Copy,
	}.Codec()
}
