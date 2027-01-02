package chprofile

import (
	"encoding/json"

	"ptah.run/core/ast"
	"ptah.run/core/objectidentity"
	"ptah.run/core/schemaext"
)

// CommandKind identifies an authored ALTER or DROP SETTINGS PROFILE. Unlike an
// [Operation] it has no state of the profile it changes.
const CommandKind schemaext.Kind = "ptah.run/chprofile/command"

// Command is an ALTER or DROP SETTINGS PROFILE a migration holds.
type Command struct {
	Name string `json:"name"`
	Drop bool   `json:"drop,omitempty"`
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

// Subject is the identity of the profile the statement names; a nil command has
// the zero identity.
func (v *Command) Subject() objectidentity.ID {
	if v == nil {
		return objectidentity.ID{}
	}
	return Ref(v.Name)
}

// Effect is the effect of the change the statement makes; see [Change.Effect].
func (v *Command) Effect() schemaext.Effect {
	switch {
	case v == nil:
		return schemaext.Effect{}
	case v.Drop:
		return (&Change{Before: &Observed{}}).Effect()
	default:
		return (&Change{Before: &Observed{}, After: &Desired{}}).Effect()
	}
}

// SchemaChange reports the logical action for schema-change reports.
func (v *Command) SchemaChange() ast.ExtensionChange {
	if v.Drop {
		return ast.ExtensionChange{Action: ast.ExtensionDrop, Name: v.Name}
	}
	return ast.ExtensionChange{Action: ast.ExtensionModify, Name: v.Name}
}

// Validate requires a name.
func (v *Command) Validate() error {
	if v == nil {
		return refused("settings profile command is nil")
	}
	return ValidateRef(v.Subject())
}

func commandCodec() schemaext.Codec {
	return schemaext.ModelCodec[*Command]{
		Prototype: &Command{}, Representation: schemaext.Operation, Version: 1,
		Definition: json.RawMessage(`{"name":"the profile","drop":"true for DROP, omitted for ALTER"}`),
		Shape: shapeOf(schemaext.ObjectShape{Name: "settings profile command", Allowed: []string{"name", "drop"}, Required: []string{"name"},
			NonEmpty: []string{"name", "drop"}}),
		Validate: (*Command).Validate, Clone: (*Command).Copy,
	}.Codec()
}
