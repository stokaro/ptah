package chcollection

import (
	"encoding/json"
	"slices"

	"ptah.run/core/ast"
	"ptah.run/core/objectidentity"
	"ptah.run/core/schemaext"
)

// CommandKind identifies an authored ALTER or DROP NAMED COLLECTION. Unlike an
// [Operation] it has no state of the collection it changes.
const CommandKind schemaext.Kind = "ptah.run/chcollection/command"

// Command is an ALTER or DROP NAMED COLLECTION a migration holds. It names the
// keys and never a value. With neither Set nor Delete it drops the collection.
type Command struct {
	Name string `json:"name"`
	// Set are the keys the statement writes, and Delete the ones it deletes.
	Set    []string `json:"set,omitempty"`
	Delete []string `json:"delete,omitempty"`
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
	return &Command{Name: v.Name, Set: slices.Clone(v.Set), Delete: slices.Clone(v.Delete)}
}

// Subject is the identity of the collection the statement names; a nil command
// has the zero identity.
func (v *Command) Subject() objectidentity.ID {
	if v == nil {
		return objectidentity.ID{}
	}
	return Ref(v.Name)
}

func (v *Command) drops() bool { return len(v.Set)+len(v.Delete) == 0 }

// Effect is the effect of the change the statement makes; see [Change.Effect].
func (v *Command) Effect() schemaext.Effect {
	switch {
	case v == nil:
		return schemaext.Effect{}
	case v.drops():
		return (&Change{Before: &Observed{}}).Effect()
	default:
		return (&Change{Before: &Observed{}, After: &Desired{}, Delete: v.Delete}).Effect()
	}
}

// SchemaChange reports the logical action for schema-change reports.
func (v *Command) SchemaChange() ast.ExtensionChange {
	if v.drops() {
		return ast.ExtensionChange{Action: ast.ExtensionDrop, Name: v.Name}
	}
	return ast.ExtensionChange{Action: ast.ExtensionModify, Name: v.Name}
}

// Validate requires a name, and no key twice.
func (v *Command) Validate() error {
	if v == nil {
		return refused("named collection command is nil")
	}
	if err := ValidateRef(v.Subject()); err != nil || v.drops() {
		return err
	}
	return validateKeys(slices.Concat(v.Set, v.Delete))
}

func commandCodec() schemaext.Codec {
	return schemaext.ModelCodec[*Command]{
		Prototype: &Command{}, Representation: schemaext.Operation, Version: 1,
		Definition: json.RawMessage(`{"name":"the collection","set":"the keys ALTER writes","delete":"the keys ALTER deletes; a command with no key drops the collection"}`),
		Shape: shapeOf(schemaext.ObjectShape{Name: "named collection command", Allowed: []string{"name", "set", "delete"}, Required: []string{"name"},
			NonEmpty: []string{"name", "set", "delete"}}),
		Validate: (*Command).Validate, Clone: (*Command).Copy,
	}.Codec()
}
