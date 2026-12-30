// Package pgobjects owns PostgreSQL declarations at database scope
// and their schema-local dependencies.
package pgobjects

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/objectidentity"
	"ptah.run/core/schemaext"
	"ptah.run/internal/pgtypename"
)

const (
	Owner                        = "ptah.run/pgobjects"
	Kind          schemaext.Kind = Owner + "/database-object"
	ChangeKind    schemaext.Kind = Owner + "/database-change"
	OperationKind schemaext.Kind = Owner + "/database-operation"

	Trigger   = "event_trigger"
	Server    = "server"
	Mapping   = "user_mapping"
	Foreign   = "foreign_table"
	Collation = "collation"
	Cast      = "cast"
)

// Definition holds typed names, never a statement. Options use name=value.
// A mapping can record that a secret exists but never contains its value.
type Definition struct {
	Class    string   `json:"class"`
	Schema   string   `json:"schema,omitempty"`
	Name     string   `json:"name"`
	Server   string   `json:"server,omitempty"`
	Wrapper  string   `json:"wrapper,omitempty"`
	Options  []string `json:"options,omitempty"`
	Columns  []Column `json:"columns,omitempty"`
	Event    string   `json:"event,omitempty"`
	Tags     []string `json:"tags,omitempty"`
	Function string   `json:"function,omitempty"`
	Mode     string   `json:"mode,omitempty"`
	Target   string   `json:"target,omitempty"`
	Method   string   `json:"method,omitempty"`
	Secret   bool     `json:"secret,omitempty"`
}

// Column declares a column visible through a foreign table.
type Column struct {
	Name     string `json:"name"`
	Type     string `json:"type"`
	Required bool   `json:"required,omitempty"`
}

func (*Definition) Kind() schemaext.Kind { return Kind }

func (d *Definition) Copy() *Definition {
	if d == nil {
		return nil
	}
	cp := *d
	cp.Options = slices.Clone(d.Options)
	cp.Columns = slices.Clone(d.Columns)
	cp.Tags = slices.Clone(d.Tags)
	return &cp
}
func (d *Definition) Clone() schemaext.Value { return d.Copy() }
func (d *Definition) Equal(other schemaext.Value) bool {
	o, ok := other.(*Definition)
	if !ok || d == nil || o == nil {
		return ok && d == nil && o == nil
	}
	return d.Class == o.Class && d.Schema == o.Schema && d.Name == o.Name &&
		d.Server == o.Server && d.Wrapper == o.Wrapper && d.Event == o.Event &&
		d.Function == o.Function && d.Mode == o.Mode && d.Target == o.Target &&
		d.Method == o.Method && d.Secret == o.Secret && slices.Equal(d.Columns, o.Columns) &&
		slices.Equal(d.Options, o.Options) && slices.Equal(d.Tags, o.Tags)
}

func (d *Definition) Ref() objectidentity.ID {
	name := d.Class + " " + quote(d.Name)
	switch d.Class {
	case Mapping:
		name += " ON " + quote(d.Server)
	case Cast:
		name += " AS " + quote(d.Target)
	case Foreign, Collation:
		name = d.Class + " " + qualified(d.Schema, d.Name)
	}
	return objectidentity.ID{Kind: objectidentity.Kind(Kind), Name: objectidentity.Part{Source: name, Normalized: name}}
}

func (d *Definition) Object() (schemaext.Object, error) {
	if d == nil {
		return schemaext.Object{}, fmt.Errorf("%w: nil database object", schemaext.ErrInvalidValue)
	}
	d.normalize()
	if err := d.Validate(); err != nil {
		return schemaext.Object{}, err
	}
	return schemaext.Object{Ref: d.Ref(), Value: d.Copy()}, nil
}

func canonicalType(name string) string {
	if !pgtypename.BuiltIn(name) {
		return name
	}
	return pgtypename.Format(name)
}

func castType(name string) string {
	if !pgtypename.BuiltIn(name) {
		return name
	}
	return pgtypename.WithoutModifier(name)
}

func (d *Definition) normalize() {
	switch d.Class {
	case Cast:
		d.Name = castType(d.Name)
		d.Target = castType(d.Target)
	case Foreign:
		for i, col := range d.Columns {
			d.Columns[i].Type = canonicalType(col.Type)
		}
	}
	slices.Sort(d.Tags)
	if d.Function != "" {
		d.Function = function(d.Function)
	}
	if d.Event != "" {
		d.Event = strings.ToLower(d.Event)
	}
	if d.Class == Collation {
		hasProvider := false
		d.Options = slices.DeleteFunc(d.Options, func(v string) bool {
			if strings.HasPrefix(v, "provider=") {
				hasProvider = true
			}
			return v == "deterministic=true"
		})
		if !hasProvider {
			d.Options = append(d.Options, "provider=libc")
		}
	}
	slices.Sort(d.Options)
}

func (d *Definition) Validate() error {
	if d == nil || d.Name == "" {
		return fmt.Errorf("%w: database object requires a name", schemaext.ErrInvalidValue)
	}
	for _, value := range []string{d.Name, d.Schema, d.Server, d.Wrapper, d.Function, d.Target} {
		if value != "" {
			if err := schemaext.ValidText("database object name", value); err != nil {
				return err
			}
		}
	}
	_, err := d.statement()
	return err
}

type Change struct {
	Before *Definition `json:"before,omitempty"`
	After  *Definition `json:"after,omitempty"`
}

func (*Change) Kind() schemaext.Kind                 { return ChangeKind }
func (c *Change) CloneChange() schemaext.ChangeValue { return c.Copy() }
func (c *Change) Copy() *Change {
	if c == nil {
		return nil
	}
	return &Change{Before: c.Before.Copy(), After: c.After.Copy()}
}
func (c *Change) Validate() error {
	if c == nil || c.Before == nil && c.After == nil {
		return fmt.Errorf("%w: empty database object change", schemaext.ErrInvalidValue)
	}
	if c.Before != nil {
		if err := c.Before.Validate(); err != nil {
			return err
		}
	}
	if c.After != nil {
		if err := c.After.Validate(); err != nil {
			return err
		}
		if c.Before != nil && c.Before.Ref() != c.After.Ref() {
			return fmt.Errorf("%w: database object identity changed", schemaext.ErrInvalidValue)
		}
	}
	return nil
}
func (c *Change) Effect() schemaext.Effect {
	if c.Before == nil {
		return schemaext.Effect{Impact: schemaext.Additive, Reason: "creates a PostgreSQL database object"}
	}
	if c.After == nil {
		return schemaext.Effect{Impact: schemaext.Destructive, Reason: "removes a PostgreSQL database object"}
	}
	return schemaext.Effect{Impact: schemaext.Behavioral, Reason: "replaces a PostgreSQL database object"}
}

type Operation struct {
	Object   *Definition `json:"object"`
	Previous *Definition `json:"previous,omitempty"`
	Drop     bool        `json:"drop"`
}

func (*Operation) Kind() schemaext.Kind { return OperationKind }
func (o *Operation) Copy() *Operation {
	if o == nil {
		return nil
	}
	return &Operation{Object: o.Object.Copy(), Previous: o.Previous.Copy(), Drop: o.Drop}
}
func (o *Operation) CloneExtension() ast.ExtensionPayload { return o.Copy() }
func (o *Operation) Subject() objectidentity.ID           { return o.Object.Ref() }
func (o *Operation) Validate() error {
	if o == nil {
		return fmt.Errorf("%w: nil database operation", schemaext.ErrInvalidValue)
	}
	if err := o.Object.Validate(); err != nil {
		return err
	}
	if o.Previous != nil {
		_, err := o.alterServer()
		return err
	}
	return nil
}
func (o *Operation) Effect() schemaext.Effect {
	if o.Drop {
		return (&Change{Before: o.Object}).Effect()
	}
	return (&Change{Before: o.Previous, After: o.Object}).Effect()
}
func (o *Operation) SchemaChange() ast.ExtensionChange {
	act := ast.ExtensionAdd
	if o.Previous != nil {
		act = ast.ExtensionModify
	}
	if o.Drop {
		act = ast.ExtensionDrop
	}
	return ast.ExtensionChange{Action: act, Name: o.Subject().Name.Source}
}

const modelSchema = `{"type":"object","required":["class","name"],"additionalProperties":false,"properties":{
 "class":{"enum":["event_trigger","server","user_mapping","foreign_table","collation","cast"]},
 "name":{"type":"string","minLength":1},"schema":{"type":"string"},"server":{"type":"string"},"wrapper":{"type":"string"},
 "event":{"type":"string"},"tags":{"type":"array","items":{"type":"string"}},"function":{"type":"string"},
 "mode":{"type":"string"},"method":{"type":"string"},"target":{"type":"string"},"secret":{"type":"boolean"},
 "options":{"type":"array","items":{"type":"string"}},
 "columns":{"type":"array","items":{"type":"object","required":["name","type"],"additionalProperties":false,"properties":{"name":{"type":"string"},"type":{"type":"string"},"required":{"type":"boolean"}}}}
}}`

func shape(data json.RawMessage) error {
	fields, err := schemaext.DecodeObject(data, schemaext.ObjectShape{Name: "PostgreSQL database object",
		Allowed:  []string{"class", "name", "schema", "server", "wrapper", "event", "tags", "function", "mode", "method", "target", "secret", "options", "columns"},
		Required: []string{"class", "name"}})
	if err != nil {
		return err
	}
	if raw, ok := fields["columns"]; ok {
		var columns []json.RawMessage
		if err = json.Unmarshal(raw, &columns); err != nil {
			return err
		}
		for _, col := range columns {
			if _, err = schemaext.DecodeObject(col, schemaext.ObjectShape{Name: "foreign column", Allowed: []string{"name", "type", "required"}, Required: []string{"name", "type"}}); err != nil {
				return err
			}
		}
	}
	return nil
}

func nestedShape(representation schemaext.Representation) func(json.RawMessage) error {
	return func(raw json.RawMessage) error {
		form := schemaext.ObjectShape{Name: "database change", Allowed: []string{"before", "after"}}
		if representation == schemaext.Operation {
			form = schemaext.ObjectShape{Name: "database operation", Allowed: []string{"object", "drop", "previous"}, Required: []string{"object", "drop"}}
		}
		fields, err := schemaext.DecodeObject(raw, form)
		if err != nil {
			return err
		}
		for name, field := range fields {
			if name != "drop" {
				if err = shape(field); err != nil {
					return err
				}
			}
		}
		return nil
	}
}

func models() []schemaext.Codec {
	var codecs []schemaext.Codec
	for _, rep := range []schemaext.Representation{schemaext.Desired, schemaext.Observed} {
		codecs = append(codecs, schemaext.ModelCodec[*Definition]{Prototype: &Definition{}, Representation: rep, Version: 1,
			Definition: json.RawMessage(modelSchema), Shape: shape, Validate: (*Definition).Validate, Clone: (*Definition).Copy}.Codec())
	}
	return codecs
}
func Codecs() []schemaext.Codec {
	return append(models(),
		schemaext.ModelCodec[*Change]{Prototype: &Change{}, Representation: schemaext.Change, Version: 1,
			Definition: json.RawMessage(`{"type":"object","additionalProperties":false,"properties":{"before":` + modelSchema + `,"after":` + modelSchema + `}}`),
			Shape:      nestedShape(schemaext.Change), Validate: (*Change).Validate, Clone: (*Change).Copy}.Codec(),
		schemaext.ModelCodec[*Operation]{Prototype: &Operation{}, Representation: schemaext.Operation, Version: 1,
			Definition: json.RawMessage(`{"type":"object","required":["object","drop"],"additionalProperties":false,"properties":{"object":` + modelSchema + `,
"previous":` + modelSchema + `,"drop":{"type":"boolean"}}}`),
			Shape: nestedShape(schemaext.Operation), Validate: (*Operation).Validate, Clone: (*Operation).Copy}.Codec())
}

var owned = schemaext.OwnedCoverageSource(Owner, models)

func Coverage(rep schemaext.Representation) (schemaext.Coverage, error) {
	return owned(Kind, rep, schemaext.Knowledge{State: schemaext.Complete}, nil)
}
