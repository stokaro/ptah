package chprofile

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/renderer"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/internal/chddl"
)

// ChangeKind identifies a change of one settings profile, and OperationKind the
// statement that makes it.
const (
	ChangeKind    schemaext.Kind = "ptah.run/chprofile/change"
	OperationKind schemaext.Kind = "ptah.run/chprofile/operation"
)

// Change retains the profile the server holds and the one the declaration asks
// for. A nil Before creates the profile and a nil After drops it, which only
// the reversal of a creation asks for.
type Change struct {
	Before *Observed `json:"before,omitzero"`
	After  *Desired  `json:"after,omitzero"`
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
	return &Change{Before: v.Before.Copy(), After: v.After.Copy()}
}

// RemovesState reports a drop.
func (v *Change) RemovesState() bool { return v != nil && v.Before != nil && v.After == nil }

// Effect reports what the change does to the users of the server. A profile
// holds no data.
func (v *Change) Effect() schemaext.Effect {
	switch {
	case v == nil:
		return schemaext.Effect{}
	case v.Before == nil:
		return schemaext.Effect{Impact: schemaext.Behavioral, Reason: "a settings profile changes the settings and the limits of the users and roles it applies to; it deletes no data"}
	case v.After == nil:
		return schemaext.Effect{Impact: schemaext.Behavioral, Reason: "dropping a settings profile lifts its settings and limits from the users and roles it applies to; it deletes no data"}
	default:
		return schemaext.Effect{Impact: schemaext.Behavioral, Reason: "changing a settings profile changes the settings and the limits of the users and roles it applies to; it deletes no data"}
	}
}

// ValidateChange requires an operand, and valid ones.
func ValidateChange(v *Change) error {
	if v == nil || v.Before == nil && v.After == nil {
		return refused("a settings profile change requires an operand")
	}
	if v.Before != nil {
		if err := ValidateObserved(v.Before); err != nil {
			return err
		}
	}
	if v.After != nil {
		return ValidateDesired(v.After)
	}
	return nil
}

// sameSettings reports whether the server holds the settings and the inherited
// profiles the declaration asks for. A profile whose own setting an inherited
// one overrides does not: a statement writes the inherited profiles first.
func sameSettings(declared *Desired, held *Observed) bool {
	if held.InheritLast || !slices.Equal(declared.Inherit, held.Inherit) {
		return false
	}
	return slices.EqualFunc(declared.sorted(), held.sorted(), func(a, b Setting) bool {
		return a.Name == b.Name && writability(a) == writability(b) && sameValue(a.Value, b.Value) &&
			sameLiteral(a.Min, b.Min) && sameLiteral(a.Max, b.Max)
	})
}

// writability is who may change the setting. WRITABLE is what a setting has
// that states none.
func writability(setting Setting) Writability {
	if setting.Writability == Writable {
		return ""
	}
	return setting.Writability
}

// Operation creates, alters or drops the profile Name.
type Operation struct {
	Name   string `json:"name"`
	Change Change `json:"change"`
}

// Kind returns the stable operation identity.
func (*Operation) Kind() schemaext.Kind { return OperationKind }

// Subject is the identity of the profile the statement names; a nil operation
// has the zero identity.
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
		return refused("settings profile operation is nil")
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

// render writes one statement. ALTER SETTINGS PROFILE replaces the whole list
// after SETTINGS and the whole selection after TO, each of them alone, so a
// change writes the clauses that differ and no other. ClickHouse 24.10 has no
// form that changes one setting of a profile.
func render(_ renderer.ExtensionContext, value *Operation) ([]string, error) {
	name := quote(value.Name)
	before, after := value.Change.Before, value.Change.After
	if after == nil {
		return []string{"DROP SETTINGS PROFILE " + name + ";"}, nil
	}
	settings, targets := FormatSettings(after.Definition), FormatTargets(after.To)
	if before == nil {
		statement := "CREATE SETTINGS PROFILE " + name
		if settings != "" {
			statement += " SETTINGS " + settings
		}
		if targets != "" {
			statement += " TO " + targets
		}
		return []string{statement + ";"}, nil
	}
	var clauses []string
	if !sameSettings(after, before) {
		clauses = append(clauses, "SETTINGS "+orNone(settings))
	}
	if !after.To.Equal(before.To) {
		clauses = append(clauses, "TO "+orNone(targets))
	}
	if len(clauses) == 0 {
		return nil, nil
	}
	return []string{"ALTER SETTINGS PROFILE " + name + " " + strings.Join(clauses, " ") + ";"}, nil
}

func orNone(list string) string {
	if list == "" {
		return "NONE"
	}
	return list
}

// FormatSettings writes the list after SETTINGS: the inherited profiles, then
// the settings by name. A definition with neither is the empty text.
func FormatSettings(definition Definition) string {
	parts := make([]string, 0, len(definition.Inherit)+len(definition.Settings))
	for _, name := range definition.Inherit {
		parts = append(parts, "INHERIT "+quote(name))
	}
	for _, setting := range definition.sorted() {
		var written strings.Builder
		written.WriteString(settingName(setting.Name))
		if setting.Value != "" {
			written.WriteString(" = " + setting.Value)
		}
		for _, bound := range [][2]string{{" MIN ", setting.Min}, {" MAX ", setting.Max}, {" ", string(setting.Writability)}} {
			if bound[1] != "" {
				written.WriteString(bound[0] + bound[1])
			}
		}
		parts = append(parts, written.String())
	}
	return strings.Join(parts, ", ")
}

// settingName writes the parts of a dotted setting name each on its own.
func settingName(name string) string {
	parts := strings.Split(name, ".")
	for i, part := range parts {
		parts[i] = chddl.Quote(part, settingWords)
	}
	return strings.Join(parts, ".")
}

// settingWords are the words that open another element of the list after
// SETTINGS, which a setting of that name, such as `profile`, is quoted to be.
var settingWords = map[string]bool{"INHERIT": true, "NONE": true, "PROFILE": true}

// FormatTargets writes the selection after TO. A selection of nobody is the
// empty text.
func FormatTargets(to chschema.RoleSelection) string {
	quoted := func(names []string) string { return FormatNames(slices.Sorted(slices.Values(names))) }
	switch {
	case to.All && len(to.Except) > 0:
		return "ALL EXCEPT " + quoted(to.Except)
	case to.All:
		return "ALL"
	default:
		return quoted(to.Names)
	}
}

// FormatNames writes names in their order with a comma between them, each bare
// where the server reads it so and in backticks otherwise.
func FormatNames(names []string) string {
	written := make([]string, len(names))
	for i, name := range names {
		written[i] = quote(name)
	}
	return strings.Join(written, ", ")
}

// reserved are the words a clause of the statement starts with or takes in
// place of a name, which a name is quoted to be.
var reserved = map[string]bool{
	"ALL": true, "CHANGEABLE_IN_READONLY": true, "CONST": true, "CURRENT_USER": true, "EXCEPT": true, "IF": true, "IN": true, "INHERIT": true,
	"MAX": true, "MIN": true, "NONE": true, "ON": true, "OR": true, "PROFILE": true, "READONLY": true, "SETTINGS": true, "TO": true, "WRITABLE": true,
}

func quote(name string) string { return chddl.Quote(name, reserved) }

const definitionWire = `"inherit":"the inherited profiles in order","settings":"[{name, value, min, max, writability}] by name",` +
	`"to":{"all":"true for ALL","names":"users and roles","except":"users and roles after ALL EXCEPT"}`

func modelShape(name string, extra ...string) schemaext.ObjectShape {
	keys := slices.Concat([]string{"inherit", "settings", "to"}, extra)
	return schemaext.ObjectShape{Name: name, Allowed: keys, NonEmpty: keys}
}

func shapeOf(shape schemaext.ObjectShape) func(json.RawMessage) error {
	return func(data json.RawMessage) error {
		_, err := schemaext.DecodeObject(data, shape)
		return err
	}
}

// Codecs returns the version-one desired and observed profile codecs, the
// change codec, the operation codec and the command codec. A decoder accepts
// only what the encoder writes. Every refusal is a
// [schemaext.InvalidModelError].
func Codecs() []schemaext.Codec {
	definition := json.RawMessage(`{"$id":"ptah.run/chprofile/v1","definition":{` + definitionWire +
		`},"desired":{"struct_name":"the Go struct that declared it"},"observed":{"inherit_last":"true where an inherited profile wins over a setting"}}`)
	desired := schemaext.ModelCodec[*Desired]{
		Prototype: &Desired{}, Representation: schemaext.Desired, Version: 1, Definition: definition,
		Shape: shapeOf(modelShape("settings profile", "struct_name")), Validate: ValidateDesired,
		Canonical: func(v *Desired) *Desired { return &Desired{Definition: v.canonical(), StructName: v.StructName} },
	}.Codec()
	observed := schemaext.ModelCodec[*Observed]{
		Prototype: &Observed{}, Representation: schemaext.Observed, Version: 1, Definition: definition,
		Shape: shapeOf(modelShape("settings profile observation", "inherit_last")), Validate: ValidateObserved,
		Canonical: func(v *Observed) *Observed { return &Observed{Definition: v.canonical(), InheritLast: v.InheritLast} },
	}.Codec()
	change := changeCodec(desired, observed)
	return []schemaext.Codec{desired, observed, change, operationCodec(change), commandCodec()}
}

// Coverage records what one source knows about settings profiles: knowledge for
// every profile, with subjects overriding it.
func Coverage(representation schemaext.Representation, knowledge schemaext.Knowledge, subjects []schemaext.SubjectCoverage) (schemaext.Coverage, error) {
	return schemaext.OwnedCoverage(Owner, Codecs()[:2], Kind, representation, knowledge, subjects)
}

func changeCodec(desired, observed schemaext.Codec) schemaext.Codec {
	shape := schemaext.ObjectShape{Name: "settings profile change", Allowed: []string{"before", "after"}}
	return schemaext.ModelCodec[*Change]{
		Prototype: &Change{}, Representation: schemaext.Change, Version: 1,
		Definition: json.RawMessage(`{"before":"the observed profile; omitted when the change creates it","after":"the declared profile; omitted when the change drops it"}`),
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
	shape := schemaext.ObjectShape{Name: "settings profile operation", Allowed: []string{"name", "change"}, Required: []string{"name", "change"}}
	return schemaext.ModelCodec[*Operation]{
		Prototype: &Operation{}, Representation: schemaext.Operation, Version: 1,
		Definition: json.RawMessage(`{"name":"the profile","change":"the change of it"}`),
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

// ComposeDeclaration combines identical profile declarations from independent
// sources. A Go struct name does not change the profile. Different definitions
// wrap [schemaext.ErrDuplicate]; neither operand is mutated.
func (v *Desired) ComposeDeclaration(other schemaext.Value) (schemaext.Value, error) {
	right, ok := other.(*Desired)
	if !ok || v == nil || right == nil {
		return nil, refused("incompatible settings profile declaration")
	}
	if !v.Definition.equal(right.Definition) {
		return nil, fmt.Errorf("%w: conflicting definitions", schemaext.ErrDuplicate)
	}
	return v.Copy(), nil
}
