// Package chprofile owns the settings profiles of a ClickHouse server: the
// objects CREATE SETTINGS PROFILE makes of settings with their constraints,
// inherited profiles and the users and roles they apply to. It holds the desired
// and observed models with their codecs, the change and the operation, every
// stage's service and the render handler, which engine/builtin registers.
//
// A profile belongs to the server and limits users of every database on it. So
// a comparison manages a profile only where the declaration names it, and keeps
// and reports every other one. A profile of a configuration file, such as
// `default` and `readonly` of the official image's `users.xml`, is no
// statement's to change.
//
// The statements and what the server makes of them are measured on ClickHouse
// 24.10 and 26.12, which both have all of it, so the owner needs no capability
// key.
package chprofile

import (
	"cmp"
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/coverage"
	"ptah.run/core/objectidentity"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/dialect/clickhouse/internal/serverobject"
)

// Owner is the provider identity the bundled runtime registers this owner
// under.
const Owner = "ptah.run/chprofile"

// Kind identifies one settings profile.
const Kind schemaext.Kind = "ptah.run/chprofile/profile"

// NotDescribed is the not-described coverage kind of settings profiles:
// `ptah:not-described settings_profile` in a document's header. A read records
// it when the account could not list the server's profiles, so a document
// exported from that read says it leaves them out. The spelling is the selector
// type that names the kind.
const NotDescribed coverage.Kind = "settings_profile"

var kind = serverobject.Kind{Model: Kind, Label: "settings profile", Statement: "SETTINGS PROFILE"}

// Writability says who may change a setting the profile sets.
type Writability string

// The writabilities a statement can state. Const fixes the value, Writable
// lets a user change it, and ChangeableInReadonly lets a user change it in the
// read-only mode too. READONLY is the server's other word for CONST.
const (
	Const                Writability = "CONST"
	Writable             Writability = "WRITABLE"
	ChangeableInReadonly Writability = "CHANGEABLE_IN_READONLY"
)

// Setting is one setting of a profile: its value, its bounds and who may change
// it. Each of the three is optional, and a setting states at least one.
type Setting struct {
	// Name is the setting, such as `max_memory_usage`.
	Name string `json:"name"`
	// Value, Min and Max are literals as a statement writes them: a number, a
	// string with its quotes, or true or false. Empty states none.
	Value string `json:"value,omitempty"`
	Min   string `json:"min,omitempty"`
	Max   string `json:"max,omitempty"`
	// Writability is empty where the profile leaves it to the server.
	Writability Writability `json:"writability,omitempty"`
}

// Definition is a profile as CREATE SETTINGS PROFILE states it. Its name is the
// identity of its object, never a field here.
type Definition struct {
	// Inherit names the profiles this one takes its settings from, in the
	// order the statement names them. A later one wins over an earlier one,
	// and a setting of the profile itself wins over them all.
	Inherit []string `json:"inherit,omitempty"`
	// Settings are the settings of the profile itself. Their order says
	// nothing, and a name stands once.
	Settings []Setting `json:"settings,omitempty"`
	// To names the users and roles the profile applies to. The zero value
	// applies it to nobody until a user or another profile names it.
	To chschema.RoleSelection `json:"to,omitzero"`
}

// Desired is a profile a declaration asks for, complete: a setting, an
// inherited profile or a role it leaves out is taken off a profile the server
// holds.
type Desired struct {
	Definition
	// StructName is the Go struct that declared the profile, empty for another
	// source.
	StructName string `json:"struct_name,omitempty"`
}

// Observed is a profile as SHOW CREATE SETTINGS PROFILE reports it.
type Observed struct {
	Definition
	// InheritLast says that the server applies an inherited profile after one
	// of the profile's own settings, so the inherited value wins. ClickHouse
	// 24.10 keeps the order a statement wrote; a later release moves the
	// inherited profiles first.
	InheritLast bool `json:"inherit_last,omitempty"`
}

// Kind returns the owned identity.
func (*Desired) Kind() schemaext.Kind { return Kind }

// Kind returns the owned identity.
func (*Observed) Kind() schemaext.Kind { return Kind }

// NamedRoles returns the users and roles the profile applies to and the ones it
// leaves out; see [schemaext.RoleNamer].
func (v *Observed) NamedRoles() []string {
	if v == nil {
		return nil
	}
	return slices.Concat(v.To.Names, v.To.Except)
}

// ServerObjectLabel names the kind; see [schemaext.ServerObject].
func (*Desired) ServerObjectLabel() string { return kind.Label }

// ServerObjectKind describes the kind; see [schemaext.ServerObject]. ClickHouse
// reads PROFILE alone as SETTINGS PROFILE.
func (*Desired) ServerObjectKind() schemaext.ServerObjectKind {
	return schemaext.ServerObjectKind{Model: Kind, NotDescribed: NotDescribed, Statements: []string{"PROFILE"}}
}

// Clone returns an independent declaration. A nil receiver remains typed nil.
func (v *Desired) Clone() schemaext.Value { return v.Copy() }

// Copy is [Desired.Clone] without the interface. A nil receiver returns nil.
func (v *Desired) Copy() *Desired {
	if v == nil {
		return nil
	}
	return &Desired{Definition: v.Definition.copied(), StructName: v.StructName}
}

// Clone returns an independent observation. A nil receiver remains typed nil.
func (v *Observed) Clone() schemaext.Value { return v.Copy() }

// Copy is [Observed.Clone] without the interface. A nil receiver returns nil.
func (v *Observed) Copy() *Observed {
	if v == nil {
		return nil
	}
	return &Observed{Definition: v.Definition.copied(), InheritLast: v.InheritLast}
}

func (d Definition) copied() Definition {
	return Definition{Inherit: slices.Clone(d.Inherit), Settings: slices.Clone(d.Settings), To: d.To.Clone()}
}

// Equal reports whether other declares the same profile in the same words,
// whatever the order of its settings and roles.
func (v *Desired) Equal(other schemaext.Value) bool {
	w, ok := other.(*Desired)
	if !ok || v == nil || w == nil {
		return ok && v == nil && w == nil
	}
	return v.StructName == w.StructName && v.Definition.equal(w.Definition)
}

// Equal reports whether other observes the same profile.
func (v *Observed) Equal(other schemaext.Value) bool {
	w, ok := other.(*Observed)
	if !ok || v == nil || w == nil {
		return ok && v == nil && w == nil
	}
	return v.InheritLast == w.InheritLast && v.Definition.equal(w.Definition)
}

func (d Definition) equal(w Definition) bool {
	return slices.Equal(d.Inherit, w.Inherit) && slices.Equal(d.sorted(), w.sorted()) && d.To.Equal(w.To)
}

// sorted are the settings by name.
func (d Definition) sorted() []Setting {
	settings := slices.Clone(d.Settings)
	slices.SortStableFunc(settings, func(a, b Setting) int { return cmp.Compare(a.Name, b.Name) })
	return settings
}

// canonical orders the settings and the roles, so equal profiles encode to the
// same bytes.
func (d Definition) canonical() Definition {
	d = d.copied()
	d.Settings = d.sorted()
	slices.Sort(d.To.Names)
	slices.Sort(d.To.Except)
	return d
}

// Desired captures an observation as the declaration that keeps it. A nil
// receiver remains nil.
func (v *Observed) Desired() *Desired {
	if v == nil {
		return nil
	}
	return &Desired{Definition: v.Definition.copied()}
}

// Observed projects a declaration as the profile its statement leaves. A nil
// receiver remains nil.
func (v *Desired) Observed() *Observed {
	if v == nil {
		return nil
	}
	return &Observed{Definition: v.Definition.copied()}
}

// Ref builds the identity of the profile name. ClickHouse compares profile
// names exactly.
func Ref(name string) objectidentity.ID { return kind.Ref(name) }

// ValidateRef requires an identity of this kind with a name and nothing else: a
// profile belongs to the server, not to a database.
func ValidateRef(ref objectidentity.ID) error { return kind.ValidateRef(ref) }

// DesiredObject records a declared profile under its identity.
func DesiredObject(name string, value *Desired) (schemaext.Object, error) {
	if err := ValidateDesired(value); err != nil {
		return schemaext.Object{}, err
	}
	if slices.Contains(value.Inherit, name) {
		return schemaext.Object{}, invalid(schemaext.Desired, refused("settings profile %q inherits itself", name))
	}
	object := schemaext.Object{Ref: Ref(name), Value: value.Copy()}
	return object, ValidateRef(object.Ref)
}

// ObservedObject records a profile a read found.
func ObservedObject(name string, value *Observed) (schemaext.Object, error) {
	if err := ValidateObserved(value); err != nil {
		return schemaext.Object{}, err
	}
	object := schemaext.Object{Ref: Ref(name), Value: value.Copy()}
	return object, ValidateRef(object.Ref)
}

// ValidateDesired refuses a declaration no statement makes; see
// [Definition.Validate]. Nil is invalid.
func ValidateDesired(v *Desired) error {
	if v == nil {
		return invalid(schemaext.Desired, refused("nil settings profile declaration"))
	}
	if err := schemaext.ValidText("settings profile struct name", v.StructName); err != nil {
		return invalid(schemaext.Desired, err)
	}
	return invalid(schemaext.Desired, v.Definition.Validate())
}

// ValidateObserved refuses an observation no server reports; see
// [Definition.Validate]. Nil is invalid.
func ValidateObserved(v *Observed) error {
	if v == nil {
		return invalid(schemaext.Observed, refused("nil settings profile observation"))
	}
	if v.InheritLast && (len(v.Inherit) == 0 || len(v.Settings) == 0) {
		return invalid(schemaext.Observed, refused("only a settings profile with a setting and an inherited profile orders the two"))
	}
	return invalid(schemaext.Observed, v.Definition.Validate())
}

// Validate refuses a setting that stands twice or states nothing, a literal
// that is none, an unknown writability, a profile inherited twice, and a role
// selection a TO clause cannot state.
func (d Definition) Validate() error {
	seen := make(map[string]bool)
	for _, name := range d.Inherit {
		if err := validName("inherited settings profile", name); err != nil {
			return err
		}
		if seen[name] {
			return refused("a settings profile inherits %q twice", name)
		}
		seen[name] = true
	}
	clear(seen)
	for _, setting := range d.Settings {
		if err := setting.validate(); err != nil {
			return err
		}
		if seen[setting.Name] {
			return refused("a settings profile states the setting %s twice", setting.Name)
		}
		seen[setting.Name] = true
	}
	return validTargets(d.To)
}

func (s Setting) validate() error {
	if err := validName("setting", s.Name); err != nil {
		return err
	}
	if s.Value == "" && s.Min == "" && s.Max == "" && s.Writability == "" {
		return refused("the setting %s of a settings profile states neither a value nor a constraint", s.Name)
	}
	for _, literal := range [][2]string{{"value", s.Value}, {"minimum", s.Min}, {"maximum", s.Max}} {
		if literal[1] == "" {
			continue
		}
		if !isLiteral(literal[1]) {
			return refused("the %s of the setting %s is a number, a string, true or false, not %q", literal[0], s.Name, literal[1])
		}
	}
	if s.Writability != "" && !slices.Contains([]Writability{Const, Writable, ChangeableInReadonly}, s.Writability) {
		return refused("the writability of the setting %s is CONST, WRITABLE or CHANGEABLE_IN_READONLY, not %q", s.Name, s.Writability)
	}
	return nil
}

func validName(label, name string) error {
	if strings.TrimSpace(name) == "" {
		return refused("a %s needs a name", label)
	}
	return schemaext.ValidText(label+" name", name)
}

// validTargets refuses a selection of names beside ALL and of exceptions
// without it, and a name that stands twice.
func validTargets(to chschema.RoleSelection) error {
	if to.All && len(to.Names) > 0 || !to.All && len(to.Except) > 0 {
		return refused("a settings profile applies to the users and roles it names, to all, or to all except the ones it names")
	}
	seen := make(map[string]bool)
	for _, name := range slices.Concat(to.Names, to.Except) {
		if err := validName("settings profile role", name); err != nil {
			return err
		}
		if seen[name] {
			return refused("a settings profile names the role %q twice", name)
		}
		seen[name] = true
	}
	return nil
}

func refused(format string, values ...any) error {
	return fmt.Errorf("%w: "+format, append([]any{schemaext.ErrInvalidValue}, values...)...)
}

func invalid(representation schemaext.Representation, err error) error {
	if err == nil {
		return nil
	}
	return &schemaext.InvalidModelError{Kind: Kind, Representation: representation, Message: err.Error()}
}

// Configured is what a read knows of a profile a configuration file of the
// server defines: that it exists and that no statement changes it. storage is
// the server's name of the file's storage, such as `users_xml`.
func Configured(storage string) schemaext.Knowledge { return kind.Configured(storage) }
