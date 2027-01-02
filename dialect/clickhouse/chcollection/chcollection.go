// Package chcollection owns the named collections of a ClickHouse server: the
// sets of keys and values CREATE NAMED COLLECTION makes, which the engine of a
// table, a dictionary source and a table function name in place of their
// credentials. It holds the desired and observed models with their codecs, the
// change and the operation, every stage's service and the render handler, which
// engine/builtin registers.
//
// The values are secrets. No model, change, operation or statement of this
// package holds one: a statement names an environment variable where the value
// would stand, and the ClickHouse writer puts the value in its place right
// before it sends the statement. A declaration that states the value itself
// carries it in a [Secret], which no printed form shows. A read asks the server
// for the keys alone, and for a digest of each value to compare a declared one
// with, so it holds no value either.
//
// A collection belongs to the server. So a comparison manages one only where
// the declaration names it, and keeps and reports every other. A collection of
// a configuration file is no statement's to change.
//
// The statements are measured on ClickHouse 24.10 and 26.12, which both have
// them, so the owner needs no capability key. The server takes them only from
// a user with named_collection_control.
package chcollection

import (
	"fmt"
	"slices"

	"ptah.run/core/coverage"
	"ptah.run/core/objectidentity"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/internal/serverobject"
	"ptah.run/internal/chnamedcollection"
	"ptah.run/internal/rolepassword"
)

// Owner is the provider identity the bundled runtime registers this owner
// under.
const Owner = "ptah.run/chcollection"

// Kind identifies one named collection.
const Kind schemaext.Kind = "ptah.run/chcollection/collection"

// NotDescribed is the not-described coverage kind of named collections:
// `ptah:not-described named_collection` in a document's header. A read records
// it when the account may not see every collection of the server. The spelling
// is the selector type that names the kind.
const NotDescribed coverage.Kind = "named_collection"

var kind = serverobject.Kind{Model: Kind, Label: "named collection", Statement: "NAMED COLLECTION"}

// Desired is a collection a declaration asks for, with every key it has. A key
// it leaves out is deleted from a collection the server holds.
type Desired struct {
	// Items are the keys, in the order the declaration gives them. A key
	// stands once.
	Items []Item `json:"items"`
	// StructName is the Go struct that declared the collection, empty for
	// another source.
	StructName string `json:"struct_name,omitempty"`
}

// Held is one key of a collection the server holds.
type Held struct {
	Key string `json:"key"`
	// Overridable is the flag the key was stored with, nil where it has none
	// or where the server does not show it. ClickHouse 24.10 shows none.
	Overridable *bool `json:"overridable,omitempty"`

	matches Matcher
	// stated is the item of the declaration the collection was converted from,
	// nil for one a server holds. It is compared by what it states, and no server
	// hides that.
	stated *Item
}

// Matcher tells whether the server holds text under a key. known is false
// where the server hides the value.
type Matcher func(text string) (same, known bool)

// NewHeld is a key a read found. matches compares a declared value with the one
// the server holds, and is nil where the read has no means to.
func NewHeld(key string, overridable *bool, matches Matcher) Held {
	return Held{Key: key, Overridable: overridable, matches: matches}
}

// Observed is a collection as the server reports it, without its values.
type Observed struct {
	Items []Held `json:"items"`
	// Flagless says that the server does not show which keys are overridable.
	Flagless bool `json:"flagless,omitempty"`
}

// Kind returns the owned identity.
func (*Desired) Kind() schemaext.Kind { return Kind }

// Kind returns the owned identity.
func (*Observed) Kind() schemaext.Kind { return Kind }

// ServerObjectLabel names the kind; see [schemaext.ServerObject].
func (*Desired) ServerObjectLabel() string { return kind.Label }

// ServerObjectKind describes the kind; see [schemaext.ServerObject].
func (*Desired) ServerObjectKind() schemaext.ServerObjectKind {
	return schemaext.ServerObjectKind{Model: Kind, NotDescribed: NotDescribed, Statements: []string{"NAMED COLLECTION"}}
}

// Clone returns an independent declaration. A nil receiver remains typed nil.
func (v *Desired) Clone() schemaext.Value { return v.Copy() }

// Copy is [Desired.Clone] without the interface. A nil receiver returns nil.
func (v *Desired) Copy() *Desired {
	if v == nil {
		return nil
	}
	copied := &Desired{Items: slices.Clone(v.Items), StructName: v.StructName}
	for i, item := range copied.Items {
		copied.Items[i] = item.copied()
	}
	return copied
}

// Clone returns an independent observation. A nil receiver remains typed nil.
func (v *Observed) Clone() schemaext.Value { return v.Copy() }

// Copy is [Observed.Clone] without the interface. A nil receiver returns nil.
func (v *Observed) Copy() *Observed {
	if v == nil {
		return nil
	}
	copied := &Observed{Items: slices.Clone(v.Items), Flagless: v.Flagless}
	for i, item := range copied.Items {
		if item.Overridable != nil {
			copied.Items[i].Overridable = new(*item.Overridable)
		}
	}
	return copied
}

// Equal reports whether other declares the same collection, its declared values
// among it.
func (v *Desired) Equal(other schemaext.Value) bool {
	w, ok := other.(*Desired)
	if !ok || v == nil || w == nil {
		return ok && v == nil && w == nil
	}
	return v.StructName == w.StructName && slices.EqualFunc(v.Items, w.Items, Item.equal)
}

// Equal reports whether other observes the same keys with the same flags. It
// says nothing about the values, which an observation does not hold.
func (v *Observed) Equal(other schemaext.Value) bool {
	w, ok := other.(*Observed)
	if !ok || v == nil || w == nil {
		return ok && v == nil && w == nil
	}
	return v.Flagless == w.Flagless && slices.EqualFunc(v.Items, w.Items, func(a, b Held) bool {
		return a.Key == b.Key && sameFlag(a.Overridable, b.Overridable)
	})
}

// Desired captures an observation as the declaration that keeps it. Each value
// is read from the variable of its key, or stated as the declaration the
// observation was converted from states it. A nil receiver remains nil.
func (v *Observed) Desired() *Desired {
	if v == nil {
		return nil
	}
	declared := &Desired{Items: make([]Item, len(v.Items))}
	for i, item := range v.Items {
		kept := Item{read: true, matches: item.matches}
		if item.stated != nil {
			kept = *item.stated
		}
		kept.Key, kept.Overridable = item.Key, item.Overridable
		declared.Items[i] = kept.copied()
	}
	return declared
}

// Observed projects a declaration as the collection its statement leaves. A key
// that was read from a server stays one. A nil receiver remains nil.
func (v *Desired) Observed() *Observed {
	if v == nil {
		return nil
	}
	held := &Observed{Items: make([]Held, len(v.Items))}
	for i, item := range v.Items {
		held.Items[i] = Held{Key: item.Key, Overridable: item.copied().Overridable, matches: item.matches}
		if !item.read {
			held.Items[i].stated = &item
		}
	}
	return held
}

// Ref builds the identity of the collection name. ClickHouse compares the names
// exactly.
func Ref(name string) objectidentity.ID { return kind.Ref(name) }

// ValidateRef requires an identity of this kind with a name and nothing else: a
// collection belongs to the server, not to a database.
func ValidateRef(ref objectidentity.ID) error { return kind.ValidateRef(ref) }

// VariableOf is the environment variable the value of item is read from in the
// collection name: the one the item states, and otherwise
// PTAH_SECRET_COLLECTION_, the two names in upper case with an underscore
// between them, and an underscore for every character a variable cannot hold.
func VariableOf(name string, item Item) string {
	if item.Variable != "" {
		return item.Variable
	}
	return chnamedcollection.Variable(name, item.Key)
}

// DesiredObject records a declared collection under its identity. An item that
// names the variable derived from its own names is one that names none.
func DesiredObject(name string, value *Desired) (schemaext.Object, error) {
	if err := ValidateDesired(value); err != nil {
		return schemaext.Object{}, err
	}
	declared := value.Copy()
	owners := make(map[string]string)
	for i, item := range declared.Items {
		derived := chnamedcollection.Variable(name, item.Key)
		if item.Variable == derived {
			declared.Items[i].Variable = ""
		}
		if declared.Items[i].Variable != "" {
			continue
		}
		if owner, taken := owners[derived]; taken {
			return schemaext.Object{}, invalid(schemaext.Desired, refused("the keys %q and %q of named collection %q read their values from one environment variable, %s; "+
				"write the value of one as a reference to another $PTAH_SECRET_ variable", owner, item.Key, name, derived))
		}
		owners[derived] = item.Key
	}
	object := schemaext.Object{Ref: Ref(name), Value: declared}
	return object, ValidateRef(object.Ref)
}

// ObservedObject records a collection a read found.
func ObservedObject(name string, value *Observed) (schemaext.Object, error) {
	if err := ValidateObserved(value); err != nil {
		return schemaext.Object{}, err
	}
	object := schemaext.Object{Ref: Ref(name), Value: value.Copy()}
	return object, ValidateRef(object.Ref)
}

// ValidateDesired refuses a declaration no statement makes: one without a key,
// with a key that stands twice or has no name, or with a variable that is no
// PTAH_SECRET_ one. Nil is invalid. No error holds a value.
func ValidateDesired(v *Desired) error {
	if v == nil {
		return invalid(schemaext.Desired, refused("nil named collection declaration"))
	}
	if err := schemaext.ValidText("named collection struct name", v.StructName); err != nil {
		return invalid(schemaext.Desired, err)
	}
	keys := make([]string, len(v.Items))
	for i, item := range v.Items {
		keys[i] = item.Key
		if _, named := rolepassword.Named("$" + item.Variable); item.Variable != "" && !named {
			return invalid(schemaext.Desired, refused("the key %q of a named collection names the variable %q; a value is read from a PTAH_SECRET_ variable only", item.Key, item.Variable))
		}
		if item.Variable != "" && !item.declared.IsZero() {
			return invalid(schemaext.Desired, refused("the key %q of a named collection states both a value and a variable", item.Key))
		}
		if err := schemaext.ValidText("the value of a key", item.declared.Reveal()); err != nil {
			return invalid(schemaext.Desired, fmt.Errorf("the key %q of a named collection: %w", item.Key, err))
		}
	}
	return invalid(schemaext.Desired, validateKeys(keys))
}

// ValidateObserved refuses an observation no server reports. Nil is invalid.
func ValidateObserved(v *Observed) error {
	if v == nil {
		return invalid(schemaext.Observed, refused("nil named collection observation"))
	}
	keys := make([]string, len(v.Items))
	for i, item := range v.Items {
		keys[i] = item.Key
	}
	return invalid(schemaext.Observed, validateKeys(keys))
}

func validateKeys(keys []string) error {
	if len(keys) == 0 {
		return refused("a named collection needs at least one key")
	}
	seen := make(map[string]bool, len(keys))
	for _, key := range keys {
		if key == "" {
			return refused("a key of a named collection needs a name")
		}
		if err := schemaext.ValidText("named collection key", key); err != nil {
			return err
		}
		if seen[key] {
			return refused("a named collection states the key %q twice", key)
		}
		seen[key] = true
	}
	return nil
}

// DeclaredSecrets are the values the declaration states itself, by the
// variables the statements of the collection subject read them from; see
// [schemaext.SecretDeclarer].
func (v *Desired) DeclaredSecrets(subject objectidentity.ID) map[string]string {
	if v == nil {
		return nil
	}
	secrets := make(map[string]string)
	for _, item := range v.Items {
		if !item.declared.IsZero() {
			secrets[VariableOf(subject.Name.Source, item)] = item.declared.Reveal()
		}
	}
	return secrets
}

// ComposeDeclaration combines identical declarations from independent sources.
// A Go struct name does not change the collection. Different definitions wrap
// [schemaext.ErrDuplicate]; neither operand is mutated.
func (v *Desired) ComposeDeclaration(other schemaext.Value) (schemaext.Value, error) {
	right, ok := other.(*Desired)
	if !ok || v == nil || right == nil {
		return nil, refused("incompatible named collection declaration")
	}
	if !slices.EqualFunc(v.Items, right.Items, Item.equal) {
		return nil, fmt.Errorf("%w: conflicting definitions", schemaext.ErrDuplicate)
	}
	return v.Copy(), nil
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

// Configured is what a read knows of a collection a configuration file of the
// server defines: that it exists and that no statement changes it. source is
// the server's name of where it comes from.
func Configured(source string) schemaext.Knowledge { return kind.Configured(source) }
