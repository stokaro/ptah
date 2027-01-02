// Package serverobject holds what the owners of the objects a ClickHouse server
// keeps beside its databases have in common: an identity made of a name alone,
// the pairing of the declared and the held objects, and the rule that an
// object no declaration names is kept and reported.
//
// A settings profile and a named collection are such objects. Each is stored by
// SQL statements or defined in the server's configuration files, and only the
// statements can change the first kind.
package serverobject

import (
	"context"
	"fmt"
	"slices"

	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
)

// Kind is one kind of server object: its model, and how a report and an error
// name one.
type Kind struct {
	Model schemaext.Kind
	// Label is the kind in a sentence, such as "settings profile".
	Label string
	// Statement is the kind in a statement, such as "SETTINGS PROFILE".
	Statement string
}

// Ref is the identity of the object name. ClickHouse compares the names
// exactly.
func (k Kind) Ref(name string) objectidentity.ID {
	semantics := identifier.ForDialect(platform.ClickHouse)
	return objectidentity.ID{Kind: objectidentity.Kind(k.Model),
		Name: objectidentity.Part{Source: name, Normalized: semantics.TableIdentityKey(name)}}
}

// ValidateRef requires an identity of the kind with a name and nothing else.
func (k Kind) ValidateRef(ref objectidentity.ID) error {
	if ref.Kind != objectidentity.Kind(k.Model) || !ref.Database.Empty() || !ref.Namespace.IsZero() || !ref.Catalog.Empty() ||
		!ref.Schema.Empty() || !ref.Parent.Empty() || !ref.Signature.IsZero() {
		return fmt.Errorf("%w: a ClickHouse %s is identified by its name alone", schemaext.ErrInvalidValue, k.Label)
	}
	if ref.Name.Source == "" || ref.Name.Normalized == "" {
		return fmt.Errorf("%w: a ClickHouse %s requires a name", schemaext.ErrInvalidValue, k.Label)
	}
	return schemaext.ValidText(k.Label+" name", ref.Name.Source)
}

// Check refuses a canceled request and one for another target.
func (k Kind) Check(ctx context.Context, target, stage string) error {
	if ctx == nil {
		return fmt.Errorf("%w: %s %s requires a context", schemaext.ErrInvalidValue, k.Label, stage)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if platform.NormalizeDialect(target) != platform.ClickHouse {
		return fmt.Errorf("%w: ClickHouse %s %s on %q", ptaherr.ErrUnsupportedDialect, k.Label, stage, target)
	}
	return nil
}

// State is one name of a comparison with what each side holds under it. A
// side without the object has the nil value.
type State[D, O schemaext.Value] struct {
	Ref     objectidentity.ID
	Desired D
	Current O
}

// States pairs the declared and the held objects of a request by name, in name
// order. It refuses a request for another kind and a value of another type.
func States[D, O schemaext.Value](k Kind, request schemaext.ObjectComparisonRequest) ([]State[D, O], error) {
	if !slices.Equal(request.Kinds, []schemaext.Kind{k.Model}) || len(request.Requests) != 0 {
		return nil, fmt.Errorf("%w: %s comparison takes only its own kind and no change request", schemaext.ErrInvalidValue, k.Label)
	}
	states := make(map[string]State[D, O])
	err := each(k, request.Desired.Objects, func(ref objectidentity.ID, value D) {
		states[ref.Name.Normalized] = State[D, O]{Ref: ref, Desired: value}
	})
	if err != nil {
		return nil, err
	}
	err = each(k, request.Current.Objects, func(ref objectidentity.ID, value O) {
		state, declared := states[ref.Name.Normalized]
		if !declared {
			state.Ref = ref
		}
		state.Current = value
		states[ref.Name.Normalized] = state
	})
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(states))
	for name := range states {
		names = append(names, name)
	}
	slices.Sort(names)
	ordered := make([]State[D, O], len(names))
	for i, name := range names {
		ordered[i] = states[name]
	}
	return ordered, nil
}

// each visits the objects of one side.
func each[V schemaext.Value](k Kind, objects schemaext.Objects, visit func(objectidentity.ID, V)) error {
	all, err := objects.All()
	if err != nil {
		return err
	}
	for _, object := range all {
		if err := k.ValidateRef(object.Ref); err != nil {
			return err
		}
		value, ok := object.Value.(V)
		if !ok {
			return fmt.Errorf("%w: unexpected %s value %T", schemaext.ErrInvalidValue, k.Label, object.Value)
		}
		visit(object.Ref, value)
	}
	return nil
}

// Unknown reports whether the read did not establish that the server holds no
// object ref names, and why. A declaration of such an object is undecided:
// planning its creation could meet the object the read did not describe.
func (k Kind) Unknown(known schemaext.Coverage, ref objectidentity.ID) (schemaext.UndecidedChange, bool) {
	knowledge := known.Lookup(k.Model, ref)
	if knowledge.State == schemaext.Complete || knowledge.State == schemaext.Absent {
		return schemaext.UndecidedChange{}, false
	}
	reason := knowledge.Reason
	if reason == "" {
		reason = "the " + k.Label + "s of the server were not read"
	}
	return schemaext.UndecidedChange{Kind: k.Model, Subject: ref, Reason: reason}, true
}

// Unmanaged reports an object the server holds and the declaration does not
// name. It belongs to the whole server, so a declaration that leaves it out has
// no say over it.
func (k Kind) Unmanaged(ref objectidentity.ID) schemaext.UnmanagedObject {
	return schemaext.UnmanagedObject{Subject: ref, Label: "ClickHouse " + k.Label,
		Reason: "the schema does not declare it, so nothing is planned for it; DROP " + k.Statement + " in a migration removes it"}
}

// Configured is the knowledge of an object a configuration file of the server
// defines, such as `users.xml`. A declaration of one is undecided. The read
// makes no claim about it, so a document that leaves it out leaves out nothing
// a statement could have created, and says nothing.
func (k Kind) Configured(storage string) schemaext.Knowledge {
	return schemaext.Knowledge{State: schemaext.Uninspected,
		Reason: "a configuration file of the server defines this " + k.Label + " (" + storage + "), and no statement can change it"}
}
