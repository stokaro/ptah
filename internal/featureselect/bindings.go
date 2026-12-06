package featureselect

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
)

// ErrPartialScope is a scope that selects some of the tables a feature
// object binds and not the others. Comparing the object would change its
// bindings on the tables outside the scope, and leaving it out would hide the
// bindings inside it, so the selection is refused (ADR 0020).
var ErrPartialScope = errors.New("the scope selects part of a feature object")

// RelationRuntime captures the tables feature objects bind, through their
// owners' relation discovery, and says which kinds have one.
type RelationRuntime interface {
	schemaext.RelationRuntime
	RelationKinds(target string, representation schemaext.Representation) ([]schemaext.Kind, error)
}

// RelationsOf returns runtime's relation discovery, and nil when runtime
// describes no relations, which every reader of the result treats as knowing
// none: a capture over standalone objects refuses it.
func RelationsOf(runtime any) RelationRuntime {
	relations, _ := runtime.(RelationRuntime)
	return relations
}

// Side is one captured state whose standalone feature objects may bind
// tables: the desired or the current side of a comparison.
type Side struct {
	Representation schemaext.Representation
	Objects        schemaext.Objects
	Coverage       schemaext.Coverage
}

// Bindings records the tables each standalone feature object binds, and the
// table it is attached to, as its owner's relation discovery reports them,
// over every side it was captured from. A standalone object belongs to no
// table: a SQL Server security policy binds predicates to several, and an
// extended property on a table is attached to it. The zero value records
// nothing, and selecting with it keeps every standalone object, as [Tables]
// does.
//
// One object is one record under the identifier rules the bindings were
// captured under, where its owner keys it by them: a value with a method
// RefWith(identifier.Semantics) objectidentity.ID, as a SQL Server extended
// property and a synonym have. Under a case-insensitive collation a declared
// property on [T] and the held one on [t] are one property with one record,
// and under a case-sensitive one they are two.
type Bindings struct {
	objects map[objectidentity.Key]binding
	// keys is the record key of each object as written, on every side.
	keys map[objectidentity.Key]objectidentity.Key
	// semantics are the identifier rules the bindings were captured under.
	semantics identifier.Semantics
}

// keyedValue is a value whose owner keys it under a connection's identifier
// rules, as its comparison does.
type keyedValue interface {
	RefWith(semantics identifier.Semantics) objectidentity.ID
}

// recordKey is the key the bindings record object under: its identity under
// semantics where its owner keys it so, and its identity as written
// otherwise.
func recordKey(object schemaext.Object, semantics identifier.Semantics) objectidentity.Key {
	if keyed, ok := object.Value.(keyedValue); ok {
		return keyed.RefWith(semantics).Key()
	}
	return object.Ref.Key()
}

// key is the record key of ref, an object as written on either side.
func (b Bindings) key(ref objectidentity.ID) objectidentity.Key {
	if key, found := b.keys[ref.Key()]; found {
		return key
	}
	return ref.Key()
}

// Identifiers returns the identifier rules the bindings were captured under,
// for a caller that asks whether a table an object names is a table of a
// side: under a case-insensitive SQL Server collation an extended property
// on [T] hangs off the table [t]. The zero bindings return the zero rules,
// which compare every name exactly.
func (b Bindings) Identifiers() identifier.Semantics {
	return b.semantics
}

type binding struct {
	ref        objectidentity.ID
	tables     []objectidentity.ID
	attachment objectidentity.ID
	references []objectidentity.ID
	incomplete string
}

// Bound is one standalone object with every reference its owner reported:
// the tables, columns and functions it binds. Incomplete is the owner's
// reason when that list is not exhaustive, and empty when it is.
type Bound struct {
	// Attachment is the common table this object is attached to, if any.
	Attachment objectidentity.ID
	Object     objectidentity.ID
	References []objectidentity.ID
	Incomplete string
}

// Objects returns every recorded object in identity order, each with its
// references in the order its owner first reported them.
func (b Bindings) Objects() []Bound {
	result := make([]Bound, 0, len(b.objects))
	for _, bound := range b.objects {
		result = append(result, Bound{Object: bound.ref, Attachment: bound.attachment, References: slices.Clone(bound.references), Incomplete: bound.incomplete})
	}
	slices.SortFunc(result, func(a, b Bound) int { return schemaext.CompareRefs(a.Object, b.Object) })
	return result
}

// CaptureBindings asks the owners of the standalone objects on sides which
// tables each binds. Only kinds with relation discovery on target are asked;
// the others keep no record, so their selection stays their own. A table one
// side binds counts for the object on every side: a scope that keeps the
// declaration and drops the observation would plan a creation of a policy
// that exists. Which records are one object is decided under semantics, the
// identifier rules of the connection; see [Bindings].
//
// The tables are taken from each owner's receipt even where the receipt is
// not complete: an incomplete receipt leaves out what an expression calls,
// never a table the object binds. Sides without a standalone object need no
// runtime; a nil runtime is refused when one is present, since the selection
// could not be decided. Any failure returns no bindings.
func CaptureBindings(ctx context.Context, runtime RelationRuntime, target string, semantics identifier.Semantics, sides ...Side) (Bindings, error) {
	bindings := Bindings{objects: make(map[objectidentity.Key]binding), keys: make(map[objectidentity.Key]objectidentity.Key), semantics: semantics}
	for _, side := range sides {
		objects, err := side.Objects.Select(standalone).All()
		if err != nil {
			return Bindings{}, err
		}
		if len(objects) == 0 {
			continue
		}
		for _, object := range objects {
			bindings.keys[object.Ref.Key()] = recordKey(object, semantics)
		}
		if runtime == nil {
			return Bindings{}, fmt.Errorf("%w: no runtime can say which tables the standalone feature objects bind or are attached to", ptaherr.ErrUnsupportedFeature)
		}
		kinds, err := runtime.RelationKinds(target, side.Representation)
		if err != nil {
			return Bindings{}, err
		}
		for _, kind := range kinds {
			values := make([]schemaext.RelationValue, 0)
			for _, object := range objects {
				if object.Value.Kind() == kind {
					values = append(values, schemaext.RelationValue{Value: object.Value, Subject: schemaext.RelationSubject{
						Kind: kind, Placement: schemaext.ObjectPlacement, Subject: object.Ref}})
				}
			}
			if len(values) == 0 {
				continue
			}
			snapshot, err := runtime.CaptureRelations(ctx, schemaext.RelationRequest{Target: target, Representation: side.Representation,
				Identifiers: semantics, Values: values, Coverage: side.Coverage.SelectKinds([]schemaext.Kind{kind})})
			if err != nil {
				return Bindings{}, err
			}
			for _, record := range snapshot.Records() {
				bindings.add(record)
			}
		}
	}
	return bindings, ctx.Err()
}

func (b Bindings) add(record schemaext.ValueRelations) {
	key := b.key(record.Subject.Subject)
	found := b.objects[key]
	if found.ref.Kind == "" {
		found.ref = record.Subject.Subject
	}
	if !record.Complete && found.incomplete == "" {
		found.incomplete = record.Reason
	}
	if record.Attachment != (objectidentity.ID{}) {
		found.attachment = record.Attachment
	}
	for _, dependency := range record.Dependencies {
		if !slices.ContainsFunc(found.references, func(reference objectidentity.ID) bool { return reference.Key() == dependency.Key() }) {
			found.references = append(found.references, dependency)
		}
		if dependency.Kind == objectidentity.KindTable && !slices.ContainsFunc(found.tables, func(table objectidentity.ID) bool {
			return table.Key() == dependency.Key()
		}) {
			found.tables = append(found.tables, dependency)
		}
	}
	b.objects[key] = found
}

// Select is [Tables] for objects that bind tables without belonging to one.
// A standalone object whose every bound table keepTable keeps is kept whole,
// one with none is left out with its knowledge, and one with some is refused
// with [ErrPartialScope], naming the tables on each side of the scope. An
// object attached to a table keepTable does not keep is left out with its
// knowledge, as the server drops it with the table. A standalone object with
// no recorded table is kept, as [Tables] keeps it.
//
// named lists the kinds the caller selects by their own identity, such as a
// continuous aggregate an include names. For them the tables they bind decide
// only the refusal of a split; keeping or leaving one out stays the caller's
// selection. The table an object is attached to decides for every kind.
// Inputs remain unchanged; a refusal returns no selection.
func (b Bindings) Select(objects schemaext.Objects, coverage schemaext.Coverage, keepTable func(schema, table string) bool,
	named ...schemaext.Kind,
) (schemaext.Objects, schemaext.Coverage, error) {
	decided := make(map[objectidentity.Key]bool, len(b.objects))
	var problems []error
	for key, bound := range b.objects {
		var inside, outside []string
		for _, table := range bound.tables {
			name := table.Schema.Source + "." + table.Name.Source
			if keepTable(table.Schema.Source, table.Name.Source) {
				inside = append(inside, name)
			} else {
				outside = append(outside, name)
			}
		}
		switch {
		case bound.attachment != (objectidentity.ID{}) && !keepTable(bound.attachment.Schema.Source, bound.attachment.Name.Source):
			decided[key] = false
		case len(inside) != 0 && len(outside) != 0:
			slices.Sort(inside)
			slices.Sort(outside)
			problems = append(problems, fmt.Errorf("%w: %s %s.%s binds %s, which the scope selects, and %s, which it does not; "+
				"select every table it binds or none of them", ErrPartialScope, bound.ref.Kind, bound.ref.Schema.Source, bound.ref.Name.Source,
				strings.Join(inside, ", "), strings.Join(outside, ", ")))
		case slices.Contains(named, schemaext.Kind(bound.ref.Kind)):
		case len(inside) == 0 && len(outside) != 0:
			decided[key] = false
		}
	}
	if len(problems) != 0 {
		slices.SortFunc(problems, func(a, b error) int { return strings.Compare(a.Error(), b.Error()) })
		return schemaext.Objects{}, schemaext.Coverage{}, errors.Join(problems...)
	}
	keep := func(ref objectidentity.ID) bool {
		if kept, found := decided[b.key(ref)]; found {
			return kept
		}
		return keepOwned(ref, keepTable)
	}
	return objects.Select(keep), coverage.SelectSubjects(keep), nil
}

// Attached reports whether ref is an object the bindings record as attached
// to a table, which a scope keeps or leaves with that table.
func (b Bindings) Attached(ref objectidentity.ID) bool {
	return b.objects[b.key(ref)].attachment != (objectidentity.ID{})
}

// Detach removes the objects attached to a table dropped names, with their
// knowledge, as the server drops them with the table. It decides nothing about
// the tables an object binds, which the server refuses to drop while the
// object binds them. Inputs remain unchanged.
func (b Bindings) Detach(
	objects schemaext.Objects, coverage schemaext.Coverage, dropped func(schema, table string) bool,
) (schemaext.Objects, schemaext.Coverage) {
	keep := func(ref objectidentity.ID) bool {
		attachment := b.objects[b.key(ref)].attachment
		return attachment == (objectidentity.ID{}) || !dropped(attachment.Schema.Source, attachment.Name.Source)
	}
	return objects.Select(keep), coverage.SelectSubjects(keep)
}

// standalone reports an object that belongs to no table.
func standalone(ref objectidentity.ID) bool {
	return ref.Parent.Empty() && ref.Kind != objectidentity.KindTable
}
