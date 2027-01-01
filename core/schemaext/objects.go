package schemaext

import (
	"cmp"
	"fmt"
	"iter"
	"maps"
	"slices"

	"ptah.run/core/objectidentity"
)

// Object is one independently addressable feature-owned schema object. Ref
// carries the existing structured identity, including any owning table. Its
// kind equals Value.Kind; state is never hidden in a namespace-sized facet.
//
// Targets binds a declaration to source-declared target names, as
// [Facets.WithTargetScope] binds a facet. Empty means unrestricted. A
// collection normalizes the names and sorts them; only a selected runtime
// resolves their meaning, and [Objects.ForTarget] projects the collection onto
// one target. The binding belongs to the declaration, so it travels with the
// object through every collection the object is copied into. A reader never
// sets it.
type Object struct {
	Ref     objectidentity.ID
	Value   Value
	Targets []string
}

// MarshalJSON refuses implicit serialization of the concrete value. Encode the
// object through Registry.EncodeObjects to retain its owner and definition.
func (Object) MarshalJSON() ([]byte, error) { return nil, ErrExplicitCodec }

// UnmarshalJSON refuses reconstruction without the selected value codec.
func (*Object) UnmarshalJSON([]byte) error { return ErrExplicitCodec }

// Objects is an immutable collection keyed by structured comparison identity.
// Its zero value is empty. Stored payloads cannot be reached without cloning.
// Adding or replacing one object costs far less than copying the collection,
// so a reader may build one object by object.
type Objects struct {
	// layers hold the objects, the oldest layer first. A later layer hides an
	// entry of an earlier one under the same key, and no layer changes once a
	// collection holds it, so collections share them. put keeps each layer
	// larger than the ones after it, which bounds both the number of layers
	// and how often one object is copied by the logarithm of the size.
	layers []map[objectidentity.Key]Object
	// stacked is the number of entries the layers hold together, the hidden
	// ones included, and count the number of objects.
	stacked, count int
}

// collected wraps values, which the caller hands over and no longer changes.
func collected(values map[objectidentity.Key]Object) Objects {
	if len(values) == 0 {
		return Objects{}
	}
	return Objects{layers: []map[objectidentity.Key]Object{values}, stacked: len(values), count: len(values)}
}

// stored returns the object held under key without cloning it.
func (o Objects) stored(key objectidentity.Key) (Object, bool) {
	for _, layer := range slices.Backward(o.layers) {
		if object, found := layer[key]; found {
			return object, true
		}
	}
	return Object{}, false
}

// entries yields each held object once, in no particular order and without
// cloning it.
func (o Objects) entries() iter.Seq2[objectidentity.Key, Object] {
	return func(yield func(objectidentity.Key, Object) bool) {
		for i, layer := range o.layers {
			for key, object := range layer {
				if !o.hidden(i, key) && !yield(key, object) {
					return
				}
			}
		}
	}
}

// hidden reports whether a layer after the one at index holds key. No layer
// does where the layers hold as many entries as the collection has objects.
func (o Objects) hidden(index int, key objectidentity.Key) bool {
	if o.stacked == o.count {
		return false
	}
	return slices.ContainsFunc(o.layers[index+1:], func(newer map[objectidentity.Key]Object) bool {
		_, found := newer[key]
		return found
	})
}

// copied returns the held objects as a map of the caller's own, with room for
// more entries.
func (o Objects) copied(more int) map[objectidentity.Key]Object {
	values := make(map[objectidentity.Key]Object, o.count+more)
	for _, layer := range o.layers {
		maps.Copy(values, layer)
	}
	return values
}

// put returns the collection with object, a value the collection may keep,
// under its key. It joins the layers at the end that are no larger than what
// it adds, as a binary counter carries, and shares the rest with o.
func (o Objects) put(object Object) Objects {
	key := object.Ref.Key()
	result := Objects{stacked: o.stacked, count: o.count}
	if _, found := o.stored(key); !found {
		result.count++
	}
	kept, size := len(o.layers), 1
	for kept > 0 && len(o.layers[kept-1]) <= size {
		kept--
		size += len(o.layers[kept])
	}
	added := make(map[objectidentity.Key]Object, size)
	for _, layer := range o.layers[kept:] {
		maps.Copy(added, layer)
	}
	added[key] = object
	// size counts the entries the new layer replaces, and object.
	result.stacked += len(added) - (size - 1)
	result.layers = append(slices.Clone(o.layers[:kept]), added)
	return result
}

// NewObjects validates and snapshots independently named feature objects.
// Duplicate identities, including normalized collisions, are refused.
func NewObjects(objects ...Object) (Objects, error) {
	values := make(map[objectidentity.Key]Object, len(objects))
	for _, object := range objects {
		cloned, err := cloneObject(object)
		if err != nil {
			return Objects{}, err
		}
		if _, found := values[cloned.Ref.Key()]; found {
			return Objects{}, fmt.Errorf("%w: object %s", ErrDuplicate, cloned.Ref)
		}
		values[cloned.Ref.Key()] = cloned
	}
	return collected(values), nil
}

func cloneObject(object Object) (Object, error) {
	value, err := CloneValue(object.Value)
	if err != nil {
		return Object{}, err
	}
	if object.Ref.Kind != objectidentity.Kind(value.Kind()) || object.Ref.Name.Source == "" || object.Ref.Name.Normalized == "" {
		return Object{}, fmt.Errorf("%w: object identity does not name value kind %q", ErrInvalidValue, value.Kind())
	}
	if err := validDefinedObject(Object{Ref: object.Ref, Value: value}); err != nil {
		return Object{}, err
	}
	if err := validDefinedConstraint(Object{Ref: object.Ref, Value: value}); err != nil {
		return Object{}, err
	}
	targets, err := normalizeTargetScope(object.Targets)
	if err != nil {
		return Object{}, err
	}
	if len(targets) == 0 {
		targets = nil
	}
	return Object{Ref: object.Ref, Value: value, Targets: targets}, nil
}

// With returns a new collection containing object, refusing an existing identity.
func (o Objects) With(object Object) (Objects, error) {
	cloned, err := cloneObject(object)
	if err != nil {
		return Objects{}, err
	}
	if o.Has(cloned.Ref) {
		return Objects{}, fmt.Errorf("%w: object %s", ErrDuplicate, cloned.Ref)
	}
	return o.put(cloned), nil
}

// Replace captures a new value for an existing identity. A missing identity is
// an error; replacing never silently creates another object.
func (o Objects) Replace(object Object) (Objects, error) {
	cloned, err := cloneObject(object)
	if err != nil {
		return Objects{}, err
	}
	if !o.Has(cloned.Ref) {
		return Objects{}, fmt.Errorf("%w: cannot replace missing object %s", ErrInvalidValue, cloned.Ref)
	}
	return o.put(cloned), nil
}

// Select returns an immutable subset selected by structured identity. The
// predicate cannot reach payloads; the subset shares only private snapshots.
func (o Objects) Select(keep func(objectidentity.ID) bool) Objects {
	values := make(map[objectidentity.Key]Object)
	for key, value := range o.entries() {
		if keep(value.Ref) {
			values[key] = value
		}
	}
	return collected(values)
}

// ForParent captures the direct children of a table identified
// by database, catalog, schema, namespace path, and name. It compares normalized
// components, never dotted
// diagnostic strings. Parentage is derived from the single object collection.
func (o Objects) ForParent(parent objectidentity.ID) Objects {
	return o.Select(func(ref objectidentity.ID) bool {
		return ref.SameNamespace(parent) &&
			ref.Parent.Normalized != "" && ref.Parent.Normalized == parent.Name.Normalized
	})
}

// Merge combines independently captured objects and refuses duplicate identities.
// Both inputs and the returned collection retain immutable snapshot ownership.
// Where other repeats several identities, the refusal names the first in
// [CompareRefs] order, so one input is refused with one message.
func (o Objects) Merge(other Objects) (Objects, error) {
	values := o.copied(other.count)
	for _, value := range other.ordered() {
		key := value.Ref.Key()
		if _, exists := values[key]; exists {
			return Objects{}, fmt.Errorf("%w: object %s", ErrDuplicate, value.Ref)
		}
		values[key] = value
	}
	return collected(values), nil
}

// ordered returns the collection's stored objects in [CompareRefs] order,
// without cloning them.
func (o Objects) ordered() []Object {
	return o.orderedWhere(func(Value) bool { return true })
}

// orderedWhere returns the stored objects whose value keep accepts, in
// [CompareRefs] order and without cloning them. Hosts ask for the few types or
// constraints among many objects once for each table, so only what keep
// accepts is collected and sorted.
func (o Objects) orderedWhere(keep func(Value) bool) []Object {
	var result []Object
	for _, object := range o.entries() {
		if keep(object.Value) {
			result = append(result, object)
		}
	}
	slices.SortFunc(result, func(a, b Object) int { return CompareRefs(a.Ref, b.Ref) })
	return result
}

// implements reports whether value has the optional contract T.
func implements[T any](value Value) bool {
	_, ok := any(value).(T)
	return ok
}

// Without returns a new collection without ref. It does not infer cascade rules.
func (o Objects) Without(ref objectidentity.ID) Objects {
	values := o.copied(0)
	delete(values, ref.Key())
	return collected(values)
}

// Has reports whether the collection holds an object under ref's identity. It
// reads no payload, so it costs less than [Objects.Get], which returns a clone.
func (o Objects) Has(ref objectidentity.ID) bool {
	_, found := o.stored(ref.Key())
	return found
}

// Get returns a cloned object, preserving its recorded source spelling.
func (o Objects) Get(ref objectidentity.ID) (Object, bool, error) {
	object, found := o.stored(ref.Key())
	if !found {
		return Object{}, false, nil
	}
	cloned, err := cloneObject(object)
	return cloned, true, err
}

// All returns cloned objects in structured identity order. Diagnostic strings
// are not ordering keys: dots inside name components must not hide boundaries.
func (o Objects) All() ([]Object, error) {
	result := make([]Object, 0, o.count)
	for _, object := range o.entries() {
		cloned, err := cloneObject(object)
		if err != nil {
			return nil, err
		}
		result = append(result, cloned)
	}
	slices.SortFunc(result, func(a, b Object) int { return CompareRefs(a.Ref, b.Ref) })
	return result, nil
}

// Refs returns structured identities in deterministic order without loading or
// cloning payloads. Inventory and loss reports need identities even when they
// do not implement a feature's concrete representation.
func (o Objects) Refs() []objectidentity.ID {
	result := make([]objectidentity.ID, 0, o.count)
	for _, object := range o.entries() {
		result = append(result, object.Ref)
	}
	slices.SortFunc(result, CompareRefs)
	return result
}

// CompareRefs orders structured comparison identities component by component.
// Source spelling remains in each ID for rendering and diagnostics.
func CompareRefs(a, b objectidentity.ID) int {
	return cmp.Or(
		cmp.Compare(a.Kind, b.Kind),
		cmp.Compare(a.Database.Normalized, b.Database.Normalized),
		cmp.Compare(a.Catalog.Normalized, b.Catalog.Normalized),
		cmp.Compare(a.Schema.Normalized, b.Schema.Normalized),
		a.Namespace.Compare(b.Namespace),
		cmp.Compare(a.Parent.Normalized, b.Parent.Normalized),
		cmp.Compare(a.Name.Normalized, b.Name.Normalized),
		a.Signature.Compare(b.Signature),
	)
}

// Len returns the number of individually addressable objects.
func (o Objects) Len() int { return o.count }

// IsZero reports an empty collection for explicit omitzero model fields.
func (o Objects) IsZero() bool { return o.Len() == 0 }

// MarshalJSON refuses implicit interface serialization. Use Registry codecs.
func (Objects) MarshalJSON() ([]byte, error) { return nil, ErrExplicitCodec }

// UnmarshalJSON refuses decoding without the selected codec registry.
func (*Objects) UnmarshalJSON([]byte) error { return ErrExplicitCodec }
