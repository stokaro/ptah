package compare

import (
	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/identifier"
)

// recordedObject is a [catalog.DependencyObject] under the identity rule of
// the comparison: its kind, its qualified name as [neededWalk.objectKey]
// keys it, and a routine's identity arguments.
type recordedObject struct {
	kind      catalog.DependencyKind
	name      string
	arguments string
}

// recordedDependencies is dependencies keyed by [recordedObject], so an
// object the read names with the default schema and one it names without
// meet. It is nil for nil dependencies: the read recorded none.
func recordedDependencies(
	dependencies map[catalog.DependencyObject][]catalog.DependencyObject,
	semantics identifier.Semantics,
) map[recordedObject][]catalog.DependencyObject {
	if dependencies == nil {
		return nil
	}
	recorded := make(map[recordedObject][]catalog.DependencyObject, len(dependencies))
	for dependent, needed := range dependencies {
		key := recordedObject{kind: dependent.Kind, name: objectKey(semantics, dependent.Schema, dependent.Name), arguments: dependent.Arguments}
		recorded[key] = append(recorded[key], needed...)
	}
	return recorded
}

// objectKey is the identity of the object schema.name under the table rule
// of semantics, as the drops a comparison withholds are keyed.
func objectKey(semantics identifier.Semantics, schema, name string) string {
	return semantics.QualifiedTableIdentityKey(catalog.QualifyTableName(schema, name))
}

// overloadKey is the identity of one overload of function, whose name has
// the identity key. A function whose identity arguments the read did not
// capture is keyed with none.
func overloadKey(key string, function catalog.Function) string {
	arguments := ""
	if function.IdentityArguments != nil {
		arguments = *function.IdentityArguments
	}
	return key + "(" + arguments + ")"
}

// recordedNeeds keeps what the database records that owner depends on, and
// what each object it keeps depends on in turn: a function, the overload the
// record names; an enum type, or a domain, composite or range type a feature
// object defines; and a sequence, or the table that owns it. PostgreSQL
// records these for every expression of the table, so this reaches a call in
// an index expression, a partial-index predicate or a policy, a cast in a
// default, and a domain's base type and the functions its check calls, none
// of which a name in the table's columns gives. It returns the tables it
// keeps, so what they need is kept in turn.
func (w *neededWalk) recordedNeeds(owner keptTable) []keptTable {
	var added []keptTable
	start := recordedObject{kind: catalog.DependencyTable, name: objectKey(w.semantics, owner.table.Schema, owner.table.Name)}
	seen := map[recordedObject]bool{start: true}
	for queue := []recordedObject{start}; len(queue) > 0; queue = queue[1:] {
		for _, needed := range w.recorded[queue[0]] {
			key := recordedObject{kind: needed.Kind, name: objectKey(w.semantics, needed.Schema, needed.Name), arguments: needed.Arguments}
			if seen[key] {
				continue
			}
			seen[key] = true
			var held bool
			switch needed.Kind {
			case catalog.DependencyFunction:
				held = w.holdRecordedFunction(owner, key)
			case catalog.DependencyType:
				held = w.holdRecordedType(owner, key)
			case catalog.DependencySequence:
				added = append(added, w.holdRecordedSequence(owner, key)...)
			}
			if held {
				queue = append(queue, key)
			}
		}
	}
	return added
}

// holdRecordedFunction keeps the overload of a function key names, because
// owner needs it, unless desired declares a function of its name. It reports
// whether the function is kept, so what it depends on is kept in turn.
func (w *neededWalk) holdRecordedFunction(owner keptTable, key recordedObject) bool {
	held := false
	for _, function := range w.database.Functions {
		name := objectKey(w.semantics, function.Schema, function.Name)
		if name != key.name || function.IdentityArguments != nil && *function.IdentityArguments != key.arguments ||
			w.declaredFunctions[w.semantics.TableIdentityKey(function.Name)] {
			continue
		}
		held = true
		if !w.functionHeld(name) {
			w.needs.removals = append(w.needs.removals, difftypes.BlockedRemoval{
				Kind: difftypes.BlockedFunction, Name: catalog.QualifyTableName(function.Schema, function.Name),
				BlockedBy: owner.blocker, NeededBy: owner.name,
			})
		}
		w.needs.overloads[overloadKey(name, function)] = struct{}{}
		w.overloadNames[name] = struct{}{}
	}
	return held
}

// holdRecordedType keeps the enum type or the type a feature object defines
// that key names, because owner needs it, unless desired declares a type of
// its name. It reports whether the type is kept, so what it depends on is
// kept in turn.
func (w *neededWalk) holdRecordedType(owner keptTable, key recordedObject) bool {
	held := false
	for _, enum := range w.database.Enums {
		schema, name := enumParts(enum.Schema, enum.Name)
		if objectKey(w.semantics, schema, name) != key.name || w.declaredTypes[w.semantics.TableIdentityKey(name)] {
			continue
		}
		held = true
		if _, done := w.needs.types[key.name]; done {
			continue
		}
		w.needs.types[key.name] = struct{}{}
		w.needs.removals = append(w.needs.removals, difftypes.BlockedRemoval{
			Kind: difftypes.BlockedType, Name: catalog.QualifyTableName(schema, name), BlockedBy: owner.blocker, NeededBy: owner.name,
		})
	}
	for _, defined := range definedTypes(w.database.FeatureObjects) {
		schema, name := defined.ID.Schema.Source, defined.ID.Name.Source
		if objectKey(w.semantics, schema, name) != key.name || w.declaredDefined[w.semantics.TableIdentityKey(name)] {
			continue
		}
		held = true
		if _, done := w.needs.domains[defined.ref.Key()]; done {
			continue
		}
		w.needs.domains[defined.ref.Key()] = struct{}{}
		kind := difftypes.BlockedType
		if defined.ID.Kind == objectidentity.KindDomain {
			kind = difftypes.BlockedDomain
		}
		w.needs.removals = append(w.needs.removals, difftypes.BlockedRemoval{
			Kind: kind, Name: catalog.QualifyTableName(schema, name), BlockedBy: owner.blocker, NeededBy: owner.name,
		})
	}
	return held
}

// holdRecordedSequence keeps the sequence key names, or the table that owns
// it, because owner needs it, and returns the table it keeps that way.
func (w *neededWalk) holdRecordedSequence(owner keptTable, key recordedObject) []keptTable {
	var added []keptTable
	for _, sequence := range w.database.Sequences {
		if objectKey(w.semantics, sequence.Schema, sequence.Name) != key.name {
			continue
		}
		if table, ok := w.holdSequence(owner, sequence); ok {
			added = append(added, table)
		}
	}
	return added
}
