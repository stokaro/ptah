package diffpolicy

import (
	"slices"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/objectidentity"
	"ptah.run/core/planext"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
)

// keepRequiredObjects filters only actual removals. A declaration retained
// by another skip kind has already been reported, and a replacement still
// has to run.
func keepRequiredObjects(
	diff *difftypes.SchemaDiff, needs []catalog.DependencyObject, cause planext.ChangeKind,
	dialect string, skipped []SkippedChange,
) []SkippedChange {
	if len(needs) == 0 {
		return skipped
	}
	type identity struct {
		kind            catalog.DependencyKind
		name, arguments string
	}
	key := diff.EffectiveIdentifierSemantics(dialect).QualifiedTableIdentityKey
	required := make(map[identity]bool, len(needs))
	for _, ref := range needs {
		name := catalog.QualifyTableName(ref.Schema, ref.Name)
		required[identity{ref.Kind, key(name), ref.Arguments}] = true
	}
	keep := func(kind catalog.DependencyKind, name, args string, drop planext.ChangeKind) bool {
		if !required[identity{kind, key(name), args}] {
			return false
		}
		skipped = append(skipped, SkippedChange{Kind: drop, Object: name, Cause: cause})
		return true
	}
	diff.EnumsRemoved = slices.DeleteFunc(slices.Clone(diff.EnumsRemoved), func(enum schemamodel.Enum) bool {
		return keep(catalog.DependencyType, enum.QualifiedName(), "", planext.DropEnum)
	})
	diff.SequencesRemoved = slices.DeleteFunc(slices.Clone(diff.SequencesRemoved), func(sequence schemamodel.Sequence) bool {
		return keep(catalog.DependencySequence, sequence.QualifiedName(), "", "DROP SEQUENCE")
	})
	diff.FunctionsRemoved = slices.DeleteFunc(slices.Clone(diff.FunctionsRemoved), func(fn difftypes.RoutineChange) bool {
		args := ""
		if fn.Signature != nil {
			args = *fn.Signature
		}
		return keep(catalog.DependencyFunction, fn.Name, args, "DROP FUNCTION")
	})
	diff.FeatureChanges = slices.DeleteFunc(slices.Clone(diff.FeatureChanges), func(change schemaext.ChangeRecord) bool {
		if _, ok := change.Value.(schemaext.ExtensionDependency); ok {
			return schemaext.RemovesState(change.Value) && keep(catalog.DependencyExtension, change.Subject.Name.Source, "", "DROP EXTENSION")
		}
		observer, ok := change.Value.(schemaext.TypeObserver)
		if !ok || !schemaext.RemovesState(change.Value) {
			return false
		}
		observed, found := observer.ObservedType(change.Subject)
		if !found {
			return false
		}
		id := observed.ID
		name := catalog.QualifyTableName(id.Schema.Source, id.Name.Source)
		if id.Kind == objectidentity.KindDomain {
			return keep(catalog.DependencyType, name, "", "DROP DOMAIN")
		}
		return keep(catalog.DependencyType, name, "", "DROP TYPE")
	})
	return skipped
}
