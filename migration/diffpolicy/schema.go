package diffpolicy

import (
	"cmp"
	"slices"
	"strings"

	"ptah.run/core/difftypes"
	"ptah.run/core/planext"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/tableref"
)

// schemaSet answers whether an object of a diff lies in one of a set of
// schemas, comparing schema names by the diff's identifier semantics. An
// unqualified name lies in the default schema.
type schemaSet struct {
	keys    map[string]struct{}
	key     func(string) string
	current string
}

func newSchemaSet(diff difftypes.SchemaDiff, dialect string, schemas []string) schemaSet {
	semantics := diff.EffectiveIdentifierSemantics(dialect)
	set := schemaSet{keys: make(map[string]struct{}, len(schemas)), key: semantics.TableIdentityKey, current: semantics.DefaultSchema}
	for _, schema := range schemas {
		set.keys[set.key(cmp.Or(schema, set.current))] = struct{}{}
	}
	return set
}

// holds reports whether the schema, empty for the default one, is in the set.
func (s schemaSet) holds(schema string) bool {
	_, ok := s.keys[s.key(cmp.Or(schema, s.current))]
	return ok
}

// holdsObject reports whether the object named name, qualified or not, lies in
// a schema of the set.
func (s schemaSet) holdsObject(name string) bool {
	ref, ok := tableref.Parse(name)
	return ok && s.holds(ref.Schema)
}

// blockedDatabases returns the databases whose drop the comparison blocked.
func blockedDatabases(diff difftypes.SchemaDiff) []string {
	var names []string
	for _, removal := range diff.RemovalsBlocked {
		if removal.Kind == difftypes.BlockedDatabase {
			names = append(names, removal.Name)
		}
	}
	return names
}

// withoutBlockedDatabases is diff's blocked removals without the database drops
// kept answers for. The policy plans no such drop, so there is none left for a
// selection to block, and no command refuses the run for one.
func withoutBlockedDatabases(diff difftypes.SchemaDiff, kept schemaSet) []difftypes.BlockedRemoval {
	return without(diff.RemovalsBlocked, func(removal difftypes.BlockedRemoval) bool {
		return removal.Kind == difftypes.BlockedDatabase && kept.holds(removal.Name)
	})
}

// skipSchemaRemovals keeps every schema diff drops, and every schema whose
// drop the comparison blocked, with everything in it: the drop and each removal
// inside the schema leave the diff. It records one change for each drop, since
// the objects go with it.
func skipSchemaRemovals(
	diff difftypes.SchemaDiff,
	skip SkipSet,
	dialect string,
	skipped []SkippedChange,
) (difftypes.SchemaDiff, []SkippedChange) {
	names := slices.Concat(diff.SchemasRemoved, blockedDatabases(diff))
	if len(names) == 0 {
		return diff, skipped
	}
	slices.Sort(names)
	skipped = append(skipped, changesForNames(planext.DropSchema, names)...)
	kept := newSchemaSet(diff, dialect, names)
	diff.SchemasRemoved = nil
	diff.RemovalsBlocked = withoutBlockedDatabases(diff, kept)

	// The table drops the plan still runs; drop_table skips all of them.
	var dropped []string
	if !skip.Has(planext.DropTable) {
		for _, name := range diff.TablesRemoved.Names() {
			if !kept.holdsObject(name) {
				dropped = append(dropped, name)
			}
		}
	}
	return withoutSchemaContents(diff, kept, dialect, dropped), skipped
}

// withoutSchemaContents returns diff without the removals of the objects in the
// kept schemas. A foreign key whose referenced table is in dropped stays
// removed: the server refuses to drop a table a foreign key references.
func withoutSchemaContents(diff difftypes.SchemaDiff, kept schemaSet, dialect string, dropped []string) difftypes.SchemaDiff {
	semantics := diff.EffectiveIdentifierSemantics(dialect)
	droppedKeys := make(map[string]struct{}, len(dropped))
	for _, name := range dropped {
		droppedKeys[semantics.QualifiedTableIdentityKey(name)] = struct{}{}
	}
	released := make(map[difftypes.ConstraintIdentity]struct{})
	for _, info := range diff.ForeignKeysRemovedWithTables {
		if _, referenced := droppedKeys[semantics.QualifiedTableIdentityKey(info.ForeignTable)]; referenced {
			released[info.Identity] = struct{}{}
		}
	}

	diff.TablesRemoved = without(diff.TablesRemoved, func(table difftypes.TableRemoval) bool {
		return kept.holdsObject(table.Name)
	})
	indexKept := func(ref difftypes.IndexRef) bool { return kept.holdsObject(ref.TableName) }
	diff.SetIndexRemovals(without(diff.IndexRemovals(), indexKept))
	diff.ConstraintBackedIndexRemovals = without(diff.ConstraintBackedIndexRemovals, indexKept)
	diff.ConstraintsRemoved = without(diff.ConstraintsRemoved, func(info difftypes.ConstraintRemovalInfo) bool {
		_, needed := released[info.Identity]
		return !needed && kept.holdsObject(info.TableName)
	})
	diff.ForeignKeysRemovedWithTables = without(diff.ForeignKeysRemovedWithTables, func(info difftypes.ForeignKeyRemovalInfo) bool {
		_, needed := released[info.Identity]
		return !needed && kept.holdsObject(info.TableName)
	})
	diff.ViewsRemoved = without(diff.ViewsRemoved, func(view schemamodel.View) bool {
		return kept.holdsObject(view.Name)
	})
	diff.MaterializedViewsRemoved = without(diff.MaterializedViewsRemoved, func(view schemamodel.MaterializedView) bool {
		return kept.holdsObject(view.Name)
	})
	routineKept := func(routine difftypes.RoutineChange) bool { return kept.holdsObject(routine.Name) }
	diff.FunctionsRemoved = without(diff.FunctionsRemoved, routineKept)
	diff.ProceduresRemoved = without(diff.ProceduresRemoved, routineKept)
	diff.TriggersRemoved = without(diff.TriggersRemoved, func(ref difftypes.TriggerRef) bool {
		return kept.holdsObject(ref.TableName)
	})
	diff.SequencesRemoved = without(diff.SequencesRemoved, func(sequence schemamodel.Sequence) bool {
		return kept.holds(sequence.Schema)
	})
	diff.EnumsRemoved = without(diff.EnumsRemoved, func(enum schemamodel.Enum) bool {
		return kept.holds(enum.Schema)
	})
	diff.RLSPoliciesRemoved = without(diff.RLSPoliciesRemoved, func(ref difftypes.RLSPolicyRef) bool {
		return kept.holdsObject(ref.TableName)
	})
	diff.RLSEnabledTablesRemoved = without(diff.RLSEnabledTablesRemoved, func(table schemamodel.RLSEnabledTable) bool {
		return kept.holdsObject(table.Table)
	})
	grantKept := func(ref difftypes.GrantRef) bool {
		if strings.EqualFold(ref.ObjectType, "SCHEMA") {
			return ref.ObjectName != "" && kept.holds(ref.ObjectName)
		}
		return kept.holdsObject(ref.ObjectName)
	}
	diff.GrantsRemoved = without(diff.GrantsRemoved, grantKept)
	diff.GrantOptionsRevoked = without(diff.GrantOptionsRevoked, grantKept)
	diff.DeniesRemoved = without(diff.DeniesRemoved, grantKept)
	diff.FeatureChanges = without(diff.FeatureChanges, func(change schemaext.ChangeRecord) bool {
		return change.Subject.Schema.Source != "" && kept.holds(change.Subject.Schema.Source)
	})
	return diff
}

// keepSchemasHoldingTables takes out of diff's schema drops, blocked ones
// included, each schema that holds one of the kept tables, and records each as
// a skipped schema drop. Dropping the schema would drop the table the policy
// keeps.
func keepSchemasHoldingTables(
	diff difftypes.SchemaDiff,
	tables []string,
	dialect string,
	skipped []SkippedChange,
) (difftypes.SchemaDiff, []SkippedChange) {
	names := slices.Concat(diff.SchemasRemoved, blockedDatabases(diff))
	if len(names) == 0 || len(tables) == 0 {
		return diff, skipped
	}
	var schemas []string
	for _, table := range tables {
		if ref, ok := tableref.Parse(table); ok {
			schemas = append(schemas, ref.Schema)
		}
	}
	holding := newSchemaSet(diff, dialect, schemas)
	slices.Sort(names)
	for _, name := range names {
		if holding.holds(name) {
			skipped = append(skipped, SkippedChange{Kind: planext.DropSchema, Object: name, Cause: planext.DropTable})
		}
	}
	diff.SchemasRemoved = without(diff.SchemasRemoved, holding.holds)
	diff.RemovalsBlocked = withoutBlockedDatabases(diff, holding)
	return diff, skipped
}

// without is a copy of items without the ones drop reports, and items itself
// when it reports none.
func without[S ~[]E, E any](items S, drop func(E) bool) S {
	if !slices.ContainsFunc(items, drop) {
		return items
	}
	return slices.DeleteFunc(slices.Clone(items), drop)
}
