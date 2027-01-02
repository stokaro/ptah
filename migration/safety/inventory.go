package safety

import (
	"cmp"
	"slices"

	"ptah.run/core/difftypes"
)

// InventoryEntry counts one kind of object on both sides of a comparison.
//
// Kind is the stem of the kind's findings: "tables" counts what tables_added
// and tables_removed are counted from. Desired is how many objects of the kind
// the desired schema declares and Observed how many the database holds, both
// within the comparison's scope.
type InventoryEntry struct {
	Kind     string `json:"kind"`
	Desired  int    `json:"desired"`
	Observed int    `json:"observed"`
}

// Inventory returns how many objects of each kind the desired schema declares
// and the database holds, for every kind the comparison pairs one by one. A nil
// diff returns nil, and any other diff a non-nil slice.
//
// The counts come from the comparison and describe the objects the findings
// describe. Desired is the pairs the comparison matched
// ([difftypes.SchemaDiff.Matched]) and the additions, Observed the pairs and
// the removals, with the additions and the removals counted exactly as
// [ClassifySchemaDiff] counts them. So an object left out of the comparison,
// or withheld by it as undecided, is counted on neither side, a change that
// drops and creates an object again counts it once on each side, and a kind
// with no finding has equal counts. Columns and enum values are counted in the tables and the enum
// types both sides hold; see [difftypes.MatchedCounts].
//
// A kind neither side holds is left out, and a kind only one side holds is
// reported with a zero on the other. Entries are sorted by kind. An entry
// carries counts and never a name, so a report holding it says nothing about
// what the schema calls its objects.
//
// The objects a feature owner compares are counted by the owner, which decides
// which of them are the same object: an entry for one of its kinds is named
// for the change kind, the text its feature_changes category carries after the
// colon, and holds the counts the owner stated
// ([difftypes.SchemaDiff.FeatureCounts]). A kind the owner did not count has
// no entry, whatever its changes, so a reader is never told that a side holds
// none of a kind nobody counted.
func Inventory(diff *difftypes.SchemaDiff) []InventoryEntry {
	if diff == nil {
		return nil
	}
	entries := make([]InventoryEntry, 0, len(objectKinds)+len(diff.FeatureCounts))
	appendEntry := func(entry InventoryEntry) {
		if entry.Desired != 0 || entry.Observed != 0 {
			entries = append(entries, entry)
		}
	}
	for _, kind := range objectKinds {
		matched := kind.matched(diff)
		appendEntry(InventoryEntry{
			Kind:     kind.stem,
			Desired:  matched + kind.added(diff),
			Observed: matched + kind.removed(diff),
		})
	}
	for _, count := range diff.FeatureCounts {
		appendEntry(InventoryEntry{
			Kind:     string(count.Kind),
			Desired:  count.Matched + count.Added,
			Observed: count.Matched + count.Removed,
		})
	}
	slices.SortFunc(entries, func(a, b InventoryEntry) int { return cmp.Compare(a.Kind, b.Kind) })
	return entries
}

// objectKind is a kind of object the comparison pairs one by one. Its stem
// names its findings, stem_added and stem_removed, and its inventory entry.
// [ClassifySchemaDiff] counts the findings and [Inventory] the entry with the
// same added and removed, so the two cannot count one kind differently.
type objectKind struct {
	stem            string
	matched         func(*difftypes.SchemaDiff) int
	added           func(*difftypes.SchemaDiff) int
	removed         func(*difftypes.SchemaDiff) int
	addedSeverity   Severity
	removedSeverity Severity
}

// objectKinds are the kinds the comparison pairs one by one.
//
// Every category [ClassifySchemaDiff] reports either belongs to one of these
// kinds or names something that is not a kind of object:
//
//   - stem_modified, stem_renamed and constraints_validated count the
//     pairs of a kind that differ, and the plan changes in place. They are
//     already counted on both sides.
//   - unique_protections_removed counts index removals a UNIQUE constraint
//     enforces. Each is one of the indexes_removed already.
//   - rls_force_added and rls_force_removed count tables whose FORCE ROW LEVEL
//     SECURITY flag turns on and off. The flag is a setting of a table, and a
//     table this diff enables carries its FORCE in the enablement, so counting
//     the flag here would miss it.
//   - index_visibility_changed counts indexes whose visibility to the
//     optimizer changes, a setting of an index both sides hold.
//   - grant_options_added and grant_options_removed count grants whose WITH
//     GRANT OPTION turns on and off, a setting of a grant both sides hold.
//   - comments_changed counts the comments a plan writes in place, each on an
//     object counted under its own kind.
//   - vector_dimension_changed counts column modifications, which
//     columns_modified counts as well.
//   - feature_changes and the feature_access categories count the changes a
//     feature owner reported, under the owner's change kind. The owner pairs
//     its objects itself, so it counts them too, and [Inventory] reports the
//     kinds it counted under the change kind the categories carry.
var objectKinds = []objectKind{
	{
		stem:          "defined_types",
		matched:       func(d *difftypes.SchemaDiff) int { return d.Matched.DefinedTypes },
		added:         countTypes(addedDefinition),
		removed:       countTypes(removedDefinition),
		addedSeverity: Safe, removedSeverity: Destructive,
	},
	{
		stem:          "dictionaries",
		matched:       func(d *difftypes.SchemaDiff) int { return d.Matched.Dictionaries },
		added:         countDictionaries(addedDefinition),
		removed:       countDictionaries(removedDefinition),
		addedSeverity: Safe, removedSeverity: Destructive,
	},
	{
		stem:          "fulltext_catalogs",
		matched:       func(d *difftypes.SchemaDiff) int { return d.Matched.FullTextCatalogs },
		added:         countFullText(func(f *difftypes.FullTextChanges) int { return len(f.CatalogsAdded) }),
		removed:       countFullText(func(f *difftypes.FullTextChanges) int { return len(f.CatalogsRemoved) }),
		addedSeverity: Safe, removedSeverity: Destructive,
	},
	{
		stem:          "fulltext_indexes",
		matched:       func(d *difftypes.SchemaDiff) int { return d.Matched.FullTextIndexes },
		added:         countFullText(func(f *difftypes.FullTextChanges) int { return len(f.IndexesAdded) }),
		removed:       countFullText(func(f *difftypes.FullTextChanges) int { return len(f.IndexesRemoved) }),
		addedSeverity: Warning, removedSeverity: Warning,
	},
	{
		stem:    "projections",
		matched: func(d *difftypes.SchemaDiff) int { return d.Matched.Projections },
		added: func(d *difftypes.SchemaDiff) int {
			return sumTables(d, func(t difftypes.TableDiff) int { return len(t.ProjectionsAdded) })
		},
		removed: func(d *difftypes.SchemaDiff) int {
			return sumTables(d, func(t difftypes.TableDiff) int { return len(t.ProjectionsRemoved) })
		},
		addedSeverity: Warning, removedSeverity: Warning,
	},
	// The query optimizer takes an ASSUME constraint as true without checking a
	// row, so adding one can change what a query returns. Removing one is rated
	// as the removal of any constraint is: DROP CONSTRAINT does not say which
	// kind it drops, so the plan check cannot rate the statement lower.
	{
		stem:    "assumptions",
		matched: func(d *difftypes.SchemaDiff) int { return d.Matched.Assumptions },
		added: func(d *difftypes.SchemaDiff) int {
			return sumTables(d, func(t difftypes.TableDiff) int { return len(t.AssumptionsAdded) })
		},
		removed: func(d *difftypes.SchemaDiff) int {
			return sumTables(d, func(t difftypes.TableDiff) int { return len(t.AssumptionsRemoved) })
		},
		addedSeverity: Warning, removedSeverity: Destructive,
	},
	// A dropped database takes every object in it.
	{
		stem:          "schemas",
		matched:       func(d *difftypes.SchemaDiff) int { return d.Matched.Schemas },
		added:         func(d *difftypes.SchemaDiff) int { return len(d.SchemasAdded) },
		removed:       func(d *difftypes.SchemaDiff) int { return len(d.SchemasRemoved) },
		addedSeverity: Safe, removedSeverity: Destructive,
	},
	{
		stem:          "tables",
		matched:       func(d *difftypes.SchemaDiff) int { return d.Matched.Tables },
		added:         func(d *difftypes.SchemaDiff) int { return len(d.TablesAdded) },
		removed:       func(d *difftypes.SchemaDiff) int { return len(d.TablesRemoved) },
		addedSeverity: Safe, removedSeverity: Destructive,
	},
	{
		stem:    "columns",
		matched: func(d *difftypes.SchemaDiff) int { return d.Matched.Columns },
		added: func(d *difftypes.SchemaDiff) int {
			return sumTables(d, func(table difftypes.TableDiff) int { return len(table.ColumnsAdded) })
		},
		removed: func(d *difftypes.SchemaDiff) int {
			return sumTables(d, func(table difftypes.TableDiff) int { return len(table.ColumnsRemoved) })
		},
		addedSeverity: Warning, removedSeverity: Destructive,
	},
	{
		stem:          "enums",
		matched:       func(d *difftypes.SchemaDiff) int { return d.Matched.Enums },
		added:         func(d *difftypes.SchemaDiff) int { return len(d.EnumsAdded) },
		removed:       func(d *difftypes.SchemaDiff) int { return len(d.EnumsRemoved) },
		addedSeverity: Safe, removedSeverity: Destructive,
	},
	{
		stem:    "enum_values",
		matched: func(d *difftypes.SchemaDiff) int { return d.Matched.EnumValues },
		added: func(d *difftypes.SchemaDiff) int {
			return sumEnums(d, func(enum difftypes.EnumDiff) int { return len(enum.ValuesAdded) })
		},
		removed: func(d *difftypes.SchemaDiff) int {
			return sumEnums(d, func(enum difftypes.EnumDiff) int { return len(enum.ValuesRemoved) })
		},
		addedSeverity: Warning, removedSeverity: Destructive,
	},
	{
		stem:          "indexes",
		matched:       func(d *difftypes.SchemaDiff) int { return d.Matched.Indexes },
		added:         func(d *difftypes.SchemaDiff) int { return len(d.IndexesAdded) },
		removed:       func(d *difftypes.SchemaDiff) int { return len(d.IndexesRemoved) },
		addedSeverity: Warning, removedSeverity: Warning,
	},
	// A procedure is a routine the database holds like a function, and a
	// plan that drops one removes executable behavior as DROP FUNCTION does.
	// The diff keeps the removals apart only because the DROP verb has to
	// match the object; the additions and the modifications already count
	// both.
	{
		stem:          "functions",
		matched:       func(d *difftypes.SchemaDiff) int { return d.Matched.Functions },
		added:         func(d *difftypes.SchemaDiff) int { return len(d.FunctionsAdded) },
		removed:       func(d *difftypes.SchemaDiff) int { return len(d.FunctionsRemoved) + len(d.ProceduresRemoved) },
		addedSeverity: Safe, removedSeverity: Destructive,
	},
	{
		stem:          "rls_policies",
		matched:       func(d *difftypes.SchemaDiff) int { return d.Matched.RLSPolicies },
		added:         func(d *difftypes.SchemaDiff) int { return len(d.RLSPoliciesAdded) },
		removed:       func(d *difftypes.SchemaDiff) int { return len(d.RLSPoliciesRemoved) },
		addedSeverity: Safe, removedSeverity: Destructive,
	},
	{
		stem:          "rls_enabled_tables",
		matched:       func(d *difftypes.SchemaDiff) int { return d.Matched.RLSEnabledTables },
		added:         func(d *difftypes.SchemaDiff) int { return len(d.RLSEnabledTablesAdded) },
		removed:       func(d *difftypes.SchemaDiff) int { return len(d.RLSEnabledTablesRemoved) },
		addedSeverity: Safe, removedSeverity: Destructive,
	},
	{
		stem:          "roles",
		matched:       func(d *difftypes.SchemaDiff) int { return d.Matched.Roles },
		added:         func(d *difftypes.SchemaDiff) int { return len(d.RolesAdded) },
		removed:       func(d *difftypes.SchemaDiff) int { return len(d.RolesRemoved) },
		addedSeverity: Safe, removedSeverity: Destructive,
	},
	{
		stem:          "constraints",
		matched:       func(d *difftypes.SchemaDiff) int { return d.Matched.Constraints },
		added:         func(d *difftypes.SchemaDiff) int { return len(d.ConstraintsAdded) },
		removed:       func(d *difftypes.SchemaDiff) int { return len(d.ConstraintsRemoved) },
		addedSeverity: Warning, removedSeverity: Destructive,
	},
	// A sequence holds its position, which no declaration carries: one
	// dropped and created again starts over, and its next value can be a key
	// a row already holds.
	{
		stem:          "sequences",
		matched:       func(d *difftypes.SchemaDiff) int { return d.Matched.Sequences },
		added:         func(d *difftypes.SchemaDiff) int { return len(d.SequencesAdded) },
		removed:       func(d *difftypes.SchemaDiff) int { return len(d.SequencesRemoved) },
		addedSeverity: Safe, removedSeverity: Destructive,
	},
	// A view holds no rows, but readers and other views query it by name, as
	// they call a function, and a removed one has no declaration to restore it
	// from.
	{
		stem:          "views",
		matched:       func(d *difftypes.SchemaDiff) int { return d.Matched.Views },
		added:         func(d *difftypes.SchemaDiff) int { return len(d.ViewsAdded) },
		removed:       func(d *difftypes.SchemaDiff) int { return len(d.ViewsRemoved) },
		addedSeverity: Safe, removedSeverity: Destructive,
	},
	// A dropped materialized view takes its rows with it.
	{
		stem:          "materialized_views",
		matched:       func(d *difftypes.SchemaDiff) int { return d.Matched.MaterializedViews },
		added:         func(d *difftypes.SchemaDiff) int { return len(d.MaterializedViewsAdded) },
		removed:       func(d *difftypes.SchemaDiff) int { return len(d.MaterializedViewsRemoved) },
		addedSeverity: Safe, removedSeverity: Destructive,
	},
	// A trigger runs on every write to its table, so removing one removes
	// executable behavior, as removing a function does. On PostgreSQL the plan
	// drops the function Ptah generated for the trigger with it.
	{
		stem:          "triggers",
		matched:       func(d *difftypes.SchemaDiff) int { return d.Matched.Triggers },
		added:         func(d *difftypes.SchemaDiff) int { return len(d.TriggersAdded) },
		removed:       func(d *difftypes.SchemaDiff) int { return len(d.TriggersRemoved) },
		addedSeverity: Safe, removedSeverity: Destructive,
	},
	// A grant and a membership hold no data and no behavior, and the entry
	// names everything the statement that gives them back needs, so a removal
	// is a warning, as an index's is: a role loses what it relied on, and the
	// grant a rollback writes restores it. An addition is rated as roles_added
	// is, and as the plan rates GRANT: the declaration asks for the access.
	// A REVOKE the declaration states for an object the plan creates is one of
	// the grants_removed; see [difftypes.MatchedCounts.Grants].
	{
		stem:          "grants",
		matched:       func(d *difftypes.SchemaDiff) int { return d.Matched.Grants },
		added:         func(d *difftypes.SchemaDiff) int { return len(d.GrantsAdded) },
		removed:       func(d *difftypes.SchemaDiff) int { return len(d.GrantsRemoved) },
		addedSeverity: Safe, removedSeverity: Warning,
	},
	// A DENY on SQL Server withholds a privilege, so adding one is rated as a
	// removed grant is: a role loses what it relied on. Taking one away is a
	// warning too. The REVOKE that does it also takes the grants of the
	// privilege on the object's columns until the plan grants them again, and
	// the plan check rates every REVOKE a warning. It also gives the privilege
	// to every member of the role a grant or a membership reaches.
	{
		stem:          "denies",
		matched:       func(d *difftypes.SchemaDiff) int { return d.Matched.Denies },
		added:         func(d *difftypes.SchemaDiff) int { return len(d.DeniesAdded) },
		removed:       func(d *difftypes.SchemaDiff) int { return len(d.DeniesRemoved) },
		addedSeverity: Warning, removedSeverity: Warning,
	},
	{
		stem:          "role_memberships",
		matched:       func(d *difftypes.SchemaDiff) int { return d.Matched.RoleMemberships },
		added:         func(d *difftypes.SchemaDiff) int { return len(d.RoleMembershipsAdded) },
		removed:       func(d *difftypes.SchemaDiff) int { return len(d.RoleMembershipsRemoved) },
		addedSeverity: Safe, removedSeverity: Warning,
	},
}

// sumTables adds count over the tables both sides hold.
func sumTables(diff *difftypes.SchemaDiff, count func(difftypes.TableDiff) int) int {
	total := 0
	for _, table := range diff.TablesModified {
		total += count(table)
	}
	return total
}

// sumEnums adds count over the enum types both sides hold.
func sumEnums(diff *difftypes.SchemaDiff, count func(difftypes.EnumDiff) int) int {
	total := 0
	for _, enum := range diff.EnumsModified {
		total += count(enum)
	}
	return total
}

type definitionChange uint8

const (
	addedDefinition definitionChange = iota
	removedDefinition
	modifiedDefinition
)

func definitionDirection(before, after string) definitionChange {
	switch {
	case before == "":
		return addedDefinition
	case after == "":
		return removedDefinition
	default:
		return modifiedDefinition
	}
}
func countTypes(want definitionChange) func(*difftypes.SchemaDiff) int {
	return func(diff *difftypes.SchemaDiff) int {
		count := 0
		for _, change := range diff.DefinedTypes {
			if definitionDirection(change.Before.Name, change.After.Name) == want {
				count++
			}
		}
		return count
	}
}
func countDictionaries(want definitionChange) func(*difftypes.SchemaDiff) int {
	return func(diff *difftypes.SchemaDiff) int {
		count := 0
		for _, change := range diff.Dictionaries {
			if definitionDirection(change.Before.Name, change.After.Name) == want {
				count++
			}
		}
		return count
	}
}
func countFullText(count func(*difftypes.FullTextChanges) int) func(*difftypes.SchemaDiff) int {
	return func(diff *difftypes.SchemaDiff) int {
		if diff.FullText == nil {
			return 0
		}
		return count(diff.FullText)
	}
}
