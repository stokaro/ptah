package generator

// Reversing enum changes. A domain, a composite type and a range belong to
// their owners, which reverse them.

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/internal/enumrebuild"
)

// reverseEnumDiffs reverses enum modifications for down migrations. The
// columns a rollback converts reach it as type changes of their tables; see
// [withRollbackConversions].
func reverseEnumDiffs(enumDiffs []difftypes.EnumDiff) []difftypes.EnumDiff {
	reversed := make([]difftypes.EnumDiff, len(enumDiffs))
	for i, enumDiff := range enumDiffs {
		reversed[i] = enumDiff.Reverse()
	}
	return reversed
}

// enumPlans are the two readings of a diff its enum changes need.
type enumPlans struct {
	// forward is the diff the migration runs, and reversible the one its
	// rollback reverses.
	forward, reversible *difftypes.SchemaDiff
	// notes say what the rollback leaves.
	notes []ast.Node
}

// withRollbackConversions reads diff for both directions. The rollback creates
// an enum again where the change adds a value: PostgreSQL has no statement that
// removes one, so the rollback converts columns the change itself leaves alone.
//
// An added value stays where something that cannot be converted uses the enum,
// and the notes say so: the change is one the server takes, and a rollback that
// names what it leaves is of more use than no migration at all. The value that
// stays is one nothing in the database the rollback restores holds. The change
// then finds it in place when it runs again, so it is marked; see
// [difftypes.EnumDiff.AddedValuesStay].
func withRollbackConversions(diff *difftypes.SchemaDiff, target enumrebuild.Target) (enumPlans, error) {
	var notes []ast.Node
	marked, result := *diff, *diff
	marked.EnumsModified, result.EnumsModified = slices.Clone(diff.EnumsModified), nil
	for i, enum := range diff.EnumsModified {
		if enum.KeepsOrder() {
			// The change leaves this order, so the rollback has none to take back.
			enum.Reordered = false
		}
		var blockers []string
		if !enum.Rebuilds() && len(enum.ValuesAdded) > 0 {
			var err error
			if blockers, err = enumrebuild.Blockers(diff, enum, target); err != nil {
				return enumPlans{}, err
			}
		}
		if len(blockers) == 0 {
			result.EnumsModified = append(result.EnumsModified, enum)
			continue
		}
		marked.EnumsModified[i].AddedValuesStay = true
		notes = append(notes, ast.NewComment(fmt.Sprintf(
			"WARNING: this rollback leaves the values [%s] in enum %s. Removing a value creates the type again, and PostgreSQL has no statement that gives these the new type: %s",
			strings.Join(enum.ValuesAdded, ", "), enum.EnumName, strings.Join(blockers, ", "))))
	}
	return enumPlans{
		forward: &marked, notes: notes,
		reversible: enumrebuild.WithConversions(&result, func(enum difftypes.EnumDiff) bool { return enum.Reverse().Rebuilds() }, target.Semantics),
	}, nil
}

// enumDropLimits says what the rollback does not bring back of each enum the
// forward plan drops with CASCADE. The plan changes or removes every column it
// knows of before the drop, so CASCADE takes only what the comparison did not
// see, such as a column of a table it leaves out, and nobody else would name the
// loss. The sentence is the one the owner of the other user types writes.
func enumDropLimits(diff *difftypes.SchemaDiff, forward []ast.Node) []ast.Node {
	cascading := make(map[string]bool)
	for _, node := range forward {
		if drop, ok := node.(*ast.DropTypeNode); ok && drop.Cascade {
			cascading[drop.Name] = true
		}
	}
	var notes []ast.Node
	for _, enum := range diff.EnumsRemoved {
		if cascading[enum.QualifiedName()] {
			notes = append(notes, ast.NewComment("Recovery limit: "+strconv.Quote(fmt.Sprintf(
				"The columns and other objects that the drop of enum %s removed with CASCADE are not created again, "+
					"and the values of those columns are not restored.", enum.QualifiedName()))))
		}
	}
	return notes
}
