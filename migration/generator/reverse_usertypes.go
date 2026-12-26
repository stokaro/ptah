package generator

// Reversing enum changes. A domain, a composite type and a range belong to
// their owners, which reverse them.

import (
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform/identifier"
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

// withRollbackConversions is forward, as its rollback reverses it: with the
// columns converted of every enum the rollback creates again. A value the
// forward change adds is one the rollback removes, which PostgreSQL has no
// statement for, so the rollback converts columns the forward change leaves
// alone.
//
// An added value stays where something that cannot be converted uses the enum,
// and notes says so: the forward change is one the server takes, and a rollback
// that names what it leaves is of more use than no migration at all. The value
// that stays is one nothing in the database the rollback restores holds.
func withRollbackConversions(forward *difftypes.SchemaDiff, semantics identifier.Semantics) (reversible *difftypes.SchemaDiff, notes []ast.Node) {
	result := *forward
	result.EnumsModified = slices.DeleteFunc(slices.Clone(forward.EnumsModified), func(enum difftypes.EnumDiff) bool {
		if enum.Rebuilds() || len(enum.ValuesAdded) == 0 {
			return false
		}
		if enum.RebuildMayChangeAccess {
			notes = append(notes, ast.NewComment(fmt.Sprintf(
				"WARNING: this rollback leaves the values [%s] in enum %s. Creating the type again could change its owner or privileges.",
				strings.Join(enum.ValuesAdded, ", "), enum.EnumName)))
			return true
		}
		blockers := enumrebuild.Blockers(forward, enum, semantics)
		if len(blockers) == 0 {
			return false
		}
		notes = append(notes, ast.NewComment(fmt.Sprintf(
			"WARNING: this rollback leaves the values [%s] in enum %s. Removing a value creates the type again, and PostgreSQL has no statement that gives these the new type: %s",
			strings.Join(enum.ValuesAdded, ", "), enum.EnumName, strings.Join(blockers, ", "))))
		return true
	})
	return enumrebuild.WithConversions(&result, func(enum difftypes.EnumDiff) bool { return enum.Reverse().Rebuilds() }, semantics), notes
}
