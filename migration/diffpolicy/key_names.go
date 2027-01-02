package diffpolicy

import (
	"slices"
	"strings"

	"ptah.run/core/difftypes"
	"ptah.run/core/planext"
	"ptah.run/core/platform"
	"ptah.run/internal/constraintscope"
)

// keepKeyNames leaves out the in-place rename of each primary key to a name that a
// constraint of a kept table holds, where the server takes a constraint's name once
// in a schema. The dropped table was to free the name, so the rename cannot run
// while the table stays, and it is planned again once the table is gone.
func keepKeyNames(diff *difftypes.SchemaDiff, kept difftypes.TableRemovals, dialect string, skipped []SkippedChange) []SkippedChange {
	described, _ := platform.Lookup(dialect)
	semantics := diff.EffectiveIdentifierSemantics(dialect)
	held := make(map[difftypes.ConstraintIdentity]bool)
	for _, table := range kept {
		for _, constraint := range table.Current.Constraints {
			if constraintscope.SharesKeyNames(described, constraint.Type) || described.Comparison.SharedObjectNamespace.Constraints {
				held[constraintscope.InSchema(constraintscope.Identity(semantics, table.Name, constraint.Name))] = true
			}
		}
	}
	stays := make(map[difftypes.ConstraintIdentity]bool)
	// A key that keeps its name holds it against the next one of a chain.
	for left := -1; left != len(stays); {
		left = len(stays)
		diff.ConstraintsAdded = slices.DeleteFunc(slices.Clone(diff.ConstraintsAdded), func(add difftypes.ConstraintAdditionInfo) bool {
			if !constraintscope.PrimaryKeyRename(add) || !held[constraintscope.InSchema(constraintscope.Identity(semantics, add.TableName, add.Name))] {
				return false
			}
			old := constraintscope.Identity(semantics, add.TableName, add.RenamedFrom)
			stays[old], held[constraintscope.InSchema(old)] = true, true
			skipped = append(skipped, SkippedChange{
				Kind: "RENAME CONSTRAINT", Object: add.RenamedFrom + " TO " + add.Name + " on " + add.TableName, Cause: planext.DropTable,
			})
			return true
		})
	}
	if len(stays) == 0 {
		return skipped
	}
	diff.ConstraintsRemoved = slices.DeleteFunc(slices.Clone(diff.ConstraintsRemoved), func(removal difftypes.ConstraintRemovalInfo) bool {
		return strings.EqualFold(removal.Type, "PRIMARY KEY") && stays[constraintscope.Identity(semantics, removal.TableName, removal.Name)]
	})
	return skipped
}
