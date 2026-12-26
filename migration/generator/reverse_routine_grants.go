package generator

import (
	"cmp"
	"slices"
	"strings"

	"ptah.run/core/difftypes"
	"ptah.run/core/platform/identifier"
	"ptah.run/internal/routineargs"
)

// routineGrantSnapshotsForRollback carries the privileges the rollback must
// restore under the overload identity it will replace. After g(integer) has
// become g(bigint), the reverse planner looks up g(bigint), but must restore
// the privileges read from g(integer), before any declared grant changes.
// Other objects keep their original snapshots.
func routineGrantSnapshotsForRollback(diff *difftypes.SchemaDiff, semantics identifier.Semantics) []difftypes.GrantRef {
	grants := slices.Clone(diff.CurrentGrants)
	for i, grant := range grants {
		switch strings.ToUpper(grant.ObjectType) {
		case "FUNCTION", "PROCEDURE", "ROUTINE":
		default:
			continue
		}
		for _, change := range diff.FunctionsModified {
			if !retypesOverload(change, grant.ObjectName, grant.Arguments, semantics) {
				continue
			}
			grants[i].ObjectName = change.FunctionName
			grants[i].Arguments = routineargs.InputTypes(change.Desired.Parameters)
			break
		}
	}
	return grants
}

// retypesOverload reports whether change gives other arguments to the overload
// the database held as name with arguments.
func retypesOverload(change difftypes.FunctionDiff, name, arguments string, semantics identifier.Semantics) bool {
	_, parametersChanged := change.Changes["parameters"]
	return parametersChanged && change.CurrentSignature != nil &&
		semantics.QualifiedTableIdentityKey(name) == semantics.QualifiedTableIdentityKey(cmp.Or(change.CurrentName, change.FunctionName)) &&
		routineargs.InputTypes(arguments) == routineargs.InputTypes(*change.CurrentSignature)
}
