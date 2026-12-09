package generator

import (
	"context"
	"slices"

	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/schemaext"
	"ptah.run/migration/planner"
)

// ownerAutocommitGroups are the standalone feature changes whose every planned
// statement runs outside a transaction, apart from the rest of a diff.
// Leading creates or changes an object, and runs before the transactional
// file, where the statements that use the object are. Trailing removes one,
// and runs after it, where the statements that used it were removed. Each is
// empty when the diff has no such change.
type ownerAutocommitGroups struct {
	leading, rest, trailing *difftypes.SchemaDiff
}

// splitOwnerAutocommitDiff moves out of diff each standalone feature change
// that its owner plans as statements a transaction must not hold, such as a
// SQL Server ALTER DATABASE ... ADD FILEGROUP, which the server refuses inside
// one (error 226).
//
// Each change is planned alone to learn what it takes, since only its owner
// knows. It moves when it plans at least one statement and every statement it
// plans requires running without a transaction; a change that mixes the two
// stays, and the refusal of an unsplittable mix still names it. The direction
// comes from the owner's own rating of the statements: a change any of whose
// statements is destructive removes something and trails, every other change
// leads.
func splitOwnerAutocommitDiff(ctx context.Context, runtime Runtime, full *BidirectionalSchemaPlan, diff *difftypes.SchemaDiff) (ownerAutocommitGroups, error) {
	groups := ownerAutocommitGroups{leading: featureOnlyDiff(diff, nil), rest: cloneSchemaDiff(diff), trailing: featureOnlyDiff(diff, nil)}
	groups.rest.FeatureChanges = nil
	for _, change := range diff.FeatureChanges {
		plan, err := bidirectionalSubplan(ctx, runtime, full, featureOnlyDiff(diff, []schemaext.ChangeRecord{change}))
		if err != nil {
			return ownerAutocommitGroups{}, err
		}
		nodes := plan.Forward.Nodes
		autocommit := len(nodes) > 0 && !slices.ContainsFunc(nodes, func(node ast.Node) bool {
			return !planner.NodeRequiresNoTransaction(full.Dialect, node) || len(ast.OwnerTransactions(node)) == 0
		})
		switch {
		case !autocommit:
			groups.rest.FeatureChanges = append(groups.rest.FeatureChanges, change)
		case slices.ContainsFunc(nodes, destructive):
			groups.trailing.FeatureChanges = append(groups.trailing.FeatureChanges, change)
		default:
			groups.leading.FeatureChanges = append(groups.leading.FeatureChanges, change)
		}
	}
	return groups, nil
}

// featureOnlyDiff is a diff that holds only changes, over the feature
// context and the identifier rules of diff.
func featureOnlyDiff(diff *difftypes.SchemaDiff, changes []schemaext.ChangeRecord) *difftypes.SchemaDiff {
	return &difftypes.SchemaDiff{
		IdentifierSemantics: cloneIdentifierSemantics(diff.IdentifierSemantics),
		TablePreparation:    cloneTablePreparation(diff.TablePreparation),
		Features:            diff.Features,
		CurrentDatabasePath: diff.CurrentDatabasePath,
		FeatureChanges:      slices.Clone(changes),
	}
}

// destructive reports an owner statement its owner rates destructive.
func destructive(node ast.Node) bool {
	statement, ok := node.(*ast.ExtensionStatement)
	if !ok || statement == nil {
		return false
	}
	rated, ok := statement.Payload.(schemaext.EffectSource)
	return ok && rated.Effect().Impact == schemaext.Destructive
}
