package generator

import (
	"context"
	"fmt"

	"ptah.run/core/difftypes"
	"ptah.run/internal/txrequire"
)

// MigrationPlanPart is one migration and the rollback for that migration.
type MigrationPlanPart struct {
	NameSuffix string
	Plan       *BidirectionalSchemaPlan
}

// SplitMigrationOptions selects how to group autocommit statements.
type SplitMigrationOptions struct {
	// SingleStatementAutocommit separates concurrent indexes for a layout
	// that runs unwrapped migrations only when they hold one statement.
	SingleStatementAutocommit bool
}

// SplitMigrationPlan places independently reversible changes from a plan in
// their execution order.
func SplitMigrationPlan(
	ctx context.Context,
	runtime Runtime,
	full *BidirectionalSchemaPlan,
	opts SplitMigrationOptions,
) ([]MigrationPlanPart, error) {
	if full == nil || full.Forward.Diff == nil {
		return nil, fmt.Errorf("split migration plan: a bidirectional schema plan is required")
	}
	nodes := splitNoTransactionNodes(full.Dialect, full.Forward.Nodes)
	if len(nodes.noTransaction) == 0 || len(nodes.transactional) == 0 && !opts.SingleStatementAutocommit {
		return []MigrationPlanPart{{Plan: full}}, nil
	}
	if err := refuseSplitDeclaredRenames(full.Forward.Diff); err != nil {
		return nil, err
	}
	if len(nodes.transactional) > 0 && containsUnsplittableNoTransactionNode(nodes.noTransaction) {
		return nil, txrequire.UnsplittableMixError(nodes.noTransaction)
	}
	groups := migrationDiffGroups(full, full.Forward.Diff)
	if opts.SingleStatementAutocommit {
		groups = splitMigrationIndexGroups(groups)
	}
	parts := make([]MigrationPlanPart, 0, len(groups))
	for _, group := range groups {
		if !group.diff.HasChanges() {
			continue
		}
		part, err := bidirectionalSubplan(ctx, runtime, full, group.diff)
		if err != nil {
			return nil, fmt.Errorf("plan migration part %s: %w", group.suffix, err)
		}
		if len(part.Forward.Nodes) > 0 {
			parts = append(parts, MigrationPlanPart{NameSuffix: group.suffix, Plan: part})
		}
	}
	if len(parts) == 1 {
		parts[0].NameSuffix = ""
	} else if len(nodes.transactional) == 0 {
		for i := range parts {
			parts[i].NameSuffix = fmt.Sprintf("_%d", i+1)
		}
	}
	return parts, nil
}

type migrationDiffGroup struct {
	diff   *difftypes.SchemaDiff
	suffix string
}

func migrationDiffGroups(full *BidirectionalSchemaPlan, diff *difftypes.SchemaDiff) []migrationDiffGroup {
	enums := splitEnumValueAdditionDiff(diff)
	indexes := splitConcurrentIndexDiff(enums.transactional, full.Forward.ConcurrentIndexRefs, full.Forward.ConcurrentIndexDropRefs)
	validations := splitConstraintValidationDiff(indexes.transactional)
	return []migrationDiffGroup{
		{enums.noTransaction, "_enum_values"},
		{validations.transactional, "_transactional"},
		{indexes.noTransaction, "_concurrent_indexes"},
		{validations.noTransaction, "_constraint_validations"},
	}
}

func splitMigrationIndexGroups(groups []migrationDiffGroup) []migrationDiffGroup {
	var split []migrationDiffGroup
	for _, group := range groups {
		if group.suffix != "_concurrent_indexes" {
			split = append(split, group)
			continue
		}
		index := 0
		add := func(diff *difftypes.SchemaDiff) {
			index++
			split = append(split, migrationDiffGroup{diff, fmt.Sprintf("%s_%d", group.suffix, index)})
		}
		for _, removed := range group.diff.IndexRemovals() {
			diff := &difftypes.SchemaDiff{IdentifierSemantics: group.diff.IdentifierSemantics}
			diff.SetIndexRemovals([]difftypes.IndexRef{removed})
			add(diff)
		}
		for _, added := range group.diff.IndexesAdded {
			diff := &difftypes.SchemaDiff{IdentifierSemantics: group.diff.IdentifierSemantics}
			diff.SetIndexAdditions(difftypes.IndexChanges{added})
			add(diff)
		}
		if index == 1 {
			split[len(split)-1].suffix = group.suffix
		}
	}
	return split
}
