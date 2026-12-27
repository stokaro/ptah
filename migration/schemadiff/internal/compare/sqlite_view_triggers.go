package compare

import (
	"slices"

	"ptah.run/catalog"
	"ptah.run/core/coverage"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform/identifier"
)

// carryUndescribedViewTriggers gives a view replacement the definitions it
// would drop with the old view that the desired source omits.
func carryUndescribedViewTriggers(
	dialect string,
	semantics identifier.Semantics,
	cov Coverage,
	current []catalog.Trigger,
	diff *difftypes.SchemaDiff,
	paired []bool,
) {
	if !comparisonOf(dialect).ViewChangeDropsTriggers || len(diff.ViewsModified) == 0 || cov.Desired.IsZero() {
		return
	}
	views := make(map[string]bool, len(diff.ViewsModified))
	for _, view := range diff.ViewsModified {
		views[semantics.QualifiedTableIdentityKey(view.Desired.Name)] = true
	}

	var kept []catalog.Trigger
	for index, trigger := range current {
		if paired[index] || !views[semantics.QualifiedTableIdentityKey(trigger.QualifiedTable())] {
			continue
		}
		if !cov.describesRelationPart(coverage.Trigger, trigger.Schema, trigger.Table, trigger.Name, semantics) {
			kept = append(kept, trigger)
		}
	}
	diff.CurrentOutOfScope.Triggers = slices.Concat(diff.CurrentOutOfScope.Triggers, kept)
}
