package compare

import (
	"slices"

	"ptah.run/catalog"
	"ptah.run/core/coverage"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
)

// carryUndescribedSQLiteViewTriggers gives a view replacement the definitions
// that SQLite would drop with the old view and the desired source omits.
func carryUndescribedSQLiteViewTriggers(
	dialect string,
	semantics identifier.Semantics,
	cov Coverage,
	current []catalog.Trigger,
	diff *difftypes.SchemaDiff,
	paired []bool,
) {
	if dialect != platform.SQLite || len(diff.ViewsModified) == 0 || cov.Desired.IsZero() {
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
