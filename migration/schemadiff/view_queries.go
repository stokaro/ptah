package schemadiff

import (
	"context"
	"fmt"

	"ptah.run/catalog"
	"ptah.run/config"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemacomparison"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/migration/schemadiff/internal/compare"
)

// viewLikeComparison is what [compareViewLikes] reads: both sides, the diff
// it adds to, the comparison's options, identifier rules and capabilities,
// the target's rules, and the changes the feature comparison reported.
type viewLikeComparison struct {
	desired   *schemamodel.Database
	database  *catalog.Database
	diff      *difftypes.SchemaDiff
	opts      *config.CompareOptions
	semantics identifier.Semantics
	caps      capability.Capabilities
	rules     schemacomparison.Rules
	changes   []schemaext.ChangeRecord
}

// compareViewLikes compares the views and the materialized views of both
// sides, their queries by the rule [decideViewQueries] returns, and attaches
// the changes of their attached settings the feature comparison reported.
func compareViewLikes(ctx context.Context, comparison viewLikeComparison) error {
	views, err := decideViewQueries(ctx, comparison.rules, comparison.desired, comparison.database, comparison.opts.Dialect, comparison.semantics, comparison.caps)
	if err != nil {
		return err
	}
	session := compare.ViewSession{CharacterSet: comparison.opts.ConnectionCharacterSet, Collation: comparison.opts.ConnectionCollation}
	compare.ViewsWithSemantics(comparison.desired, comparison.database, comparison.diff, comparison.opts.Dialect, comparison.semantics,
		comparison.opts.ViewBodies, session, views)
	compare.MaterializedViewsWithSemantics(comparison.desired, comparison.database, comparison.diff, comparison.opts.Dialect, comparison.semantics,
		comparison.opts.ViewBodies, session, views)
	comparison.diff.CurrentOwners = compare.CurrentOwners(comparison.database, comparison.opts.Dialect)
	if err := attachViewChanges(comparison.diff, comparison.desired, comparison.database, comparison.changes, comparison.semantics); err != nil {
		return err
	}
	return attachMaterializedViewChanges(comparison.diff, comparison.desired, comparison.database, comparison.changes, comparison.semantics)
}

// decideViewQueries returns the view rule the comparison of views and
// materialized views reads. A target that decides view queries itself
// ([schemacomparison.Rules.ViewQueries]) is asked about every query the
// comparison pairs, in one batch, with the columns of every declared table,
// and the comparison then reads its answers: a held view whose query the
// target calls equivalent stays, and one it calls different is replaced,
// whatever the shared reading of the two texts says. A pair the target
// leaves undecided is read as the texts read for a target with no view
// rules. Any other target keeps its own rule, nil where it registers none.
func decideViewQueries(
	ctx context.Context,
	rules schemacomparison.Rules,
	desired *schemamodel.Database,
	database *catalog.Database,
	dialect string,
	semantics identifier.Semantics,
	caps capability.Capabilities,
) (schemacomparison.Views, error) {
	if rules.ViewQueries == nil {
		return rules.Views, nil
	}
	pairs := compare.ViewQueryPairs(desired, database, dialect, semantics)
	if len(pairs) == 0 {
		return compare.AnsweredViewQueries(nil, nil, dialect), nil
	}
	answers, err := rules.ViewQueries.EquivalentViewQueries(ctx, schemacomparison.ViewQueriesRequest{
		Target: dialect, Identifiers: semantics, Capabilities: caps, Pairs: pairs, Columns: declaredColumns(desired, semantics),
	})
	if err != nil {
		return nil, fmt.Errorf("compare schemas: %w", err)
	}
	if len(answers) != len(pairs) {
		return nil, fmt.Errorf("compare schemas: the target answered %d of %d view query comparisons", len(answers), len(pairs))
	}
	return compare.AnsweredViewQueries(pairs, answers, dialect), nil
}
