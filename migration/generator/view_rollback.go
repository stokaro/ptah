package generator

import (
	"fmt"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/objectidentity"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/internal/tableidentity"
	"ptah.run/internal/viewcapture"
)

// refuseUnrestorableViews refuses the removal of a view, plain or materialized,
// whose inverse would recreate the view without a setting the read could not
// capture. A view's query does not establish its settings: neither a ClickHouse
// sorting key or TO target nor the account the view runs as can be restored
// from it. The comparison protects replacements; this boundary protects the
// inverse of a removal before either file is written. A retained view's unread
// settings do not affect another view's rollback.
func refuseUnrestorableViews(
	diff *difftypes.SchemaDiff,
	current *catalog.Database,
	dialect string,
	runtime schemaext.TargetResolver,
) error {
	if err := refuseIncompleteViewRollback(diff, current, dialect); err != nil {
		return err
	}
	if len(diff.ViewsRemoved)+len(diff.MaterializedViewsRemoved) == 0 || current.FeatureCoverage.IsZero() {
		return nil
	}
	selected, err := runtime.ResolveTarget(dialect)
	if err != nil {
		return err
	}
	semantics := diff.EffectiveIdentifierSemantics(dialect)
	coverage, err := tableidentity.BindComparisonCoverage(current.FeatureCoverage, selected, semantics)
	if err != nil {
		return fmt.Errorf("capture view rollback settings: %w", err)
	}
	identities := objectidentity.NewBuilder(semantics)
	removed := make([]objectidentity.ID, 0, len(diff.ViewsRemoved)+len(diff.MaterializedViewsRemoved))
	for _, removal := range diff.ViewsRemoved {
		removed = append(removed, identities.SchemaScoped(objectidentity.KindView, removal.Name))
	}
	for _, removal := range diff.MaterializedViewsRemoved {
		removed = append(removed, identities.SchemaScoped(objectidentity.KindMatView, removal.Name))
	}
	for _, view := range removed {
		unread := viewcapture.UnreadSettings(coverage, view)
		if len(unread) == 0 {
			continue
		}
		record := unread[0]
		return fmt.Errorf("%w: cannot plan the rollback of removing %s: its %q could not be captured (%s); "+
			"restoring it would omit that setting. Keep the view or write migration SQL that restores its complete definition",
			ptaherr.ErrUnsupportedFeature, view, record.Kind, record.Knowledge.Reason)
	}
	return nil
}

// refuseIncompleteViewRollback checks every view a rollback would recreate
// against the catalog's records of incomplete definitions.
func refuseIncompleteViewRollback(diff *difftypes.SchemaDiff, current *catalog.Database, dialect string) error {
	if len(current.UnmodeledObjects) == 0 {
		return nil
	}
	ids := objectidentity.NewBuilder(diff.EffectiveIdentifierSemantics(dialect))
	recreated := make(map[objectidentity.Key]bool)
	record := func(kind objectidentity.Kind, name string) {
		recreated[ids.SchemaScoped(kind, name).Key()] = true
	}
	for _, view := range diff.ViewsRemoved {
		record(objectidentity.KindView, view.Name)
	}
	for _, view := range diff.ViewsModified {
		record(objectidentity.KindView, view.ViewName)
	}
	for _, view := range diff.MaterializedViewsRemoved {
		record(objectidentity.KindMatView, view.Name)
	}
	for _, view := range diff.MaterializedViewsModified {
		if view.Replaces() {
			record(objectidentity.KindMatView, view.ViewName)
		}
	}
	for _, object := range current.UnmodeledObjects {
		if !object.DefinitionIncomplete {
			continue
		}
		view := ids.SchemaScopedParts(objectidentity.Kind(object.Kind), object.Schema, object.Name)
		if recreated[view.Key()] {
			return fmt.Errorf("%w: cannot plan the rollback of %s: %s", ptaherr.ErrUnsupportedFeature, view, object.Reason)
		}
	}
	return nil
}
