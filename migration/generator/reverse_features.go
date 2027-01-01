package generator

import (
	"context"
	"fmt"
	"slices"
	"strconv"

	"ptah.run/catalog"
	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/objectidentity"
	"ptah.run/core/planext"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemacapture"
	"ptah.run/core/schemaext"
	"ptah.run/internal/objectlookup"
	"ptah.run/internal/sqlservercolumnchange"
)

// reverseFeatureChanges sends the accepted changes as one contextual batch.
// The host retains each assessment and applies complete owner projections only
// to its captured state; a desired document is not a post-execution snapshot.
//
// style is the statement style of the forward plan: an annotated plan drops some
// objects with CASCADE, and the owner of such a drop says what went with it.
func reverseFeatureChanges(ctx context.Context, forward, reverse *difftypes.SchemaDiff, dialect string, caps capability.Capabilities,
	style planext.StatementStyle, runtime Runtime,
) ([]schemaext.Reversal, error) {
	changes := slices.Clone(forward.FeatureChanges)
	for _, table := range forward.TablesModified {
		changes = append(changes, table.FeatureChanges...)
	}
	for _, view := range forward.ViewsModified {
		changes = append(changes, view.FeatureChanges...)
	}
	for _, view := range forward.MaterializedViewsModified {
		changes = append(changes, view.FeatureChanges...)
	}
	for _, routine := range forward.FunctionsModified {
		changes = append(changes, routine.FeatureChanges...)
	}
	recovery, err := runtime.ReverseChanges(ctx, schemaext.ReversalRequest{
		Target: dialect, Identifiers: forward.EffectiveIdentifierSemantics(dialect), Capabilities: caps, Changes: changes,
		CascadingDrops: style != planext.StatementStyleExact,
	})
	if err != nil {
		return nil, err
	}
	if len(recovery) != len(changes) {
		return nil, fmt.Errorf("%w: reversal returned an incomplete batch", schemaext.ErrInvalidValue)
	}
	for i := range changes {
		if recovery[i].Change.Subject != changes[i].Subject {
			return nil, fmt.Errorf("%w: reversal changed a captured subject", schemaext.ErrInvalidValue)
		}
	}
	objectContext, err := reverseObjectContext(ctx, forward.Features, recovery[:len(forward.FeatureChanges)], dialect, forward.CurrentDatabasePath, runtime)
	if err != nil {
		return nil, err
	}
	reverse.Features = objectContext
	offset := len(forward.FeatureChanges)
	reverse.FeatureChanges = reversedRecords(recovery[:offset])
	semantics := forward.EffectiveIdentifierSemantics(dialect)
	projected := make(map[string]schemacapture.TableObservation, len(forward.TablesModified))
	for i, table := range forward.TablesModified {
		count := len(table.FeatureChanges)
		results := recovery[offset : offset+count]
		reverse.TablesModified[i].FeatureChanges = renamedBack(reversedRecords(results), forward.IndexesRenamed, semantics)
		current, err := reverseFeatureTableState(ctx, forward, table, results, dialect, caps, runtime)
		if err != nil {
			return nil, err
		}
		reverse.TablesModified[i].Current = current
		// The rollback adds a CHECK the forward plan named back unnamed, as
		// the database before the change held it.
		reverse.TablesModified[i].ServerNamedChecks = sqlservercolumnchange.RestoredCheckNames(dialect, forward, table, semantics)
		projected[semantics.QualifiedTableIdentityKey(table.TableName)] = current
		offset += count
	}
	// A view's attached settings need no projected capture: the reverse entry
	// already carries the prior declaration, which a plain view is written
	// again from, and each reversed change of a materialized view states
	// whether undoing it replaces the view.
	for i, view := range forward.ViewsModified {
		count := len(view.FeatureChanges)
		reverse.ViewsModified[i].FeatureChanges = reversedRecords(recovery[offset : offset+count])
		offset += count
	}
	offset = reverseMaterializedViewSettings(forward, reverse, recovery, offset)
	// A routine's attached settings need no projected capture either: the
	// reverse entry carries the prior declaration, settings included, and the
	// reverse plan replaces the routine with it.
	for i, routine := range forward.FunctionsModified {
		count := len(routine.FeatureChanges)
		reverse.FunctionsModified[i].FeatureChanges = reversedRecords(recovery[offset : offset+count])
		offset += count
	}
	for _, observed := range forward.ObservedConstraintHosts {
		if current, found := projected[semantics.QualifiedTableIdentityKey(observed.Table.QualifiedName())]; found {
			// Both captures must include the same accepted column and feature
			// changes, without sharing mutable state between their consumers.
			reverse.ObservedConstraintHosts = append(reverse.ObservedConstraintHosts, current.Clone())
			continue
		}
		// A constraint-only rebuild needs the same projected operand as a
		// table change. A missing projection remains a missing capture and
		// the target planner refuses a rebuild that requires it.
		table := difftypes.TableDiff{TableName: observed.Table.QualifiedName(), Current: observed}
		current, err := reverseFeatureTableState(ctx, forward, table, nil, dialect, caps, runtime)
		if err != nil {
			return nil, err
		}
		reverse.ObservedConstraintHosts = append(reverse.ObservedConstraintHosts, current)
	}
	if err := projectCreatedTableRemovals(ctx, forward, reverse, dialect, caps, runtime); err != nil {
		return nil, err
	}
	return recovery, nil
}

// reverseMaterializedViewSettings gives each reverse entry of a materialized
// view its reversed changes, which begin at offset in recovery, and returns
// the offset after them.
//
// A view the forward plan keeps can have changes with no way back in place:
// their reversals carry no change, and their limitations say what stays. When
// nothing else is left to undo, the entry goes, because an entry without a
// change replaces the view and discards the rows the forward plan kept.
func reverseMaterializedViewSettings(forward, reverse *difftypes.SchemaDiff, recovery []schemaext.Reversal, offset int) int {
	kept := make([]difftypes.MaterializedViewDiff, 0, len(reverse.MaterializedViewsModified))
	for i, view := range forward.MaterializedViewsModified {
		results := recovery[offset : offset+len(view.FeatureChanges)]
		offset += len(view.FeatureChanges)
		entry := reverse.MaterializedViewsModified[i]
		entry.FeatureChanges = reversedRecords(results)
		if view.Replaces() {
			accountForViewReplacement(results)
		} else if len(entry.Changes) == 0 && len(entry.FeatureChanges) == 0 {
			continue
		}
		kept = append(kept, entry)
	}
	reverse.MaterializedViewsModified = kept
	return offset
}

// modelLabeler is a runtime that names an owner's model the way the owner's
// off-target policy does, such as "PostgreSQL extension"; *engine.Runtime is
// one.
type modelLabeler interface {
	Label(kind schemaext.Kind) (string, bool)
}

// recoveryNotes writes what the rollback of each owner change does and cannot
// undo. A subject is named as every other report names an owner's object:
// the owner's label, or the kind where the owner declares none, then
// [objectidentity.ID.Path]. A runtime that cannot answer for labels names
// every subject by its kind. An exact plan leaves out the line that only
// describes the rollback and keeps what it cannot undo.
func recoveryNotes(runtime Runtime, recovery []schemaext.Reversal, style planext.StatementStyle) []ast.Node {
	labeler, _ := runtime.(modelLabeler)
	var notes []ast.Node
	for _, result := range recovery {
		// Quote every external string: even a multiline subject must stay on
		// one SQL comment line on renderers that write CommentNode verbatim.
		subject := result.Change.Subject
		if style != planext.StatementStyleExact {
			notes = append(notes, ast.NewDescriptiveComment("Rollback of "+strconv.Quote(modelName(labeler, subject.Kind)+" "+subject.Path())+": "+
				strconv.Quote(result.Strategy)+"."))
		}
		for _, limitation := range result.Limitations {
			notes = append(notes, ast.NewComment("Recovery limit: "+strconv.Quote(limitation)))
		}
	}
	return notes
}

// modelName is the label the owner of kind declares, or the kind itself.
func modelName(labeler modelLabeler, kind objectidentity.Kind) string {
	if labeler != nil {
		if label, ok := labeler.Label(schemaext.Kind(kind)); ok {
			return label
		}
	}
	return string(kind)
}

// reversedRecords keeps the reverse changes that run a statement. A reversal
// without a change value has none to run; its limitations reach the notes.
func reversedRecords(recovery []schemaext.Reversal) []schemaext.ChangeRecord {
	var records []schemaext.ChangeRecord
	for _, result := range recovery {
		if result.Change.Value == nil {
			continue
		}
		records = append(records, result.Change)
	}
	return records
}

func reverseFeatureTableState(
	ctx context.Context, forward *difftypes.SchemaDiff, table difftypes.TableDiff,
	recovery []schemaext.Reversal, dialect string, caps capability.Capabilities, runtime Runtime,
) (schemacapture.TableObservation, error) {
	if !table.Current.HasTable() {
		if len(recovery) == 0 {
			return schemacapture.TableObservation{}, nil
		}
		return schemacapture.TableObservation{}, fmt.Errorf("cannot reverse features of %q without a captured table", table.TableName)
	}
	semantics := forward.EffectiveIdentifierSemantics(dialect)
	// A transition this host cannot project leaves the reverse without a
	// capture of the table, which is not the same as an unchanged one. The
	// reversed feature changes still go to their owners: an owner whose
	// reverse plan reads the captured table refuses one that has none, and
	// one that plans from the change alone, as a row-level TTL does, plans.
	// Refusing here instead lost the whole plan, forward included, for every
	// table feature change beside an RLS toggle or a trigger.
	if pendingTableProjection(forward, table, semantics) {
		return schemacapture.TableObservation{}, nil
	}
	current := table.Current.Clone()
	removedViews := forward.ViewsRemoved.Names()
	current.ColumnDependents = slices.DeleteFunc(current.ColumnDependents, func(dependent catalog.ColumnDependent) bool {
		return dependent.Kind == catalog.ColumnDependentSchemaBoundView && objectlookup.Contains(removedViews, dependent.Name, semantics)
	})
	columns, err := projectColumns(ctx, table, dialect, semantics, runtime)
	if err != nil {
		return schemacapture.TableObservation{}, err
	}
	current.Table.Columns = columns
	indexes, err := projectIndexes(ctx, forward, table.Current, dialect, semantics, runtime)
	if err != nil {
		return schemacapture.TableObservation{}, err
	}
	current.Indexes = indexes
	columnConstraints := addedColumnConstraints(table, dialect)
	constraints, err := projectConstraints(forward, table.Current, columnConstraints, semantics, dialect)
	if err != nil {
		return schemacapture.TableObservation{}, err
	}
	// A CHECK the server named that a SQL Server column change takes out of
	// the way comes back under a name Ptah gives it, which the rollback drops.
	sqlservercolumnchange.ProjectReleasedChecks(dialect, forward, table, constraints, semantics)
	current.Constraints = constraints
	current, unavailable, err := projectConstraintEffects(ctx, forward, table.Current, current, columnConstraints, dialect, caps, runtime)
	if err != nil {
		return schemacapture.TableObservation{}, err
	}
	// A target that cannot project the constraint effects leaves the reverse
	// without a capture too, for the reason a pending projection above does:
	// refusing here lost the whole plan, forward included, for every table
	// feature change beside a key constraint change on a target without a
	// projector, which is every target but PostgreSQL.
	if unavailable != "" {
		return schemacapture.TableObservation{}, nil
	}
	if table.CommentChange != nil {
		current.Table.Comment = table.CommentChange.Desired
	}
	if table.CollationChange != nil {
		current.Table.Collate = table.CollationChange.Desired
	}
	if len(recovery) == 0 {
		return current, nil
	}
	return projectTableFeatures(ctx, current, recovery, semantics, runtime.Codecs())
}

// replacedViewLimitation is what undoing a change to a replaced view cannot
// recover.
const replacedViewLimitation = "Replacing a materialized view restores its definition and settings but not the rows it held."

// accountForViewReplacement describes the reversal of changes to a view the
// forward plan replaces. The reverse plan replaces it again, whatever each
// owner would have done to the settings in place, so that is the strategy and
// the lost rows are a limitation (stokaro/ptah#4278).
//
// A change that itself replaces the view is left as its owner described it:
// the owner's reversal already says so and names what it cannot recover. A
// reversal that carries no change is one the owner cannot make in place. The
// replacement makes it, because the captured definition is without the
// setting, so what the owner said stays behind does not.
func accountForViewReplacement(results []schemaext.Reversal) {
	for i := range results {
		if schemaext.ReplacesOwner(results[i].Change.Value) {
			continue
		}
		if results[i].Change.Value == nil {
			results[i].Limitations = nil
		}
		results[i].Strategy = "replace the materialized view with its captured definition and settings"
		if !slices.Contains(results[i].Limitations, replacedViewLimitation) {
			results[i].Limitations = append(slices.Clone(results[i].Limitations), replacedViewLimitation)
		}
	}
}

// renamedBack names each reversed change of an index the forward plan renames
// by the name the index had. The forward plan renames an index before an owner
// step changes it, so a forward change names the index by its new name; the
// reverse plan renames it back first in the same way, so the step that undoes
// the change finds it under its old name.
func renamedBack(records []schemaext.ChangeRecord, renames []difftypes.IndexRename, semantics identifier.Semantics) []schemaext.ChangeRecord {
	builder := objectidentity.NewBuilder(semantics)
	for i, record := range records {
		if record.Subject.Kind != objectidentity.KindIndex {
			continue
		}
		for _, rename := range renames {
			if builder.Index(rename.TableName, rename.To).Key() == record.Subject.Key() {
				records[i].Subject = builder.Index(rename.TableName, rename.From)
				break
			}
		}
	}
	return records
}
