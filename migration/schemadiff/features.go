package schemadiff

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/config"
	"ptah.run/core/difftypes"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemacapture"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/droppedviews"
	"ptah.run/internal/routineidentity"
	"ptah.run/internal/tableidentity"
	"ptah.run/internal/viewcapture"
	"ptah.run/migration/internal/identifiervalidation"
)

func comparisonIdentifiers(desired *schemamodel.Database, current *catalog.Database, opts *config.CompareOptions) (identifier.Semantics, error) {
	semantics := identifier.ForDialect(opts.Dialect)
	if opts.IdentifierSemantics == nil {
		return semantics, nil
	}
	candidate := opts.IdentifierSemantics.Normalize(opts.Dialect)
	if !opts.IdentifierSemantics.IsZero() && !opts.IdentifierSemantics.Equal(candidate) {
		return identifier.Semantics{}, fmt.Errorf("%w: invalid identifier semantics snapshot", ptaherr.ErrInvalidSchemaDiff)
	}
	if err := identifiervalidation.ValidateCoverage(candidate, collectIdentifierNames(desired, current, candidate.DefaultSchema, opts.Dialect)); err != nil {
		return identifier.Semantics{}, err
	}
	if err := identifiervalidation.ValidateTarget(desired, opts.Dialect, candidate); err != nil {
		return identifier.Semantics{}, err
	}
	return candidate, nil
}

// compareEffectiveFeatures compares the owned features and returns the result
// with the desired state the owners made effective, such as an observed
// setting a source that cannot describe it leaves unmanaged.
func compareEffectiveFeatures(ctx context.Context, desired *schemamodel.Database, current *catalog.Database, target string,
	semantics identifier.Semantics, caps capability.Capabilities, parents []schemaext.ParentState, opts *config.CompareOptions,
	runtime schemaext.ComparisonRuntime,
) (schemaext.ComparisonResult, *schemamodel.Database, error) {
	result, err := compareFeatures(ctx, desired, current, target, semantics, caps, parents, opts, runtime)
	if err != nil {
		return schemaext.ComparisonResult{}, nil, err
	}
	effective, err := effectiveFeatureState(desired, result.Desired, target, semantics)
	if err != nil {
		return schemaext.ComparisonResult{}, nil, err
	}
	return result, effective, nil
}

// compareFeatures hands both sides' feature state to the runtime, with the
// context an owner may need: each side's not-described record, the
// exclusions the options configure, and the columns the desired schema
// declares.
func compareFeatures(ctx context.Context, desired *schemamodel.Database, current *catalog.Database, target string,
	semantics identifier.Semantics, caps capability.Capabilities, parents []schemaext.ParentState, opts *config.CompareOptions,
	runtime schemaext.ComparisonRuntime,
) (schemaext.ComparisonResult, error) {
	requests := opts.FeatureRequests
	declared, observed, err := captureFeatureStates(desired, current, target, semantics)
	if err != nil {
		return schemaext.ComparisonResult{}, err
	}
	declared.Coverage, err = namedFeatureSchemaLimits(declared, observed, desired.NotDescribed)
	if err != nil {
		return schemaext.ComparisonResult{}, err
	}
	observed.Coverage, err = namedFeatureSchemaLimits(observed, declared, current.NotDescribed)
	if err != nil {
		return schemaext.ComparisonResult{}, err
	}
	if target == "" {
		// Without a target no owner can compare anything, so any owner value,
		// any limit a source recorded about one subject, and any change the
		// caller asks for is refused. A kind-level knowledge claim with no
		// value on either side is not: a read records what it knows about a
		// model even when it found none, and with nothing declared and nothing
		// found there is nothing to compare. A schema that uses no owner model
		// compares as it did before the model had an owner.
		if declared.Objects.Len() != 0 || observed.Objects.Len() != 0 || len(declared.Facets) != 0 || len(observed.Facets) != 0 ||
			len(declared.Coverage.SubjectRecords()) != 0 || len(observed.Coverage.SubjectRecords()) != 0 || len(requests) != 0 {
			return schemaext.ComparisonResult{}, fmt.Errorf("%w: feature comparison requires an explicit target", ptaherr.ErrUnsupportedDialect)
		}
		return schemaext.ComparisonResult{Complete: true, Desired: declared}, nil
	}
	declaredConstraints, observedConstraints, err := comparisonConstraintContexts(desired, current, target, semantics)
	if err != nil {
		return schemaext.ComparisonResult{}, err
	}
	refs, err := declarationReferences(desired, current)
	if err != nil {
		return schemaext.ComparisonResult{}, err
	}
	result, err := runtime.CompareFeatures(ctx, schemaext.ComparisonRequest{Target: target, Identifiers: semantics, Capabilities: caps,
		Desired: declared, Current: observed, Owners: parents, Requests: requests, DeclaredRelations: declaredRelations(desired, target, semantics),
		DatabasePath: current.DatabasePath, DesiredLimits: desired.NotDescribed, CurrentLimits: current.NotDescribed,
		Exclusions: opts.Exclusions(), DeclaredColumns: declaredColumns(desired, semantics), References: refs,
		DeclaredRoles:      declaredRoles(desired, semantics),
		DesiredConstraints: declaredConstraints, CurrentConstraints: observedConstraints,
		DesiredOrigin: opts.DesiredOrigin, CurrentOrigin: opts.CurrentOrigin})
	if err != nil {
		return schemaext.ComparisonResult{}, err
	}
	if !result.Complete {
		return schemaext.ComparisonResult{}, fmt.Errorf("%w: feature comparison did not complete", schemaext.ErrInvalidValue)
	}
	return result, ctx.Err()
}

// declaredColumns lists the columns the desired schema declares on its
// tables, under the comparison's identifier rules. The comparison has folded
// embedded fields into the desired schema it holds by now, so they are among
// its fields.
func declaredColumns(desired *schemamodel.Database, semantics identifier.Semantics) []schemaext.DeclaredColumn {
	builder := objectidentity.NewBuilder(semantics)
	tables := make(map[string]objectidentity.ID, len(desired.Tables))
	for _, table := range desired.Tables {
		tables[table.StructName] = builder.TableParts(table.Schema, table.Name)
	}
	var columns []schemaext.DeclaredColumn
	for _, field := range desired.Fields {
		if table, found := tables[field.StructName]; found {
			columns = append(columns, schemaext.DeclaredColumn{Table: table, Name: field.Name, Type: field.Type})
		}
	}
	return columns
}

// declaredRoles captures the common roles the desired schema manages. Owners
// use this authority without receiving the common schema or reading the server.
func declaredRoles(desired *schemamodel.Database, semantics identifier.Semantics) []objectidentity.ID {
	builder := objectidentity.NewBuilder(semantics)
	var roles []objectidentity.ID
	for _, role := range desired.Roles {
		ref := builder.Role(role.Name)
		if ref.Name.Source != "" && ref.Name.Normalized != "" {
			roles = append(roles, ref)
		}
	}
	return roles
}

// declaredRelations names the tables, views and materialized views the
// desired schema declares, each identity's kind saying which, for owners
// whose objects share their namespace or reference a relation. A table has
// the identity its comparison parent has.
func declaredRelations(desired *schemamodel.Database, target string, semantics identifier.Semantics) []objectidentity.ID {
	builder := objectidentity.NewBuilder(semantics)
	relations := make([]objectidentity.ID, 0, len(desired.Tables)+len(desired.Views)+len(desired.MaterializedViews))
	for _, table := range desired.Tables {
		if ref := tableidentity.Subject(table.Schema, table.Name, target, semantics); ref.Name.Source != "" && ref.Name.Normalized != "" {
			relations = append(relations, ref)
		}
	}
	relation := func(kind objectidentity.Kind, name string) {
		ref := builder.Table(name)
		if ref.Name.Source == "" || ref.Name.Normalized == "" {
			return
		}
		ref.Kind = kind
		relations = append(relations, ref)
	}
	for _, view := range desired.Views {
		relation(objectidentity.KindView, view.Name)
	}
	for _, view := range desired.MaterializedViews {
		relation(objectidentity.KindMatView, view.Name)
	}
	return relations
}

func featureParents(desired *schemamodel.Database, current *catalog.Database, target string, semantics identifier.Semantics) ([]schemaext.ParentState, error) {
	parents, err := declaredParents(desired, target, semantics)
	if err != nil {
		return nil, err
	}
	return withObservedParents(parents, current, target, semantics)
}

// declaredParents returns the declared owners of feature values, keyed by
// identity, and refuses a nameless or repeated one.
func declaredParents(desired *schemamodel.Database, target string, semantics identifier.Semantics) (map[objectidentity.Key]schemaext.ParentState, error) {
	declared, err := declaredFacetSlots(desired, target, semantics)
	if err != nil {
		return nil, err
	}
	parents := make(map[objectidentity.Key]schemaext.ParentState)
	for _, slot := range declared {
		ref := slot.subject
		if ref.Name.Source == "" || ref.Name.Normalized == "" {
			return nil, &RefusalError{cause: fmt.Errorf("%w: desired %s requires a name", ptaherr.ErrInvalidSchemaDiff, ref.Kind)}
		}
		if parents[ref.Key()].Desired {
			return nil, fmt.Errorf("%w: duplicate desired owner identity %s", ptaherr.ErrInvalidSchemaDiff, ref)
		}
		parents[ref.Key()] = schemaext.ParentState{Subject: ref, Desired: true}
	}
	return parents, nil
}

// withObservedParents adds the owners current holds to the declared ones,
// which it consumes, and returns them in identity order.
func withObservedParents(parents map[objectidentity.Key]schemaext.ParentState, current *catalog.Database, target string,
	semantics identifier.Semantics,
) ([]schemaext.ParentState, error) {
	for _, slot := range observedFacetSlots(current, target, semantics) {
		ref := slot.subject
		parent, found := parents[ref.Key()]
		if parent.Current {
			return nil, fmt.Errorf("%w: duplicate current owner identity %s", ptaherr.ErrInvalidSchemaDiff, ref)
		}
		if !found {
			parent.Subject = ref
		}
		parent.Current = true
		parents[ref.Key()] = parent
	}
	result := slices.Collect(maps.Values(parents))
	slices.SortFunc(result, func(a, b schemaext.ParentState) int { return schemaext.CompareRefs(a.Subject, b.Subject) })
	return result, nil
}

// withoutDroppedRelationObjects leaves out of undecided each object of a kind
// that outlives its parent, below a view or materialized view the plan drops
// for good and leaves its name to no view. The target keeps such an object
// bound to the relation's name, and its planner drops the object together
// with the relation; [droppedviews.Vacated] is the one answer to which
// relations those are. Every other undecided object stays.
func withoutDroppedRelationObjects(undecided []schemaext.UndecidedChange, diff *difftypes.SchemaDiff, outlives func(schemaext.Kind) bool, semantics identifier.Semantics) []schemaext.UndecidedChange {
	gone := droppedviews.Vacated(diff, semantics)
	if len(gone) == 0 {
		return undecided
	}
	return slices.DeleteFunc(slices.Clone(undecided), func(change schemaext.UndecidedChange) bool {
		return outlives(change.Kind) && droppedviews.Below(gone, change.Subject, semantics)
	})
}

// parentOutliver is the part of a runtime that says which kinds a target keeps
// past their table; *engine.Runtime is one (see
// [ptah.run/engine.Runtime.OutlivesParent]).
type parentOutliver interface {
	OutlivesParent(target string, kind schemaext.Kind) bool
}

// outlivingKinds reports, for target, whether a kind's objects outlive their
// table. A runtime that cannot say keeps every kind bound to its table, so a
// change below a table no side holds is refused rather than planned alone.
func outlivingKinds(runtime any, target string) func(schemaext.Kind) bool {
	outliver, ok := runtime.(parentOutliver)
	return func(kind schemaext.Kind) bool { return ok && outliver.OutlivesParent(target, kind) }
}

// changePlanner is the part of a runtime that says which change kinds a
// target's planning services plan; *engine.Runtime is one (see
// [ptah.run/engine.Runtime.PlansChange]).
type changePlanner interface {
	PlansChange(target string, kind schemaext.Kind) bool
}

// plannedChanges reports, for target, whether a planning service plans a
// change kind. A runtime that cannot say plans none, so a change that
// replaces its object is refused unless the object is a materialized view or
// a routine.
func plannedChanges(runtime any, target string) func(schemaext.Kind) bool {
	planner, ok := runtime.(changePlanner)
	return func(kind schemaext.Kind) bool { return ok && planner.PlansChange(target, kind) }
}

// refuseHostReplacement refuses a change that asks the host to replace the
// object it is attached to. The host replaces a materialized view or a
// routine for an attached setting, and no other common object: rebuilding a
// table or an index for one would destroy state the host has no way to
// restore, and a change of an object below a table asks to rebuild that
// table. A change of a native object
// that stands below no table, whose kind a provider's planning service plans,
// is the provider's to replace: it plans the drop and the creation itself,
// and their effects carry what the replacement destroys to the approval gate.
func refuseHostReplacement(change schemaext.ChangeRecord, plans func(schemaext.Kind) bool) error {
	if !schemaext.ReplacesOwner(change.Value) ||
		schemaext.Kind(change.Subject.Kind).Valid() && change.Subject.Parent.Empty() && plans(change.Value.Kind()) {
		return nil
	}
	return fmt.Errorf("%w: feature change %q on %s requires replacing an object this host cannot replace",
		ptaherr.ErrUnsupportedFeature, change.Value.Kind(), change.Subject)
}

func comparisonChanges(result schemaext.ComparisonResult) []schemaext.ChangeRecord {
	changes := slices.Clone(result.Changes)
	for _, facet := range result.FacetChanges {
		changes = append(changes, facet.Change)
	}
	return changes
}

// withColumnDependentsRebuilt returns changes with each captured object that stands in
// the way of a column type change the comparison found planned around that change: a
// change the object already has is marked, and an object the declaration keeps gets one.
// PostgreSQL refuses `ALTER COLUMN ... TYPE` on a column a row-security policy names, so
// without it such a plan stops at that statement. An object on another table counts where
// it reads the table of the column.
func withColumnDependentsRebuilt(changes []schemaext.ChangeRecord, diff *difftypes.SchemaDiff, semantics identifier.Semantics) ([]schemaext.ChangeRecord, error) {
	retyped := retypedColumns(diff)
	if len(retyped) == 0 || diff.TablePreparation == nil {
		return changes, nil
	}
	positions := make(map[objectidentity.Key]int, len(changes))
	for i, change := range changes {
		positions[change.Subject.Key()] = i
	}
	for _, table := range diff.TablePreparation.Source {
		objects, err := table.Current.OwnedObjects.All()
		if err != nil {
			return nil, err
		}
		for _, object := range objects {
			dependent, ok := object.Value.(schemaext.ColumnTypeDependent)
			if !ok || !standsInTheWay(dependent, table.Current.Table.QualifiedName(), retyped, semantics) {
				continue
			}
			if position, found := positions[object.Ref.Key()]; found {
				if value, rebuilds := changes[position].Value.(schemaext.ColumnTypeRebuild); rebuilds {
					changes[position].Value = value.AroundColumnChanges()
				}
				continue
			}
			declared, found, err := table.Desired.OwnedObjects.Get(object.Ref)
			if err != nil {
				return nil, err
			}
			if !found {
				continue
			}
			rebuild, err := dependent.RebuildChange(declared.Value)
			if err != nil {
				return nil, err
			}
			changes = append(changes, schemaext.ChangeRecord{Subject: object.Ref, Value: rebuild})
		}
	}
	return changes, nil
}

// retypedColumns names, by the table the diff names, the columns whose type it changes.
func retypedColumns(diff *difftypes.SchemaDiff) map[string][]string {
	retyped := make(map[string][]string)
	for _, table := range diff.TablesModified {
		for _, column := range table.ColumnsModified {
			if _, changed := column.Changes["type"]; changed {
				retyped[table.TableName] = append(retyped[table.TableName], column.ColumnName)
			}
		}
	}
	return retyped
}

// standsInTheWay reports whether dependent, an object of the table own, names a column
// of retyped on its own table or on a table it reads.
func standsInTheWay(dependent schemaext.ColumnTypeDependent, own string, retyped map[string][]string, semantics identifier.Semantics) bool {
	for table, columns := range retyped {
		sameTable := semantics.QualifiedTableIdentityKey(table) == semantics.QualifiedTableIdentityKey(own)
		if !sameTable && !schemaext.ReadsRelationIn(dependent, table, semantics) {
			continue
		}
		if slices.ContainsFunc(columns, dependent.NamesColumn) {
			return true
		}
	}
	return false
}

// joinsLaterEntry reports whether the entry a change of subject joins does not
// exist yet: a view's exists once the view comparison has run, and a routine's
// once the routine comparison has. See attachViewChanges,
// attachMaterializedViewChanges and attachRoutineChanges.
func joinsLaterEntry(subject objectidentity.ID) bool {
	return subject.Kind == objectidentity.KindView || subject.Kind == objectidentity.KindMatView || isRoutineSubject(subject)
}

func attachFeatureChanges(diff *difftypes.SchemaDiff, desired *schemamodel.Database, current *catalog.Database, changes []schemaext.ChangeRecord,
	target string, semantics identifier.Semantics, outlives, plans func(schemaext.Kind) bool) error {
	changes, err := withColumnDependentsRebuilt(changes, diff, semantics)
	if err != nil {
		return err
	}
	positions := make(map[objectidentity.Key]int, len(diff.TablesModified))
	for i, table := range diff.TablesModified {
		if table.Desired.HasTable() {
			ref := tableidentity.Subject(table.Desired.Table.Schema, table.Desired.Table.Name, target, semantics)
			positions[ref.Key()] = i
		}
	}
	declarations := make(map[objectidentity.Key]schemamodel.Table, len(desired.Tables))
	for _, table := range desired.Tables {
		ref := tableidentity.Subject(table.Schema, table.Name, target, semantics)
		declarations[ref.Key()] = table
	}
	observedTables := make(map[objectidentity.Key]catalog.Table, len(current.Tables))
	for _, observed := range current.Tables {
		ref := tableidentity.Subject(observed.Schema, observed.Name, target, semantics)
		observedTables[ref.Key()] = observed
	}
	for _, change := range changes {
		if joinsLaterEntry(change.Subject) {
			continue
		}
		if err := refuseHostReplacement(change, plans); err != nil {
			return err
		}
		if change.Subject.Parent.Empty() && change.Subject.Kind != objectidentity.KindTable {
			diff.FeatureChanges = append(diff.FeatureChanges, change)
			continue
		}
		parent := objectidentity.ID{Kind: objectidentity.KindTable, Database: change.Subject.Database, Namespace: change.Subject.Namespace, Catalog: change.Subject.Catalog, Schema: change.Subject.Schema, Name: change.Subject.Parent}
		if change.Subject.Kind == objectidentity.KindTable {
			parent = change.Subject
		}
		if _, observed := observedTables[parent.Key()]; !observed && change.Subject.Kind != objectidentity.KindTable && outlives(schemaext.Kind(change.Subject.Kind)) {
			// The target kept the object when its table was dropped, and its
			// owner compared it as an object of its own (see
			// [ptah.run/engine.ObjectComparison.OutlivesParent]), so it has no
			// table entry to join. A table the plan creates under the name
			// leaves the object to this change: it exists, and creating it
			// again with the table is refused. A change of any other kind
			// below a table the database does not hold joins the table's
			// entry, and is refused when no table of the name is declared.
			diff.FeatureChanges = append(diff.FeatureChanges, change)
			withoutCreatedChild(diff.TablesAdded, parent, change.Subject, target, semantics)
			continue
		}
		position, found := positions[parent.Key()]
		if !found {
			table, exists := declarations[parent.Key()]
			if !exists {
				return fmt.Errorf("%w: feature change has no desired table %s", ptaherr.ErrInvalidSchemaDiff, parent)
			}
			position = len(diff.TablesModified)
			positions[parent.Key()] = position
			diff.TablesModified = append(diff.TablesModified, difftypes.TableDiff{TableName: catalog.QualifyTableName(table.Schema, table.Name), Desired: schemacapture.DeclareTable(desired, table, semantics)})
		}
		diff.TablesModified[position].FeatureChanges = append(diff.TablesModified[position].FeatureChanges, change)
	}
	for i := range diff.TablesModified {
		table := &diff.TablesModified[i]
		ref := tableidentity.Subject(table.Desired.Table.Schema, table.Desired.Table.Name, target, semantics)
		if observed, found := observedTables[ref.Key()]; found {
			table.Current = difftypes.TableObservationFor(current, observed, target, semantics)
		}
	}
	slices.SortFunc(diff.TablesModified, func(a, b difftypes.TableDiff) int {
		return schemaext.CompareRefs(tableidentity.Subject(a.Desired.Table.Schema, a.Desired.Table.Name, target, semantics), tableidentity.Subject(b.Desired.Table.Schema, b.Desired.Table.Name, target, semantics))
	})
	return nil
}

// withoutCreatedChild takes subject out of the children the creation of parent
// creates with the table, when tables creates parent.
func withoutCreatedChild(tables difftypes.TableChanges, parent, subject objectidentity.ID, target string, semantics identifier.Semantics) {
	for i := range tables {
		if tableidentity.Subject(tables[i].Table.Schema, tables[i].Table.Name, target, semantics).Key() == parent.Key() {
			tables[i].OwnedObjects = tables[i].OwnedObjects.Select(func(ref objectidentity.ID) bool { return ref.Key() != subject.Key() })
		}
	}
}

// constraintHostObservations uses the same structured identity as feature
// comparison. Constraint-only changes have no TablesModified entry to hold it.
func constraintHostObservations(current *catalog.Database, declarations []schemacapture.TableDeclaration, target string, semantics identifier.Semantics) []schemacapture.TableObservation {
	wanted := make(map[objectidentity.Key]bool, len(declarations))
	for _, declaration := range declarations {
		wanted[tableidentity.Subject(declaration.Table.Schema, declaration.Table.Name, target, semantics).Key()] = true
	}
	var result []schemacapture.TableObservation
	for _, table := range current.Tables {
		if wanted[tableidentity.Subject(table.Schema, table.Name, target, semantics).Key()] {
			result = append(result, difftypes.TableObservationFor(current, table, target, semantics))
		}
	}
	return result
}

// Attribute-only changes need captures too: the reverse plan starts from the
// new comment, validation and disabled state, even when no constraint is
// created or removed.
func constraintHostDeclarations(desired *schemamodel.Database, diff *difftypes.SchemaDiff, semantics identifier.Semantics) []schemacapture.TableDeclaration {
	hosts := slices.Clone(diff.ConstraintsRemoved)
	for _, change := range diff.ConstraintCommentsChanged {
		hosts = append(hosts, difftypes.ConstraintRemovalInfo{TableName: change.TableName})
	}
	for _, change := range slices.Concat(diff.ConstraintsValidated, diff.ConstraintsDisabled) {
		hosts = append(hosts, difftypes.ConstraintRemovalInfo{TableName: change.TableName})
	}
	return difftypes.ConstraintHostDeclarationsOf(desired, diff.ConstraintsAdded, hosts, semantics)
}

// attachViewChanges attaches the feature changes of plain views to their
// entries, and gives a view whose definition did not change an entry of its
// own, carrying its effective declaration. A changed view is written again
// from that declaration, so one whose attached setting the read could not
// capture is refused, as a replaced materialized view is; see
// [refuseUnreadViewSetting].
func attachViewChanges(diff *difftypes.SchemaDiff, desired *schemamodel.Database, current *catalog.Database, changes []schemaext.ChangeRecord, semantics identifier.Semantics) error {
	declarations := make(map[objectidentity.Key]schemamodel.View, len(desired.Views))
	for _, i := range standingPlainViews(desired.Views, semantics) {
		declarations[declaredViewSubject(objectidentity.KindView, desired.Views[i].Name, semantics).Key()] = desired.Views[i]
	}
	positions := make(map[objectidentity.Key]int, len(diff.ViewsModified))
	for i, view := range diff.ViewsModified {
		positions[declaredViewSubject(objectidentity.KindView, view.ViewName, semantics).Key()] = i
	}
	for _, change := range changes {
		if change.Subject.Kind != objectidentity.KindView {
			continue
		}
		key := change.Subject.Key()
		position, found := positions[key]
		if !found {
			declaration, exists := declarations[key]
			if !exists {
				return fmt.Errorf("%w: feature change has no desired view %s", ptaherr.ErrInvalidSchemaDiff, change.Subject)
			}
			position = len(diff.ViewsModified)
			positions[key] = position
			diff.ViewsModified = append(diff.ViewsModified, difftypes.ViewDiff{
				ViewName: declaration.Name, Changes: make(map[string]string), Desired: declaration,
			})
		}
		diff.ViewsModified[position].FeatureChanges = append(diff.ViewsModified[position].FeatureChanges, change)
	}
	slices.SortStableFunc(diff.ViewsModified, func(a, b difftypes.ViewDiff) int { return strings.Compare(a.ViewName, b.ViewName) })
	for _, view := range diff.ViewsModified {
		if view.KeepsDefinition() {
			continue
		}
		subject := declaredViewSubject(objectidentity.KindView, view.ViewName, semantics)
		if err := refuseUnreadViewSetting(subject, view.ViewName, view.Desired.Facets, desired, current); err != nil {
			return err
		}
	}
	return nil
}

// attachMaterializedViewChanges attaches the feature changes of materialized
// views to their entries. It runs after the view comparison, so a view whose
// definition also changed holds both in one entry. A replacement that would
// lose the view's rows, or a setting the read could not capture, is refused;
// see [refuseLossyViewReplacements].
func attachMaterializedViewChanges(diff *difftypes.SchemaDiff, desired *schemamodel.Database, current *catalog.Database, changes []schemaext.ChangeRecord, semantics identifier.Semantics) error {
	views := newMaterializedViewChanges(diff, desired, semantics)
	for _, change := range changes {
		if change.Subject.Kind != objectidentity.KindMatView {
			continue
		}
		if err := views.attach(change); err != nil {
			return err
		}
	}
	slices.SortStableFunc(diff.MaterializedViewsModified, func(a, b difftypes.MaterializedViewDiff) int {
		return strings.Compare(a.ViewName, b.ViewName)
	})
	return refuseLossyViewReplacements(diff, desired, current, semantics)
}

// refuseLossyViewReplacements refuses to replace a materialized view whose
// observed settings say the replacement would lose the rows it holds
// ([schemaext.LossyOwnerReplacement]), such as a ClickHouse view that keeps
// them in a table with an engine of its own.
//
// It also refuses while the current side says the view holds an attached
// setting the read could not capture, such as a refresh schedule whose stored
// clause it could not read, and the desired side neither states that setting
// nor asks for its absence. The replacement creates the view from the
// declaration, so the setting would be gone with no change saying so
// (stokaro/ptah#4278). A stated setting makes up for one the read could not
// capture, unless it is one that says where the view's rows are: that one
// restores the place, and not the rows.
func refuseLossyViewReplacements(diff *difftypes.SchemaDiff, desired *schemamodel.Database, current *catalog.Database, semantics identifier.Semantics) error {
	for _, view := range diff.MaterializedViewsModified {
		if !view.Replaces() {
			continue
		}
		subject := declaredViewSubject(objectidentity.KindMatView, view.ViewName, semantics)
		loss, err := viewReplacementLoss(current, subject, semantics)
		if err != nil {
			return err
		}
		if loss != "" {
			return &RefusalError{cause: fmt.Errorf("%w: materialized view %s %s; "+
				"leave the view's definition unchanged, or write a migration that drops the view, creates it again and fills it", ptaherr.ErrUnsupportedFeature, view.ViewName, loss)}
		}
		if err := refuseUnreadViewSetting(subject, view.ViewName, view.Desired.Facets, desired, current); err != nil {
			return err
		}
	}
	return nil
}

// refuseUnreadViewSetting refuses to replace the view subject, which the diff
// calls name, while the read says it holds a setting it could not capture that
// facets, its declaration, does not state and the desired side does not say is
// absent.
func refuseUnreadViewSetting(subject objectidentity.ID, name string, facets schemaext.Facets, desired *schemamodel.Database, current *catalog.Database) error {
	for _, record := range viewcapture.UnreadSettings(current.FeatureCoverage, subject) {
		declared, found, err := facets.Get(record.Kind)
		if err != nil {
			return err
		}
		if _, holdsRows := declared.(schemaext.LossyOwnerReplacement); found && !holdsRows {
			continue
		}
		if desired.FeatureCoverage.Lookup(record.Kind, subject).State == schemaext.Complete {
			continue
		}
		return &RefusalError{cause: fmt.Errorf("%w: %s %s is replaced, and its %q could not be read (%s), so the replacement would recreate it without that setting; "+
			"leave the view's definition unchanged, or declare the setting where a source can state it", ptaherr.ErrUnsupportedFeature, subject.Kind, name, record.Kind, record.Knowledge.Reason)}
	}
	return nil
}

// viewReplacementLoss says what a replacement of the materialized view subject
// would lose, as the settings current holds for it answer, and is empty where
// it loses nothing or current holds no such view.
func viewReplacementLoss(current *catalog.Database, subject objectidentity.ID, semantics identifier.Semantics) (string, error) {
	for _, view := range current.MatViews {
		if objectidentity.NewBuilder(semantics).SchemaScopedParts(objectidentity.KindMatView, view.Schema, view.Name).Key() != subject.Key() {
			continue
		}
		for _, kind := range view.Facets.Kinds() {
			value, _, err := view.Facets.Get(kind)
			if err != nil {
				return "", err
			}
			if loss := schemaext.OwnerReplacementLoss(value); loss != "" {
				return loss, nil
			}
		}
	}
	return "", nil
}

// materializedViewChanges attaches feature changes to the materialized views
// they describe. A view whose only changes are attached settings gains a
// MaterializedViewsModified entry carrying its effective declaration, so its
// planner has the operand a replacement needs.
type materializedViewChanges struct {
	diff         *difftypes.SchemaDiff
	semantics    identifier.Semantics
	positions    map[objectidentity.Key]int
	declarations map[objectidentity.Key]schemamodel.MaterializedView
}

func newMaterializedViewChanges(diff *difftypes.SchemaDiff, desired *schemamodel.Database, semantics identifier.Semantics) materializedViewChanges {
	views := materializedViewChanges{
		diff: diff, semantics: semantics,
		positions:    make(map[objectidentity.Key]int, len(diff.MaterializedViewsModified)),
		declarations: make(map[objectidentity.Key]schemamodel.MaterializedView, len(desired.MaterializedViews)),
	}
	for _, i := range standingMaterializedViews(desired.MaterializedViews, semantics) {
		view := desired.MaterializedViews[i]
		views.declarations[declaredViewSubject(objectidentity.KindMatView, view.Name, semantics).Key()] = view
	}
	for i, view := range diff.MaterializedViewsModified {
		views.positions[declaredViewSubject(objectidentity.KindMatView, view.ViewName, semantics).Key()] = i
	}
	return views
}

func (v materializedViewChanges) attach(change schemaext.ChangeRecord) error {
	key := change.Subject.Key()
	position, found := v.positions[key]
	if !found {
		declaration, exists := v.declarations[key]
		if !exists {
			return fmt.Errorf("%w: feature change has no desired materialized view %s", ptaherr.ErrInvalidSchemaDiff, change.Subject)
		}
		position = len(v.diff.MaterializedViewsModified)
		v.positions[key] = position
		v.diff.MaterializedViewsModified = append(v.diff.MaterializedViewsModified, difftypes.MaterializedViewDiff{
			ViewName: declaration.Name, Changes: make(map[string]string), Desired: declaration,
		})
	}
	view := &v.diff.MaterializedViewsModified[position]
	view.FeatureChanges = append(view.FeatureChanges, change)
	return nil
}

// isRoutineSubject reports whether subject is a function or a procedure.
func isRoutineSubject(subject objectidentity.ID) bool {
	return subject.Kind == objectidentity.KindFunction || subject.Kind == objectidentity.KindProcedure
}

// attachRoutineChanges joins each owner's change to a routine's attached
// settings to that routine's entry, which it adds where the common comparison
// found no other difference. A change that requires replacing the routine is
// planned as the routine's replacement, which renders from the declaration
// and so carries the settings; one its owner applies in place is planned by
// its owner. A replaced routine that would lose a setting the declaration's
// source cannot state is refused; see [refuseLossyRoutineReplacements].
func attachRoutineChanges(diff *difftypes.SchemaDiff, desired *schemamodel.Database, current *catalog.Database, changes []schemaext.ChangeRecord, semantics identifier.Semantics) error {
	builder := objectidentity.NewBuilder(semantics)
	declared := make(map[objectidentity.Key]schemamodel.Function, len(desired.Functions))
	for _, function := range desired.Functions {
		declared[routineidentity.Subject(builder, function.Kind, function.Name, function.Parameters).Key()] = function
	}
	observed := make(map[objectidentity.Key]catalog.Function, len(current.Functions))
	for _, function := range current.Functions {
		observed[routineidentity.Subject(builder, function.Kind, function.QualifiedName(), function.Parameters).Key()] = function
	}
	positions := make(map[objectidentity.Key]int, len(diff.FunctionsModified))
	for i, entry := range diff.FunctionsModified {
		positions[routineidentity.Subject(builder, entry.Desired.Kind, entry.Desired.Name, entry.Desired.Parameters).Key()] = i
	}
	for _, change := range changes {
		if !isRoutineSubject(change.Subject) {
			continue
		}
		if !schemaext.ReplacesOwner(change.Value) {
			diff.FeatureChanges = append(diff.FeatureChanges, change)
			continue
		}
		key := change.Subject.Key()
		position, found := positions[key]
		if !found {
			function, isDeclared := declared[key]
			routine, isObserved := observed[key]
			if !isDeclared || !isObserved {
				return fmt.Errorf("%w: feature change %q names %s, which is not a routine both sides hold",
					ptaherr.ErrInvalidSchemaDiff, change.Value.Kind(), change.Subject)
			}
			position = len(diff.FunctionsModified)
			positions[key] = position
			diff.FunctionsModified = append(diff.FunctionsModified, difftypes.FunctionDiff{
				FunctionName: function.Name, Changes: make(map[string]string), Desired: function, CurrentSignature: routine.DropIdentity(),
				CurrentName: routine.QualifiedName(),
			})
		}
		diff.FunctionsModified[position].FeatureChanges = append(diff.FunctionsModified[position].FeatureChanges, change)
	}
	slices.SortStableFunc(diff.FunctionsModified, func(a, b difftypes.FunctionDiff) int {
		return strings.Compare(a.FunctionName, b.FunctionName)
	})
	return refuseLossyRoutineReplacements(diff, desired, current, builder)
}

// refuseLossyRoutineReplacements refuses to replace a routine whose current
// side holds an attached setting the declaration neither states nor asks to
// remove, because its source has no way to say either: the replacement
// creates the routine from the declaration, so the setting would be gone with
// no change saying so. A SQL Server routine that runs as a named principal,
// declared by a source that cannot write EXECUTE AS, is the case: replaced, it
// would run as its owner.
func refuseLossyRoutineReplacements(diff *difftypes.SchemaDiff, desired *schemamodel.Database, current *catalog.Database, builder objectidentity.Builder) error {
	// Paired by identity, and by kind and name where the arguments are
	// spelled differently on the two sides: the routine comparison pairs a
	// target without overloads by name, and the routine is replaced either way.
	exact := make(map[objectidentity.Key]catalog.Function, len(current.Functions))
	named := make(map[objectidentity.Key]catalog.Function, len(current.Functions))
	for _, function := range current.Functions {
		exact[routineidentity.Subject(builder, function.Kind, function.QualifiedName(), function.Parameters).Key()] = function
		named[routineidentity.Subject(builder, function.Kind, function.QualifiedName(), "").Key()] = function
	}
	for _, entry := range diff.FunctionsModified {
		subject := routineidentity.Subject(builder, entry.Desired.Kind, entry.Desired.Name, entry.Desired.Parameters)
		routine, found := exact[subject.Key()]
		if !found {
			routine, found = named[routineidentity.Subject(builder, entry.Desired.Kind, entry.Desired.Name, "").Key()]
		}
		if !found {
			continue
		}
		for _, kind := range routine.Facets.Kinds() {
			if _, declared, err := entry.Desired.Facets.Get(kind); err != nil || declared {
				continue
			}
			switch desired.FeatureCoverage.Lookup(kind, subject).State {
			case schemaext.Complete, schemaext.Absent, schemaext.Defaulted:
				continue
			}
			return &RefusalError{cause: fmt.Errorf("%w: %s %s is replaced, and it holds %q, which the declaration's source has no way to state, "+
				"so the replacement would create it without that setting; declare the routine in a source that states it, "+
				"or leave the routine's definition unchanged", ptaherr.ErrUnsupportedFeature, routineWord(entry.Desired), entry.FunctionName, kind)}
		}
	}
	return nil
}

// routineWord names a routine's kind the way a message says it.
func routineWord(function schemamodel.Function) string {
	if function.IsProcedure() {
		return schemamodel.FunctionKindProcedure
	}
	return schemamodel.FunctionKindFunction
}

func declarationReferences(desired *schemamodel.Database, current *catalog.Database) (schemaext.DeclarationReferences, error) {
	refs := schemaext.DeclarationReferences{ExtensionRequirements: current.ExtensionRequirements}
	objects, err := desired.FeatureObjects.All()
	if err != nil {
		return refs, err
	}
	for _, object := range objects {
		if def, ok := object.Value.(schemaext.TypeDefiner); ok {
			refs.Types = append(refs.Types, def.DefinedType(object.Ref).References...)
		}
	}
	for _, field := range desired.Fields {
		if field.DefaultExpr != "" {
			refs.Expressions = append(refs.Expressions, field.DefaultExpr)
		}
	}
	for _, index := range desired.Indexes {
		if index.Operator != "" {
			refs.OperatorClasses = append(refs.OperatorClasses, index.Operator)
		}
		for _, part := range index.Parts {
			if part.Operator != "" {
				refs.OperatorClasses = append(refs.OperatorClasses, part.Operator)
			}
		}
	}
	return refs, nil
}
