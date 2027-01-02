package clickhouse

import (
	"context"
	"fmt"
	"slices"

	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/featureplan"
	"ptah.run/core/objectidentity"
	"ptah.run/core/plangraph"
	"ptah.run/core/platform"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chast"
	"ptah.run/dialect/clickhouse/chdiff"
	"ptah.run/internal/planner/featurehost"
	"ptah.run/internal/tableref"
)

// storagePhases are the common operations of a plan in the order they run.
// Columns and indexes become graph steps with known effects, so feature owners
// can order their operations around them and see what the host already does
// to an object they own settings of.
//
// drops holds the probes of [viewSecurityProbes] and the drops of the
// materialized views the plan replaces: they run after before and ahead of the
// column and feature steps, and the views are recreated in after. The feature
// steps that change the security clause of a view in place run between before
// and drops; see [securitySteps].
//
// rebuilds are the tables the plan creates again. Each is one step, after the
// materialized-view drops and ahead of every feature step that names a table,
// because the new table takes the table's name only when the step swaps the
// two, so an operation that names the table in between would change the old
// one. A detached object's step names no table the plan rebuilds and is not
// ordered after a rebuild.
//
// A feature step that changes an object detached from its table -- a row
// policy ClickHouse kept when the table was dropped, which the comparison
// plans apart from any table -- runs while no table of the name exists: ahead
// of before, so a table the plan creates under the name never exists with the
// state the server kept, and after last where the plan drops the table, so a
// rollback restores the state only once the table and its rows are gone.
type storagePhases struct {
	before, drops, after, indexes, last []ast.Node
	columns                             []columnStep
	rebuilds                            tableRebuilds
}

// columnStep is one step of the columns phase: an ALTER TABLE with one
// operation and the statements that run with it, or statements that only read
// a table, such as a scan for the rows a CHECK the plan adds refuses.
type columnStep struct {
	// table is the table the step changes or reads.
	table string
	// alter is the step's ALTER TABLE, nil for a step that only reads table.
	alter *ast.AlterTableNode
	// before and after run with alter, ahead of it and behind it.
	before, after []ast.Node
}

// alterSteps makes a step of each ALTER TABLE of nodes.
func alterSteps(nodes []ast.Node) ([]columnStep, error) {
	steps := make([]columnStep, 0, len(nodes))
	for _, node := range nodes {
		alter, ok := node.(*ast.AlterTableNode)
		if !ok {
			return nil, fmt.Errorf("%w: expected one common column operation", schemaext.ErrInvalidValue)
		}
		steps = append(steps, columnStep{table: alter.Name, alter: alter})
	}
	return steps, nil
}

func (p *Planner) scheduleStorage(ctx context.Context, runtime featureplan.Runtime, diff *difftypes.SchemaDiff, phases storagePhases) ([]ast.Node, error) {
	request := featureplan.Request{
		Target: platform.ClickHouse, Identifiers: diff.EffectiveIdentifierSemantics(platform.ClickHouse),
		Capabilities: p.capabilities(), Changes: slices.Clone(diff.FeatureChanges), DatabasePath: diff.CurrentDatabasePath,
		Types: featureplan.TypeContext{Desired: schemaext.DefinedTypes(diff.Features.DesiredObjects), Current: schemaext.DefinedTypes(diff.Features.CurrentObjects)},
	}
	names := make(map[objectidentity.Key]string)
	builder := objectidentity.NewBuilder(request.Identifiers)
	for _, table := range diff.TablesModified {
		if len(table.ColumnsAdded)+len(table.ColumnsModified)+len(table.ColumnsRemoved)+len(table.FeatureChanges) == 0 {
			continue
		}
		subject := tableID(builder, table.TableName)
		action, changes := featureplan.AlterTable, table.FeatureChanges
		if phases.rebuilds.has(builder, table.TableName) {
			// The new table is made from the declaration, so the changes of
			// the table's own storage and skipping indexes have nothing left
			// to change. A row policy change is still planned: a policy
			// names the table, so it holds for the new one after the swap.
			action, changes = featureplan.RebuildTable, withoutRebuiltChanges(changes)
		}
		request.Tables = append(request.Tables, featureplan.Table{Subject: subject, Action: action, Desired: table.Desired, Current: table.Current})
		request.Changes = append(request.Changes, changes...)
		names[subject.Key()] = table.TableName
	}
	for _, removal := range diff.TablesRemoved {
		subject := tableID(builder, removal.Name)
		request.Tables = append(request.Tables, featureplan.Table{Subject: subject, Action: featureplan.DropTable, Current: removal.Current})
		names[subject.Key()] = removal.Name
	}
	captured := capturedTables(request.Tables)
	common, steps, err := commonColumns(builder, captured, metadataOnlyColumns(builder, diff), phases.columns)
	if err != nil {
		return nil, err
	}
	first, last := plangraph.StepID{Owner: common.Owner, Name: "before-storage"}, plangraph.StepID{Owner: common.Owner, Name: "after-storage"}
	viewChanges(&request, names, diff)
	drops := plangraph.StepID{Owner: common.Owner, Name: "materialized-view-replacements"}
	dropEffects, createEffects := replacementEffects(builder, phases.drops)
	if len(dropEffects) > 0 {
		steps = append(steps, featureplan.CommonStep{ID: drops, Effects: slices.Clone(dropEffects)})
	}
	createEffects = append(createEffects, rewrittenViewEffects(phases.after, request.Changes, builder)...)
	if len(createEffects) > 0 {
		steps = append(steps, featureplan.CommonStep{ID: last, Effects: slices.Clone(createEffects)})
	}
	var middle []plangraph.StepID
	for _, step := range common.Steps {
		middle = append(middle, step.ID)
	}
	rebuildSteps := rebuildStepIDs(&common, &steps, builder, phases.rebuilds)
	middle = append(middle, rebuildSteps...)
	indexSteps, err := commonIndexes(builder, captured, phases.indexes, &common)
	if err != nil {
		return nil, err
	}
	early, moved := dropsAheadOfColumns(builder, request.Tables, phases.indexes, indexSteps, steps)
	steps = append(steps, indexSteps...)
	request.CommonSteps = steps
	features, err := featurehost.Plan(ctx, runtime, request, names, featureplan.PhasePrerequisite, featureplan.PhaseDependent)
	if err != nil {
		return nil, err
	}
	tableBound, detached := featureSteps(tablePhase(features), diff.FeatureChanges)
	security, tableBound := securitySteps(features.Contributions, tableBound)
	middle = slices.Concat(middle, tableBound, moved)
	common.Dependencies = append(common.Dependencies, early...)
	// These surrounding phases retain their order. Their footprints remain
	// unknown until each object family contributes its own graph metadata;
	// the ones known so far are the replacement of a materialized view, whose
	// drop runs ahead of every column and feature step and whose recreation
	// is in the phase after them, and a plain view written again there.
	final := plangraph.StepID{Owner: common.Owner, Name: "after-indexes"}
	common.Steps = append(common.Steps,
		plangraph.Step[[]ast.Node]{ID: first, Payload: phases.before},
		plangraph.Step[[]ast.Node]{ID: drops, Payload: phases.drops, Effects: dropEffects},
		plangraph.Step[[]ast.Node]{ID: last, Payload: phases.after, Effects: createEffects},
		plangraph.Step[[]ast.Node]{ID: final, Payload: phases.last})
	common.Dependencies = append(common.Dependencies, plangraph.Dependency{Before: first, After: drops}, plangraph.Dependency{Before: drops, After: last})
	common.Dependencies = append(common.Dependencies, between(first, security, drops)...)
	common.Dependencies = append(common.Dependencies, between(drops, middle, last)...)
	removed := make(map[objectidentity.Key]bool, len(diff.TablesRemoved))
	for _, removal := range diff.TablesRemoved {
		removed[tableID(builder, removal.Name).Key()] = true
	}
	for _, step := range detached {
		if slices.ContainsFunc(step.reads, func(table objectidentity.Key) bool { return removed[table] }) {
			common.Dependencies = append(common.Dependencies, plangraph.Dependency{Before: final, After: step.id})
			continue
		}
		common.Dependencies = append(common.Dependencies, plangraph.Dependency{Before: step.id, After: first})
	}
	// A rebuilt table is the old one until EXCHANGE TABLES swaps in the new
	// one, so no feature step that names a table runs before the rebuild has
	// finished. A detached object's table is not one the plan rebuilds.
	for _, rebuild := range rebuildSteps {
		for _, id := range tableBound {
			common.Dependencies = append(common.Dependencies, plangraph.Dependency{Before: rebuild, After: id})
		}
	}
	// Index operations keep their sequence after the other objects: a
	// replacement drops before it adds, and removals follow additions. The
	// ones [dropsAheadOfColumns] moved run before those objects.
	previous := last
	for _, step := range indexSteps {
		if slices.Contains(moved, step.ID) {
			continue
		}
		common.Dependencies = append(common.Dependencies, plangraph.Dependency{Before: previous, After: step.ID})
		previous = step.ID
	}
	common.Dependencies = append(common.Dependencies, plangraph.Dependency{Before: previous, After: final})
	common.Dependencies = append(common.Dependencies, serverObjectOrder(features, first, last, final)...)
	plan, err := plangraph.ScheduleRewritten(ctx, common, features.Rewrites, features.Contributions...)
	if err != nil {
		return nil, err
	}
	var nodes []ast.Node
	for _, step := range plan.Steps {
		nodes = append(nodes, step.Payload...)
	}
	return nodes, nil
}

// tablePhase are the contributions of features without the steps that join a
// phase of their own; see [serverObjectOrder].
func tablePhase(features featurehost.Result) []plangraph.Contribution[[]ast.Node] {
	if len(features.Phases) == 0 {
		return features.Contributions
	}
	contributions := slices.Clone(features.Contributions)
	for i, contribution := range contributions {
		contributions[i].Steps = slices.DeleteFunc(slices.Clone(contribution.Steps), func(step plangraph.Step[[]ast.Node]) bool {
			_, phased := features.Phases[step.ID]
			return phased
		})
	}
	return contributions
}

// serverObjectOrder places the steps of the objects that belong to the server
// rather than to a table. A step of [featureplan.PhasePrerequisite] changes an
// object a table may name, such as a named collection: it runs ahead of first,
// which creates the tables, and a drop runs after final, which drops them. A
// step of [featureplan.PhaseDependent] changes an object that names a role, such
// as a settings profile: it runs after last, which creates the roles, and ahead
// of final.
func serverObjectOrder(features featurehost.Result, first, last, final plangraph.StepID) []plangraph.Dependency {
	var dependencies []plangraph.Dependency
	for _, contribution := range features.Contributions {
		for _, step := range contribution.Steps {
			drops := slices.ContainsFunc(step.Effects, func(effect plangraph.Effect) bool { return effect.Action == plangraph.Drop })
			switch phase := features.Phases[step.ID]; {
			case phase == featureplan.PhaseDependent:
				dependencies = append(dependencies, between(last, []plangraph.StepID{step.ID}, final)...)
			case phase == featureplan.PhasePrerequisite && drops:
				dependencies = append(dependencies, plangraph.Dependency{Before: final, After: step.ID})
			case phase == featureplan.PhasePrerequisite:
				dependencies = append(dependencies, plangraph.Dependency{Before: step.ID, After: first})
			}
		}
	}
	return dependencies
}

// between orders each of steps after before and ahead of after.
func between(before plangraph.StepID, steps []plangraph.StepID, after plangraph.StepID) []plangraph.Dependency {
	dependencies := make([]plangraph.Dependency, 0, 2*len(steps))
	for _, id := range steps {
		dependencies = append(dependencies, plangraph.Dependency{Before: before, After: id}, plangraph.Dependency{Before: id, After: after})
	}
	return dependencies
}

// detachedStep is a feature step that changes an object detached from its
// table, with the tables the step reads: the table the object names.
type detachedStep struct {
	id    plangraph.StepID
	reads []objectidentity.Key
}

// securitySteps splits steps into the ones that change the security clause of a
// view in place and the rest. The server can refuse such a clause, and the plan
// has no transaction to undo what ran before it, so these steps run ahead of
// the first drop of a view the plan replaces, as the probes of
// [viewSecurityProbes] do. They read nothing the plan changes.
func securitySteps(contributions []plangraph.Contribution[[]ast.Node], steps []plangraph.StepID) (security, rest []plangraph.StepID) {
	changes := make(map[plangraph.StepID]bool)
	for _, contribution := range contributions {
		for _, step := range contribution.Steps {
			changes[step.ID] = len(step.Payload) > 0 && !slices.ContainsFunc(step.Payload, func(node ast.Node) bool { return !changesViewSecurity(node) })
		}
	}
	for _, id := range steps {
		if changes[id] {
			security = append(security, id)
			continue
		}
		rest = append(rest, id)
	}
	return security, rest
}

// changesViewSecurity reports whether node is an ALTER that changes the
// security clause of a view and nothing else.
func changesViewSecurity(node ast.Node) bool {
	alter, ok := node.(*ast.AlterTableNode)
	return ok && len(alter.Operations) > 0 && !slices.ContainsFunc(alter.Operations, func(operation ast.AlterOperation) bool {
		extension, ok := operation.(*ast.ExtensionAlterOperation)
		if !ok {
			return true
		}
		_, security := extension.Payload.(*chast.ModifyViewSecurity)
		return !security
	})
}

// featureSteps splits the steps of the feature contributions into the ones
// that run among the table steps and the detached ones: a step that creates,
// alters or drops the subject of one of standalone, the changes planned apart
// from any table, while the subject names one. Such an object is one the
// server kept when its table was dropped (see
// [ptah.run/engine.ObjectComparison.OutlivesParent]); a change to a standalone
// object names no table.
func featureSteps(contributions []plangraph.Contribution[[]ast.Node], standalone []schemaext.ChangeRecord) (tableBound []plangraph.StepID, detached []detachedStep) {
	subjects := make(map[objectidentity.Key]bool)
	for _, change := range standalone {
		if !change.Subject.Parent.Empty() {
			subjects[change.Subject.Key()] = true
		}
	}
	for _, contribution := range contributions {
		for _, step := range contribution.Steps {
			if slices.ContainsFunc(step.Effects, func(effect plangraph.Effect) bool {
				return effect.Action != plangraph.Read && subjects[effect.Subject.Key()]
			}) {
				found := detachedStep{id: step.ID}
				for _, effect := range step.Effects {
					if effect.Action == plangraph.Read {
						found.reads = append(found.reads, effect.Subject.Key())
					}
				}
				detached = append(detached, found)
				continue
			}
			tableBound = append(tableBound, step.ID)
		}
	}
	return tableBound, detached
}

// capturedTables are the keys of the tables a request captures.
func capturedTables(tables []featureplan.Table) map[objectidentity.Key]bool {
	captured := make(map[objectidentity.Key]bool, len(tables))
	for _, table := range tables {
		captured[table.Subject.Key()] = true
	}
	return captured
}

// commonIndexes adds one step per common index operation, naming the index it
// creates or drops. Parent binds a step to a captured table; an index on a
// table the request does not capture keeps its effects without a parent.
func commonIndexes(builder objectidentity.Builder, captured map[objectidentity.Key]bool, nodes []ast.Node, common *plangraph.Contribution[[]ast.Node]) ([]featureplan.CommonStep, error) {
	var steps []featureplan.CommonStep
	for i, node := range nodes {
		var table, name string
		var action plangraph.Action
		switch typed := node.(type) {
		case *ast.IndexNode:
			table, name, action = typed.Table, typed.Name, plangraph.Create
		case *ast.DropIndexNode:
			table, name, action = typed.Table, typed.Name, plangraph.Drop
		default:
			return nil, fmt.Errorf("%w: unexpected common index operation %T", schemaext.ErrInvalidValue, node)
		}
		parent, subject := tableID(builder, table), builder.Index(table, name)
		if ref, valid := tableref.Parse(table); valid {
			subject = builder.IndexParts(ref.Schema, ref.Name, name)
		}
		step := featureplan.CommonStep{
			ID:          plangraph.StepID{Owner: common.Owner, Name: fmt.Sprintf("index/%d", i)},
			Effects:     []plangraph.Effect{{Subject: parent, Action: plangraph.Read}, {Subject: subject, Action: action}},
			Transaction: plangraph.TransactionForbidden,
		}
		if captured[parent.Key()] {
			step.Parent = parent
		}
		steps = append(steps, step)
		common.Steps = append(common.Steps, plangraph.Step[[]ast.Node]{ID: step.ID, Payload: []ast.Node{node}, Effects: slices.Clone(step.Effects), Transaction: step.Transaction})
	}
	return steps, nil
}

// commonColumns adds one step per step of the columns phase, in plan order: a
// column change, a comment, a CHECK constraint change, or a read of a table.
//
// Parent binds a step to a captured table, as it does for an index. A table
// whose only change is its comment or a CHECK constraint has no column or
// feature change, so the request does not capture it, and its steps keep their
// effects without a parent; the runtime refuses a parent it has not captured.
//
// A step that changes only a column's comment, or only its default where
// metadata names the column, says so in ColumnMetadataOnly: ClickHouse makes
// either change in place on a column its storage clauses read, and refuses a
// change of the column's type there.
func commonColumns(builder objectidentity.Builder, captured, metadata map[objectidentity.Key]bool, columns []columnStep) (plangraph.Contribution[[]ast.Node], []featureplan.CommonStep, error) {
	common := plangraph.Contribution[[]ast.Node]{Owner: "ptah.run/common/clickhouse"}
	var steps []featureplan.CommonStep
	for i, column := range columns {
		table := tableID(builder, column.table)
		step := featureplan.CommonStep{ID: plangraph.StepID{Owner: common.Owner, Name: fmt.Sprintf("column/%d", i)}, Transaction: plangraph.TransactionForbidden}
		if captured[table.Key()] {
			step.Parent = table
		}
		payload := slices.Concat(column.before, column.after)
		if column.alter == nil {
			step.Effects = []plangraph.Effect{{Subject: table, Action: plangraph.Read}}
		} else {
			effects, err := columnEffects(builder, table, column.alter, metadata, &step)
			if err != nil {
				return common, nil, err
			}
			step.Effects = effects
			payload = slices.Concat(column.before, []ast.Node{column.alter}, column.after)
		}
		steps = append(steps, step)
		common.Steps = append(common.Steps, plangraph.Step[[]ast.Node]{ID: step.ID, Payload: payload, Effects: slices.Clone(step.Effects), Transaction: step.Transaction})
		if i > 0 {
			common.Dependencies = append(common.Dependencies, plangraph.Dependency{Before: common.Steps[i-1].ID, After: step.ID})
		}
	}
	return common, steps, nil
}

// columnEffects are the effects of alter, an ALTER TABLE of table with one
// operation, and the column step records the column an addition adds.
func columnEffects(builder objectidentity.Builder, table objectidentity.ID, alter *ast.AlterTableNode, metadata map[objectidentity.Key]bool, step *featureplan.CommonStep) ([]plangraph.Effect, error) {
	if len(alter.Operations) != 1 {
		return nil, fmt.Errorf("%w: expected one common column operation", schemaext.ErrInvalidValue)
	}
	var name string
	var action plangraph.Action
	metadataOnly := false
	switch operation := alter.Operations[0].(type) {
	case *ast.AddColumnOperation:
		name, action, step.AddedColumn = operation.Column.Name, plangraph.Create, operation.Column
	case *ast.ModifyColumnOperation:
		name, action = operation.Column.Name, plangraph.Alter
		metadataOnly = metadata[columnID(builder, alter.Name, name).Key()]
	case *ast.DropColumnOperation:
		name, action = operation.ColumnName, plangraph.Drop
	case *ast.SetCommentOperation:
		name, action, metadataOnly = operation.Column, plangraph.Alter, true
	case *ast.AddConstraintOperation, *ast.DropConstraintOperation:
		// A CHECK alters the table; its name is no column's.
		action = plangraph.Alter
	default:
		return nil, fmt.Errorf("%w: unexpected common column operation %T", schemaext.ErrInvalidValue, operation)
	}
	if name == "" {
		// A table's own comment and its CHECK constraints alter the
		// table, not a column of it.
		return []plangraph.Effect{{Subject: table, Action: plangraph.Alter}}, nil
	}
	// The runtime refuses the mark on a step bound to no captured table.
	step.ColumnMetadataOnly = metadataOnly && step.Parent != (objectidentity.ID{})
	return []plangraph.Effect{{Subject: table, Action: plangraph.Read}, {Subject: columnID(builder, alter.Name, name), Action: action}}, nil
}

// metadataOnlyColumns are the columns whose modification diff changes only
// their default. Every other recorded difference, a type, a nullability, a
// generation or a property the comparison records apart from Changes, leaves a
// column out.
func metadataOnlyColumns(builder objectidentity.Builder, diff *difftypes.SchemaDiff) map[objectidentity.Key]bool {
	result := make(map[objectidentity.Key]bool)
	for _, table := range diff.TablesModified {
		for _, column := range table.ColumnsModified {
			if defaultOnly(column) {
				result[columnID(builder, table.TableName, column.ColumnName).Key()] = true
			}
		}
	}
	return result
}

// defaultOnly reports whether column records a change of its default and
// nothing else beside its comment.
func defaultOnly(column difftypes.ColumnDiff) bool {
	if len(column.Changes) == 0 || column.Rounding != nil || column.ReverseRounding != nil || column.CharsetChange != nil ||
		column.NotNullConstraintNameChange != nil || column.PreviousGeneratedKind != "" || column.TypeNarrows || column.SerialSequence != "" {
		return false
	}
	for key := range column.Changes {
		if key != "default" && key != "default_expr" {
			return false
		}
	}
	return true
}

// viewChanges adds the attached-setting changes of views and materialized
// views to the request, and binds the name of each view for the operations its
// owner contributes. Whether the common plan writes a view again, its owner
// learns from the effects of the steps that drop and create it.
func viewChanges(request *featureplan.Request, names map[objectidentity.Key]string, diff *difftypes.SchemaDiff) {
	for _, view := range diff.ViewsModified {
		if len(view.FeatureChanges) == 0 {
			continue
		}
		request.Changes = append(request.Changes, view.FeatureChanges...)
		names[view.FeatureChanges[0].Subject.Key()] = view.ViewName
	}
	for _, view := range diff.MaterializedViewsModified {
		if len(view.FeatureChanges) == 0 {
			continue
		}
		request.Changes = append(request.Changes, view.FeatureChanges...)
		names[view.FeatureChanges[0].Subject.Key()] = view.ViewName
	}
}

// replacementEffects are the effects of the replacement drops the plan
// emitted: each drops its view, and the phase after storage creates it again.
// A view whose drop was not emitted, such as on a target without materialized
// views, is not replaced and has neither effect.
func replacementEffects(builder objectidentity.Builder, drops []ast.Node) (dropEffects, createEffects []plangraph.Effect) {
	for _, node := range drops {
		drop, ok := node.(*ast.DropMaterializedViewNode)
		if !ok {
			continue
		}
		subject := builder.SchemaScoped(objectidentity.KindMatView, drop.Name)
		dropEffects = append(dropEffects, plangraph.Effect{Subject: subject, Action: plangraph.Drop})
		createEffects = append(createEffects, plangraph.Effect{Subject: subject, Action: plangraph.Create})
	}
	return dropEffects, createEffects
}

// rewrittenViewEffects are the effects of the statements in nodes that write a
// plain view again, for the views changes names: each creates its view as the
// declaration states it.
func rewrittenViewEffects(nodes []ast.Node, changes []schemaext.ChangeRecord, builder objectidentity.Builder) []plangraph.Effect {
	changed := make(map[objectidentity.Key]bool)
	for _, change := range changes {
		changed[change.Subject.Key()] = change.Subject.Kind == objectidentity.KindView
	}
	var effects []plangraph.Effect
	for _, node := range nodes {
		create, ok := node.(*ast.CreateViewNode)
		if !ok {
			continue
		}
		if subject := builder.SchemaScoped(objectidentity.KindView, create.Name); changed[subject.Key()] {
			effects = append(effects, plangraph.Effect{Subject: subject, Action: plangraph.Create})
		}
	}
	return effects
}

// withoutRebuiltChanges drops the changes of a table's own storage and of its
// skipping indexes, which a table created again from its declaration already
// carries.
func withoutRebuiltChanges(changes []schemaext.ChangeRecord) []schemaext.ChangeRecord {
	return slices.DeleteFunc(slices.Clone(changes), func(change schemaext.ChangeRecord) bool {
		kind := change.Value.Kind()
		return kind == chdiff.TableKind || kind == chdiff.IndexKind || kind == chdiff.ColumnKind
	})
}

// rebuildStepIDs adds one step to the common plan for each rebuilt table, and
// the common step its owners read, and returns the steps' identities.
func rebuildStepIDs(common *plangraph.Contribution[[]ast.Node], steps *[]featureplan.CommonStep, builder objectidentity.Builder, rebuilds tableRebuilds) []plangraph.StepID {
	var ids []plangraph.StepID
	for i, rebuild := range rebuilds {
		id := plangraph.StepID{Owner: common.Owner, Name: fmt.Sprintf("rebuild/%d", i)}
		effects := []plangraph.Effect{{Subject: tableID(builder, rebuild.name), Action: plangraph.Alter}}
		*steps = append(*steps, featureplan.CommonStep{ID: id, Parent: rebuild.subject, Effects: slices.Clone(effects), Transaction: plangraph.TransactionForbidden})
		common.Steps = append(common.Steps, plangraph.Step[[]ast.Node]{
			ID: id, Payload: rebuild.nodes, Effects: effects, Transaction: plangraph.TransactionForbidden, Impact: rebuild.effect,
		})
		ids = append(ids, id)
	}
	return ids
}

// tableID is the identity of a table the diff names by its model name.
//
// A model name double-quotes a part that holds a dot, a quote or a backtick,
// and the captured tables hold their logical components, as the shared planner
// builds them. [objectidentity.Builder.Table] keeps the quotes of such a name
// in the key on ClickHouse, which folds no case, so a table named t`q would
// take one identity here and another in the capture: the feature host then
// refuses the plan with "feature table name disagrees with its captured
// identity". A name that does not parse keeps the spelling it has.
func tableID(builder objectidentity.Builder, name string) objectidentity.ID {
	if ref, ok := tableref.Parse(name); ok {
		return builder.TableParts(ref.Schema, ref.Name)
	}
	return builder.Table(name)
}

// columnID is the identity of a column of the table the diff names by its
// model name, read the way [tableID] reads the table.
func columnID(builder objectidentity.Builder, table, column string) objectidentity.ID {
	if ref, ok := tableref.Parse(table); ok {
		return builder.ColumnParts(ref.Schema, ref.Name, column)
	}
	return builder.Column(table, column)
}
