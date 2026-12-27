package providerhost

import (
	"context"
	"fmt"
	"slices"

	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/featureplan"
	"ptah.run/core/planext"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/deporder"
	"ptah.run/internal/modelast"
	"ptah.run/internal/tableref"
	"ptah.run/provider-sdk/provider"
)

type commonPlanner struct {
	options       planext.Options
	target        string
	assessParents bool
	transactions  bool
	commonTables  bool
	// commonObjects plans the views, sequences, roles, grants and comments a
	// provider carries on the common-object wire.
	commonObjects bool
	// comments sets the comments of a table the plan creates, and of a column
	// it adds, with steps of their own: the engine carries comments on the
	// common-object wire, and the common table message has no place for one.
	comments bool
	// indexes plans the common indexes of the tables a provider owns: the
	// provider reports the indexes a table holds, so the comparison has a
	// current side, and claims the steps that add and drop them.
	indexes bool
	// renames plans an index the comparison pairs with one declared under
	// another name as one step the owner claims, which keeps the index.
	renames bool
	// observedKeys reads the primary key a provider table holds, in key
	// order, so the comparison reports a change of it.
	observedKeys bool
	// keys hands such a change to the table's owner, which plans it.
	keys bool
	// observedConstraints reads the foreign keys and CHECKs a provider table
	// holds, so the comparison reports a change of one.
	observedConstraints bool
	// constraints hands such a change to the table's owner, which plans it.
	constraints bool
	// observedUnique reads the UNIQUE constraints a provider table holds as
	// well, and constraints hands their change to the owner too.
	observedUnique bool
	// namespaces plans the schemas a plan needs and the ones it reverses
	// through a provider whose reads list them; see namespaceSteps.
	namespaces bool
	selections *scopeSelections
}

// commonObjectFields are the diff fields of the common objects beyond
// tables, and the context they bring, which a provider that carries them on
// the common-object wire receives.
var commonObjectFields = []string{"SequencesAdded", "SequencesRemoved", "SequencesModified", "ViewsAdded", "ViewsRemoved", "ViewsModified",
	"MaterializedViewsAdded", "MaterializedViewsRemoved", "MaterializedViewsModified", "ObjectCommentsChanged", "DeclaredViewLikes",
	"CurrentGrants", "RolesAdded", "RolesRemoved", "RolesModified", "RoleMembershipsAdded", "RoleMembershipsRemoved", "RoleMembershipsModified",
	"GrantsAdded", "GrantsRemoved", "GrantOptionsAdded", "GrantOptionsRevoked"}

func (p commonPlanner) GenerateMigrationAST(ctx context.Context, runtime featureplan.Runtime, diff *difftypes.SchemaDiff) ([]ast.Node, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if diff == nil {
		return nil, fmt.Errorf("provider planner requires a diff")
	}
	// Without the common-table contract the host cannot interpret a table
	// operation itself. A provider that owns the lifecycle declares parent
	// kinds, assesses each captured creation and column change, and claims the
	// host's placeholder.
	if !p.commonTables && !p.assessParents && (len(diff.TablesAdded) > 0 || len(diff.TablesModified) > 0 || len(diff.TablesRemoved) > 0) {
		return nil, unsupported("common table planning without " + provider.CommonTableIdentityFeature)
	}
	// The common statements below carry no comment, existence guard or
	// CASCADE, so the statement style changes nothing here. Owner operations
	// receive the style in their planning request and control their own
	// spelling. Skipped change kinds are not a request a provider can honor:
	// the planning entry in migration/planner removes those changes before
	// this planner is built and passes no kinds, so options that still carry
	// them are refused. The shape is the entry's too: it rewrites what this planner
	// returns, and an engine that states no catalog form keeps it as it is. The
	// statements below scan no table for the rows a CHECK refuses, so a plan
	// asked for without those scans is the plan they write. A table moved to
	// another schema is the entry's decision too: it refuses the drop and the
	// create before it builds this planner, unless RecreateMovedTables asks for
	// them, and MovedTablesRequest is only the wording of that refusal. Neither
	// asks this planner for anything.
	if err := onlyFields(p.options, "Shape", "TableRebuildRequest", "Capabilities", "Statements", "AllowTableRebuild", "OnlineAlter",
		"ConcurrentIndexes", "ConcurrentIndexRefs", "ConcurrentIndexDrops", "ConcurrentIndexDropRefs", "OmitNullBackfill", "SkipCheckScan",
		"RecreateMovedTables", "MovedTablesRequest"); err != nil {
		return nil, err
	}
	// Matched and FeatureCounts count the objects a comparison paired and an
	// owner compared, for the drift report. They are not changes, and a plan
	// that refused them would refuse every diff that keeps a table or that a
	// provider's comparison counted.
	common, err := p.commonObjectSteps(diff)
	if err != nil {
		return nil, err
	}
	indexes, err := p.indexChanges(diff)
	if err != nil {
		return nil, err
	}
	// An index is dropped before the tables and columns change, so a
	// replacement drops the held index before it creates the declared one
	// under the same name, and is added once its columns exist. A rename
	// neither frees nor takes a name another index change uses: the
	// comparison pairs only names the other side does not hold.
	ahead, behind := indexRemovalPlacement(diff.EffectiveIdentifierSemantics(p.target), slices.Concat(indexes.removals, indexes.renames))
	// A schema is created before anything the plan puts in it, and removed
	// after everything the plan removes, which may be in it.
	namespaceCreations, namespaceRemovals := p.namespaceSteps(diff)
	nodes := slices.Concat(namespaceCreations, common.before, ahead, common.prepared)
	var columnRemovals []ast.Node
	ordered := diff.TablesAdded.InDependencyOrder()
	if len(ordered) != len(diff.TablesAdded) {
		return nil, fmt.Errorf("provider planner received incomplete or duplicate table creations")
	}
	for _, creation := range ordered {
		created, err := p.creationNodes(creation)
		if err != nil {
			return nil, err
		}
		nodes = append(nodes, created...)
	}
	nodes = append(nodes, behind...)
	for _, table := range diff.TablesModified {
		additions, removals, err := p.alterations(table)
		if err != nil {
			return nil, err
		}
		nodes = append(nodes, additions...)
		columnRemovals = append(columnRemovals, removals...)
	}
	nodes = append(nodes, indexes.additions...)
	creationStart := len(nodes)
	nodes = append(nodes, common.after...)
	removalStart := len(nodes)
	nodes = append(nodes, columnRemovals...)
	for _, removal := range diff.TablesRemoved {
		if !removal.Current.HasTable() {
			return nil, fmt.Errorf("provider planner requires captured table state")
		}
	}
	// A removed table is dropped after the removed tables whose foreign keys,
	// as the read reports them, reference it: the declaration names neither,
	// and a provider that drops each table in its own step in place of the
	// host's cannot reorder steps the host chains.
	references := diff.TablesRemoved.ObservedReferences(diff.EffectiveIdentifierSemantics(p.target))
	for _, name := range deporder.TableDropOrderWithObservedDependencies(diff.TablesRemoved.Names(), diff.DeclaredTables, diff.DeclaredTableDependencies, references) {
		if !p.commonTables {
			nodes = append(nodes, &pendingTableDrop{name: name})
			continue
		}
		nodes = append(nodes, &ast.DropTableNode{Name: name})
	}
	nodes = append(nodes, common.last...)
	nodes = append(nodes, namespaceRemovals...)
	return p.schedule(ctx, runtime, diff, nodes, creationStart, removalStart)
}

// indexRemovalPlacement places the index removals and renames of a plan ahead
// of the table creations or behind them, and returns the steps for each
// place; one of the two is empty. Where an engine scopes an index name to its
// table, no table the plan creates can hold the name of an index another
// table drops, so the creations come first, as the YDB engine built into
// Ptah at 74de0b65b planned them: its plan wrote every CREATE TABLE ahead of
// the DROP INDEX statements of the tables it kept. Where names share a
// schema, the index is dropped first, so a new table can take its name.
func indexRemovalPlacement(semantics identifier.Semantics, steps []ast.Node) (ahead, behind []ast.Node) {
	if semantics.IndexNamespace == identifier.IndexNamespaceTable {
		return nil, steps
	}
	return steps, nil
}

// commonObjectSteps plans the common objects beyond tables for a provider
// that carries them. It first refuses a diff field the planner has no step
// for; for a provider without the common-object wire that includes every
// mutation field of those objects. CurrentNotDescribed is observation
// context even when none of those objects is writable; refusing it would
// block table changes merely because access was not inspected.
// CurrentOutOfScope is observation context too: a provider changes a table
// with statements of its own, and a selector that keeps a column out of scope
// asks it to change nothing about the column.
func (p commonPlanner) commonObjectSteps(diff *difftypes.SchemaDiff) (commonObjectPlan, error) {
	if len(diff.CurrentOwners) != 0 {
		// The comparison carries owners only for an engine name whose
		// descriptor manages them, so the provider serves a built-in name.
		// The projection below refuses the field too; this says why.
		return commonObjectPlan{}, fmt.Errorf("%w: the provider serves engine %q, whose views a plan gives back their owners "+
			"when it creates them again, and the experimental provider contract does not support SchemaDiff.CurrentOwners; "+
			"serve an engine name of the provider's own", ptaherr.ErrUnsupportedFeature, p.target)
	}
	// The declared tables, schemas, foreign keys and constraint hosts are
	// context a planner reads, not changes: DeclaredForeignKeys holds every
	// foreign key the declaration states, changed or not. ConnectedAccount is
	// the account the read ran as, which every comparison against a database
	// records; the host's definer rules read it, and a provider plans its own
	// statements, so refusing it would refuse every plan made from a read.
	// UnmanagedOwnerPrivileges, UnmanagedRoleMemberships, UnmanagedDenies,
	// UnmanagedFeatures, UnvalidatedTarget, UndecidedExpressions,
	// InvalidIndexesReplaced and KeptTablesDeclared are diagnostics a report
	// prints beside its result: Ptah plans nothing for them on any target, so
	// refusing them would refuse a plan that has nothing to do with them.
	// RebuiltTypeColumns says which columns a changed type has, and the
	// provider that owns the type reads the columns itself.
	fields := []string{"TablePreparation", "IdentifierSemantics", "TablesAdded", "TablesRemoved", "TablesModified",
		"DeclaredTables", "DeclaredSchemas", "HeldSchemas", "DeclaredForeignKeys", "DeclaredConstraintHosts", "ObservedConstraintHosts",
		"DeclaredTableDependencies", "Features", "FeatureChanges", "CurrentDatabasePath", "CurrentNotDescribed", "CurrentOutOfScope", "Matched", "FeatureCounts",
		"ConnectedAccount", "UnmanagedOwnerPrivileges", "UnmanagedRoleMemberships", "UnmanagedDenies", "UnmanagedFeatures", "UnvalidatedTarget",
		"UndecidedExpressions", "InvalidIndexesReplaced", "KeptTablesDeclared", "RebuiltTypeColumns"}
	if p.commonObjects {
		fields = append(fields, commonObjectFields...)
	}
	if p.namespaces {
		// A schema the comparison adds, or a rollback removes, is a step of
		// its own; see namespaceSteps.
		fields = append(fields, "SchemasAdded", "SchemasRemoved")
	}
	if p.ownsIndexes() {
		// An owner of the table lifecycle receives a table's indexes in the
		// table it creates or alters; planningContext refuses an index of any
		// other table.
		fields = append(fields, "IndexesAdded", "IndexesRemoved", "DeclaredIndexes")
		if p.renames {
			// A paired index travels as a rename step; see indexChanges.
			fields = append(fields, "IndexesRenamed")
		}
		if p.comments {
			// The comment of such an index travels on the common-object
			// wire; see indexCommentNodes.
			fields = append(fields, "IndexCommentsChanged")
		}
	}
	// A constraint of a table an owner creates or drops travels with the
	// table, and a changed primary key, foreign key or CHECK of a kept table
	// reaches its owner as an alteration of the table; see
	// constraintChanges. Any other constraint stays refused.
	if err := p.constraintChanges(diff); err != nil {
		return commonObjectPlan{}, err
	}
	fields = append(fields, "ConstraintsAdded", "ConstraintsRemoved")
	if p.observedConstraints {
		// A removed foreign key's columns, which order a built-in plan's
		// column removals; the engine plans its own order.
		fields = append(fields, "ForeignKeysRemovedWithTables")
	}
	if err := onlyFields(*diff, fields...); err != nil {
		return commonObjectPlan{}, err
	}
	if !p.commonObjects {
		return commonObjectPlan{}, nil
	}
	return p.planCommonObjects(diff)
}

func (p commonPlanner) alterations(table difftypes.TableDiff) (nodes, removals []ast.Node, err error) {
	// UndoesAddedColumns says how a removal came about, and a provider plans the
	// removal the same either way.
	fields := []string{"TableName", "ColumnsAdded", "ColumnsRemoved", "UndoesAddedColumns", "Desired", "Current", "ColumnKeyNames", "ServerNamedChecks", "FeatureChanges"}
	ownedColumns := p.ownsColumns()
	if ownedColumns {
		// The owner receives complete captured columns and must account for
		// the parent change. Shared column spellings cannot preempt that decision.
		fields = append(fields, "ColumnsModified")
	}
	if p.commonObjects {
		// A comment travels on the common-object wire; see commentNodes. A
		// column change other than its comment is not one the wire carries.
		fields = append(fields, "CommentChange", "ColumnsModified")
		for _, column := range table.ColumnsModified {
			if !ownedColumns && !commentOnly(column) {
				return nil, nil, unsupported(fmt.Sprintf("changing column %s of table %s beyond its comment", column.ColumnName, table.TableName))
			}
		}
	}
	if err := onlyFields(table, fields...); err != nil {
		return nil, nil, err
	}
	if !table.Desired.HasTable() || !table.Current.HasTable() {
		return nil, nil, fmt.Errorf("provider planner requires both captured table states")
	}
	name := tableref.CanonicalExact(table.Desired.Table.Schema, table.Desired.Table.Name)
	nodes = make([]ast.Node, 0, len(table.ColumnsAdded))
	for _, field := range table.ColumnsRemoved {
		if !p.commonTables {
			removals = append(removals, &pendingColumnChange{table: name, column: field.Name})
			continue
		}
		removals = append(removals, &ast.AlterTableNode{Name: name, Operations: []ast.AlterOperation{&ast.DropColumnOperation{ColumnName: field.Name}}})
	}
	for _, field := range table.ColumnsAdded {
		if !p.commonTables {
			added, err := p.ownedColumnAddition(name, field)
			if err != nil {
				return nil, nil, err
			}
			nodes = append(nodes, added...)
			continue
		}
		comment := ""
		if p.comments {
			comment, field.Comment = field.Comment, ""
		}
		column, err := commonColumn(field)
		if err != nil {
			return nil, nil, err
		}
		nodes = append(nodes, &ast.AlterTableNode{Name: name, Operations: []ast.AlterOperation{&ast.AddColumnOperation{Column: column}}})
		if comment != "" {
			nodes = append(nodes, commentStep(name, field.Name, comment))
		}
	}
	return nodes, removals, nil
}

// ownedColumnAddition is the step that adds field to the table name for an
// owner of the table lifecycle. The owner interprets the whole declaration, so
// the operand keeps every property the field carries. Its comment is also set
// with a step of its own on an engine that carries comments on the
// common-object wire, as for a common column.
func (p commonPlanner) ownedColumnAddition(name string, field schemamodel.Field) ([]ast.Node, error) {
	if field.Name == "" || field.Type == "" {
		return nil, fmt.Errorf("provider column requires a name and type")
	}
	nodes := []ast.Node{&pendingColumnChange{table: name, column: field.Name, added: modelast.FromField(field, nil, p.target)}}
	if p.comments && field.Comment != "" {
		nodes = append(nodes, commentStep(name, field.Name, field.Comment))
	}
	return nodes, nil
}

// commentOnly reports a column change that changes the column's comment and
// nothing else, which the comparison may also record among its changes.
func commentOnly(column difftypes.ColumnDiff) bool {
	if column.CommentChange == nil || column.NotNullConstraintNameChange != nil || column.CurrentSequenceRestart != "" {
		return false
	}
	for attribute := range column.Changes {
		if attribute != "comment" {
			return false
		}
	}
	return true
}
