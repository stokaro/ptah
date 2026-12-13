package mysql

import (
	"slices"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/internal/deporder"
	"ptah.run/internal/objectlookup"
	"ptah.run/internal/sqlservercolumnchange"
	"ptah.run/internal/tableref"
)

// viewHandovers are the views and materialized views a plan drops for good
// while it creates a table under the same name. MySQL, MariaDB and SQL Server
// keep tables and views in one namespace and refuse the table's CREATE while
// the view holds the name: measured on MySQL 26.10 and MariaDB 12.3, CREATE
// TABLE v answers Error 1050 (42S01) "Table 'v' already exists" while a view v
// exists. So each such drop moves ahead of the tables the plan creates, rather
// than waiting for the removal phase near the end of the plan.
//
// The drops are moved rather than added: [Planner.removeViews] and
// [Planner.removeMaterializedViews] skip a view a handover drops, so the plan
// names each object once. A view that only changes is replaced in place and is
// no handover. The move needs the revokes on the view to run first, as they do
// on the targets [Planner.revokesFirst] names; Oracle revokes in the removal
// phase, where a revoke on a view a handover dropped would name the new table,
// so it keeps the removal-phase order.
type viewHandovers struct {
	// drops are the DROP statements, views first, in the order the diff
	// lists them.
	drops []ast.Node
	// views and materializedViews are the removals drops covers, by the
	// spelling the diff carries.
	views, materializedViews []string
}

// planViewHandovers finds the view handovers of diff. A name matches under
// the identity rule of the target, since a read qualifies what a declaration
// leaves bare.
func (p *Planner) planViewHandovers(diff *difftypes.SchemaDiff) viewHandovers {
	var handovers viewHandovers
	if diff == nil || !p.revokesFirst() {
		return handovers
	}
	semantics := diff.EffectiveIdentifierSemantics(p.targetDialect())
	tablesAdded := diff.TablesAdded.Names()
	readHolders := p.holdersReadByCreations(diff, semantics)
	checkNames := sqlservercolumnchange.TakenNames(p.targetDialect(), diff, semantics)
	for _, view := range diff.ViewsRemoved {
		if objectlookup.Contains(tablesAdded, view.Name, semantics) || takenByReadHolder(view.Name, readHolders, semantics) ||
			takenByReleasedCheck(view.Name, checkNames, semantics) {
			handovers.views = append(handovers.views, view.Name)
			handovers.drops = append(handovers.drops, ast.NewDropView(view.Name).SetIfExists())
		}
	}
	for _, view := range diff.MaterializedViewsRemoved {
		if objectlookup.Contains(tablesAdded, view.Name, semantics) {
			handovers.materializedViews = append(handovers.materializedViews, view.Name)
			handovers.drops = append(handovers.drops, ast.NewDropMaterializedView(view.Name).SetIfExists())
		}
	}
	return handovers
}

// holdersReadByCreations answers the feature objects of the desired schema
// that hold a name in the object namespace of their schema
// ([schemaext.SchemaNameHolder]) and that a view or a routine the plan
// creates or replaces reads ([holderReads]), on a target that keeps them in
// one namespace with views. Such a holder has to exist before its reader, so
// a view the plan drops whose name the holder takes goes ahead of the views,
// with the handovers: dropped with the other views, after the views the plan
// creates, it holds the name until after the reader, and the plan is refused
// although the order drop, create the holder, create the reader exists
// (stokaro/ptah#7472). A holder nothing created reads waits for the drop in
// the reclaim window, and its view keeps its place.
func (p *Planner) holdersReadByCreations(diff *difftypes.SchemaDiff, semantics identifier.Semantics) []objectidentity.ID {
	if !p.sharesConstraintNamespace() {
		return nil
	}
	holders := schemaext.SchemaNames(diff.Features.DesiredObjects)
	if len(holders) == 0 {
		return nil
	}
	var bodies []string
	for _, view := range diff.ViewsAdded {
		bodies = append(bodies, view.Body)
	}
	for _, view := range diff.ViewsModified {
		bodies = append(bodies, view.Desired.Body)
	}
	for _, function := range diff.FunctionsAdded {
		bodies = append(bodies, function.Body)
	}
	for _, function := range diff.FunctionsModified {
		bodies = append(bodies, function.Desired.Body)
	}
	var read []objectidentity.ID
	for _, holder := range holders {
		if slices.ContainsFunc(bodies, func(body string) bool {
			return deporder.ReferencesRelation(body, tableref.Canonical(holder.Schema.Source, holder.Name.Source), semantics)
		}) {
			read = append(read, holder)
		}
	}
	return read
}

// takenByReadHolder reports whether one of holders may take the name of the
// view named view in its schema, as the identifier semantics compare names.
func takenByReadHolder(view string, holders []objectidentity.ID, semantics identifier.Semantics) bool {
	if len(holders) == 0 {
		return false
	}
	names := newSchemaNames(objectidentity.NewBuilder(semantics))
	leaf := view
	if ref, ok := tableref.Parse(view); ok {
		leaf = ref.Name
	}
	names.add(view, leaf)
	return slices.ContainsFunc(holders, func(holder objectidentity.ID) bool {
		may, _ := names.holds(holder)
		return may
	})
}

// takenByReleasedCheck reports whether a CHECK the server named that a SQL
// Server column change adds back under a name of its own takes the name of
// the view named view ([sqlservercolumnchange.TakenName]). The CHECK comes
// back after the column changes, ahead of the removal phase, so such a view
// goes with the handovers: dropped with the other views, it still holds the
// name, and the ADD fails with error 2714 (stokaro/ptah#7415). The rollback
// drops the CHECK with the column changes, ahead of the views it creates.
func takenByReleasedCheck(view string, names []sqlservercolumnchange.TakenName, semantics identifier.Semantics) bool {
	return slices.ContainsFunc(names, func(name sqlservercolumnchange.TakenName) bool {
		return name.HeldBy("", view, semantics)
	})
}

// handsOverView reports whether a handover drops the view named name.
func (h viewHandovers) handsOverView(name string) bool {
	return slices.Contains(h.views, name)
}

// handsOverMaterializedView reports whether a handover drops the
// materialized view named name.
func (h viewHandovers) handsOverMaterializedView(name string) bool {
	return slices.Contains(h.materializedViews, name)
}

// tableHandovers are the tables a plan drops for good while it creates a view
// or a materialized view under the same name, the other direction of
// [viewHandovers]: measured on MySQL 26.10, CREATE VIEW v answers Error 1050
// while a table v exists. Each such table is dropped ahead of the views the
// plan creates.
//
// A table cannot go while a foreign key names it, and its own foreign keys
// are dropped by name before it goes, so the foreign keys the plan removes
// move ahead of it too, all of them: a removal does not say which table a key
// references. Moved earlier, a key removal still runs after the column changes
// that release keys over changed columns. Its triggers go with the table, as
// DROP TABLE takes them, so the trigger block leaves them out.
//
// Only the MySQL family moves a table: it plans no DROP INDEX for an index of
// a table the plan drops ([Planner.tableGoes]), where SQL Server and Oracle do,
// and those would then name the new view.
type tableHandovers struct {
	// drops are the foreign key drops and then the DROP TABLE statements.
	drops []ast.Node
	// tables are the removals drops covers, by the spelling the diff carries.
	tables []string
	// foreignKeys are the foreign key removals drops covers, for the removal
	// phase to skip.
	foreignKeys map[constraintHostKey]struct{}
	// semantics is the identity rule a trigger's table is matched by.
	semantics identifier.Semantics
}

// planTableHandovers finds the table handovers of diff, dropping the foreign
// keys the plan removes but those bracketDropped holds, which an earlier step
// dropped already.
func (p *Planner) planTableHandovers(diff *difftypes.SchemaDiff, bracketDropped map[constraintHostKey]struct{}) tableHandovers {
	var handovers tableHandovers
	if diff == nil || !p.isMySQLFamily() {
		return handovers
	}
	semantics := diff.EffectiveIdentifierSemantics(p.targetDialect())
	handovers.semantics = semantics
	viewLikesAdded := slices.Concat(diff.ViewsAdded.Names(), diff.MaterializedViewsAdded.Names())
	for _, name := range diff.TablesRemoved.Names() {
		if objectlookup.Contains(viewLikesAdded, name, semantics) {
			handovers.tables = append(handovers.tables, name)
		}
	}
	if len(handovers.tables) == 0 {
		return handovers
	}
	foreignKeysOnly := *diff
	foreignKeysOnly.ConstraintsRemoved = slices.DeleteFunc(slices.Clone(diff.ConstraintsRemoved), func(info difftypes.ConstraintRemovalInfo) bool {
		return !strings.EqualFold(info.Type, "FOREIGN KEY")
	})
	handovers.drops = p.removeConstraints(handovers.drops, &foreignKeysOnly, bracketDropped)
	// A key the call skipped, because another step owns its drop, is skipped
	// by the removal phase for the same reason, so every key it was handed
	// is covered.
	handovers.foreignKeys = make(map[constraintHostKey]struct{}, len(foreignKeysOnly.ConstraintsRemoved))
	for _, info := range foreignKeysOnly.ConstraintsRemoved {
		handovers.foreignKeys[info.Identity] = struct{}{}
	}
	for _, name := range handovers.tables {
		handovers.drops = append(handovers.drops, ast.NewDropTable(name).SetIfExists())
	}
	return handovers
}

// handsOverTable reports whether a handover drops the table named name.
func (h tableHandovers) handsOverTable(name string) bool {
	return slices.Contains(h.tables, name)
}

// withoutTheirTriggers returns diff without the removals of the triggers on a
// table a handover drops, which DROP TABLE took, and diff itself where there
// are none.
func (h tableHandovers) withoutTheirTriggers(diff *difftypes.SchemaDiff) *difftypes.SchemaDiff {
	if len(h.tables) == 0 {
		return diff
	}
	trimmed := *diff
	trimmed.TriggersRemoved = slices.DeleteFunc(slices.Clone(diff.TriggersRemoved), func(ref difftypes.TriggerRef) bool {
		return objectlookup.Contains(h.tables, ref.TableName, h.semantics)
	})
	return &trimmed
}
