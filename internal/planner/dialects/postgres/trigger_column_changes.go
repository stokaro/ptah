package postgres

import (
	"fmt"
	"slices"

	"ptah.run/catalog"
	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/deporder"
	"ptah.run/internal/modelast"
	"ptah.run/internal/tableref"
	"ptah.run/internal/triggerdef"
)

type triggerHost struct{ table, name string }

func triggerHostOf(table, name string, semantics identifier.Semantics) triggerHost {
	return triggerHost{semantics.QualifiedTableIdentityKey(table), semantics.TableIdentityKey(name)}
}

type triggerColumnChanges struct {
	drops, restores []ast.Node
	removed         map[triggerHost]bool
}

// planTriggerColumnChanges takes down triggers whose UPDATE OF or WHEN reads
// a retyped column. PostgreSQL refuses the type change while it holds them,
// including when the trigger itself is being changed or removed.
func (p *Planner) planTriggerColumnChanges(diff *difftypes.SchemaDiff, semantics identifier.Semantics) (triggerColumnChanges, error) {
	plan := triggerColumnChanges{removed: make(map[triggerHost]bool)}
	declared := make(map[triggerHost]schemamodel.Trigger, len(diff.DeclaredTriggers))
	for _, trigger := range diff.DeclaredTriggers {
		declared[triggerHostOf(trigger.Table, trigger.Name, semantics)] = trigger
	}
	added, modified := make(map[triggerHost]bool), make(map[triggerHost]bool)
	removed := make(map[triggerHost]difftypes.TriggerRef)
	for _, trigger := range diff.TriggersAdded {
		added[triggerHostOf(trigger.TableName, trigger.TriggerName, semantics)] = true
	}
	for _, trigger := range diff.TriggersModified {
		host := triggerHostOf(trigger.TableName, trigger.TriggerName, semantics)
		modified[host] = true
		declared[host] = trigger.Desired
	}
	for _, trigger := range diff.TriggersRemoved {
		removed[triggerHostOf(trigger.TableName, trigger.TriggerName, semantics)] = trigger
	}
	seen := make(map[triggerHost]bool)
	for _, table := range diff.TablesModified {
		for _, trigger := range blockingTriggers(table, semantics) {
			host := triggerHostOf(trigger.Table, trigger.Name, semantics)
			if seen[host] || added[host] {
				continue
			}
			seen[host] = true
			if removal, leaves := removed[host]; leaves {
				plan.drops = p.removeTriggers(plan.drops, &difftypes.SchemaDiff{TriggersRemoved: []difftypes.TriggerRef{removal}})
				plan.removed[host] = true
				continue
			}
			desired, known := declared[host]
			if !known || desired.Name == "" || desired.WhenUnread || trigger.WhenUnread {
				return triggerColumnChanges{}, fmt.Errorf("%w: trigger %q on %s must be restored after its column type changes, but its definition is unavailable", ptaherr.ErrUnsupportedFeature, trigger.Name, trigger.Table)
			}
			plan.drops = append(plan.drops, ast.NewDropTrigger(trigger.Name, trigger.Table).SetExternalFunction())
			if !modified[host] {
				create := modelast.FromTrigger(desired)
				if trigger.ExecuteFunction != "" {
					create.SetFunctionName(trigger.ExecuteFunction).SetExternalFunction()
				}
				plan.restores = append(plan.restores, create)
			}
		}
	}
	return plan, nil
}

// blockingTriggers reads catalog dependencies and the captured definition,
// which also supplies references during offline replay.
func blockingTriggers(table difftypes.TableDiff, semantics identifier.Semantics) []catalog.Trigger {
	var columns []string
	for _, column := range table.ColumnsModified {
		if _, retyped := column.Changes["type"]; retyped {
			columns = append(columns, column.ColumnName)
		}
	}
	if len(columns) == 0 {
		return nil
	}
	matches := func(name string) bool {
		return slices.ContainsFunc(columns, func(column string) bool {
			return semantics.ColumnIdentityKey(column) == semantics.ColumnIdentityKey(name)
		})
	}
	held := make(map[triggerHost]catalog.Trigger, len(table.Current.Triggers))
	var blockers []catalog.Trigger
	for _, trigger := range table.Current.Triggers {
		held[triggerHostOf(trigger.Table, trigger.Name, semantics)] = trigger
		if triggerReadsColumn(trigger, columns, matches) {
			blockers = append(blockers, trigger)
		}
	}
	for _, dependent := range table.Current.ColumnDependents {
		if dependent.Kind != catalog.ColumnDependentTrigger || !slices.ContainsFunc(dependent.Columns, matches) {
			continue
		}
		host := triggerHostOf(dependent.Host, dependent.Name, semantics)
		trigger, known := held[host]
		if !known {
			trigger = catalog.Trigger{Table: dependent.Host, Name: dependent.Name}
		}
		blockers = append(blockers, trigger)
	}
	return blockers
}

func triggerReadsColumn(trigger catalog.Trigger, columns []string, matches func(string) bool) bool {
	for _, event := range triggerdef.Events(trigger.Event) {
		for _, written := range event.Columns {
			if name, ok := tableref.Parse(written); ok && matches(name.Name) {
				return true
			}
		}
	}
	return slices.ContainsFunc(columns, func(column string) bool {
		return deporder.ReferencesIdentifier(trigger.When, tableref.Canonical("new", column)) ||
			deporder.ReferencesIdentifier(trigger.When, tableref.Canonical("old", column))
	})
}
