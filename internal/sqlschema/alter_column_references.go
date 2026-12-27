package sqlschema

import (
	"fmt"
	"slices"

	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/deporder"
	"ptah.run/internal/viewcolumns"
)

func tableFacetColumnReference(target alterTarget, column string) string {
	for _, kind := range target.table.Facets.Kinds() {
		value, _, _ := target.table.Facets.Get(kind)
		if holder, ok := value.(schemaext.ExpressionHolder); ok && holderNamesColumn(target, holder, column) {
			return fmt.Sprintf("table property %s of %s", kind, target.qualified)
		}
	}
	return ""
}

func holderNamesColumn(target alterTarget, holder schemaext.ExpressionHolder, column string) bool {
	return slices.ContainsFunc(holder.Expressions(), func(expression string) bool {
		return expressionMentions(target, expression, column)
	})
}

func queryColumnReference(target alterTarget, database *schemamodel.Database, column string) string {
	semantics := identifier.ForDialect(target.sourcePlatform)
	readsColumn := func(query string) bool {
		return deporder.QueryReadsRelation(query, target.qualified, target.sourcePlatform, semantics) &&
			(expressionMentions(target, query, column) || viewcolumns.ProjectsWildcard(query, target.sourcePlatform))
	}
	for _, view := range database.Views {
		if readsColumn(view.Body) {
			return fmt.Sprintf("view %s", view.Name)
		}
	}
	for _, view := range database.MaterializedViews {
		if readsColumn(view.Body) {
			return fmt.Sprintf("materialized view %s", view.Name)
		}
	}
	for _, trigger := range database.Triggers {
		expressions := []string{trigger.Event, trigger.When, trigger.Body}
		if target.reachesTable(trigger.Table) && slices.ContainsFunc(expressions, func(expression string) bool {
			return expressionMentions(target, expression, column)
		}) {
			return fmt.Sprintf("trigger %s", trigger.Name)
		}
	}
	for _, policy := range database.RLSPolicies {
		if target.reachesTable(policy.Table) &&
			(expressionMentions(target, policy.UsingExpression, column) ||
				expressionMentions(target, policy.WithCheckExpression, column)) {
			return fmt.Sprintf("policy %s", policy.Name)
		}
	}
	for _, ref := range database.FeatureObjects.Refs() {
		if childTable(target.databases, ref, target.sourcePlatform) != target.table {
			continue
		}
		object, found, _ := database.FeatureObjects.Get(ref)
		if holder, ok := object.Value.(schemaext.ExpressionHolder); found && ok && holderNamesColumn(target, holder, column) {
			return fmt.Sprintf("object %s", ref)
		}
	}
	return ""
}

// Column privileges follow the column's identity through a rename and end
// when the column is dropped. An empty column list would grant table access.
func (t alterTarget) updateColumnGrants(oldName, newName string) {
	for _, database := range t.databases {
		database.Grants = t.changedColumnGrants(database.Grants, oldName, newName)
		database.DeniedGrants = t.changedColumnGrants(database.DeniedGrants, oldName, newName)
		database.RevokedGrants = t.changedColumnGrants(database.RevokedGrants, oldName, newName)
	}
}

func (t alterTarget) changedColumnGrants(grants []schemamodel.Grant, oldName, newName string) []schemamodel.Grant {
	kept := grants[:0]
	for _, grant := range grants {
		if len(grant.Columns) != 0 && t.reachesTable(grant.OnTable) {
			columns := make([]string, 0, len(grant.Columns))
			for _, name := range grant.Columns {
				if t.reachesColumn(name, oldName) {
					name = newName
				}
				if name != "" {
					columns = append(columns, name)
				}
			}
			if len(columns) == 0 {
				continue
			}
			grant.Columns = columns
		}
		kept = append(kept, grant)
	}
	clear(grants[len(kept):])
	return kept
}
