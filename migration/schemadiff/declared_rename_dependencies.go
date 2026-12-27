package schemadiff

import (
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/platform/descriptor"
	"ptah.run/core/schemaext"
	"ptah.run/internal/deporder"
	"ptah.run/internal/tableref"
)

// renameDependencies checks for held objects whose behavior the structural
// projection cannot establish. A refusal is preferable to a follow-up drop
// or replacement inferred from stale text in the pre-rename observation.
type renameDependencies struct {
	renameScope
	table  *catalog.Table
	change tableRenameChanges
}

func (s renameScope) validateDependencies(table *catalog.Table, change tableRenameChanges) error {
	dep := renameDependencies{renameScope: s, table: table, change: change}
	if err := dep.refuseScopeParts(); err != nil {
		return err
	}
	if err := dep.refuseUnprojectableTable(); err != nil {
		return err
	}
	if err := dep.refuseIndexAndConstraintExpressions(); err != nil {
		return err
	}
	return dep.refuseDependentDefinitions()
}

func (r renameDependencies) refuse(kind, name string) error {
	return refuseRename("cannot rename %s while it has %s %s that needs review", r.table.QualifiedName(), kind, name)
}

func (r renameDependencies) same(table string) bool {
	return r.key(table) == r.key(r.table.QualifiedName())
}

func (r renameDependencies) columnChanged(name string) bool {
	return slices.ContainsFunc(r.change.columns, func(change difftypes.DeclaredRename) bool {
		return r.semantics.ColumnIdentityKey(name) == r.semantics.ColumnIdentityKey(change.From)
	})
}

func (r renameDependencies) columnsChanged(columns []string) bool {
	return slices.ContainsFunc(columns, r.columnChanged)
}

func (r renameDependencies) affected(table string, columns []string) bool {
	return r.same(table) && (r.change.table.From != "" || len(columns) == 0 || r.columnsChanged(columns))
}

func (r renameDependencies) readsRelation(text string) bool {
	return deporder.ReferencesRelation(text, r.table.QualifiedName(), r.semantics)
}

func (r renameDependencies) readsRenamedColumn(text string) bool {
	return slices.ContainsFunc(r.change.columns, func(change difftypes.DeclaredRename) bool {
		return deporder.ReferencesIdentifier(text, tableref.CanonicalExact("", change.From))
	})
}

func (r renameDependencies) expressionChanges(text string) bool {
	if r.readsRenamedColumn(text) {
		return true
	}
	if r.change.table.From == "" {
		return false
	}
	// An expression can qualify a column with its table. In SQLite, for
	// example, a rename updates t.column in CHECK and partial index clauses.
	// ReferencesRelation only finds relation names at the end of a path.
	return r.readsRelation(text) || slices.ContainsFunc(deporder.CodeNameUses(text, r.dialect), func(use deporder.NameUse) bool {
		return len(use.Parts) > 1 && strings.EqualFold(use.Parts[len(use.Parts)-2], r.table.Name)
	})
}

func (r renameDependencies) refuseScopeParts() error {
	for table, blocker := range r.current.TableRemovalBlockers {
		if r.same(table) {
			return r.refuse("unmanaged dependent", blocker.Object)
		}
	}
	for _, blocker := range r.current.RemovalBlockers {
		if r.affected(tableref.CanonicalExact(blocker.Schema, blocker.Table), blocker.Columns) {
			return r.refuse(blocker.Kind, blocker.Name)
		}
	}
	for _, dependent := range r.current.ColumnDependents {
		if r.affected(tableref.CanonicalExact(dependent.Schema, dependent.Table), dependent.Columns) {
			return r.refuse(string(dependent.Kind), dependent.Name)
		}
	}
	for _, held := range r.current.OutOfScope.Tables {
		if r.change.table.From != "" && r.same(held.QualifiedName()) {
			return r.refuse("out-of-scope columns on", held.QualifiedName())
		}
	}
	for _, index := range r.current.OutOfScope.Indexes {
		columns := slices.Concat(index.Columns, index.IncludeColumns)
		if r.affected(index.QualifiedTableName(), columns) || r.same(index.QualifiedTableName()) && r.indexExpressionChanges(index) {
			return r.refuse("out-of-scope index", index.Name)
		}
	}
	for _, constraint := range r.current.OutOfScope.Constraints {
		if r.affected(constraint.QualifiedTableName(), slices.Concat(constraint.ColumnNamesOrDefault(), constraint.IncludeColumns)) ||
			constraint.ForeignTable != nil && r.affected(constraint.QualifiedForeignTableName(), constraint.ForeignColumnsOrDefault()) {
			return r.refuse("out-of-scope constraint", constraint.Name)
		}
	}
	return nil
}

func (r renameDependencies) refuseUnprojectableTable() error {
	if _, ownsShape := schemaext.DefiningKind(r.table.Facets); ownsShape || r.table.Partitioned || len(r.table.Parents) != 0 {
		return r.refuse("a special table definition on", r.table.QualifiedName())
	}
	for _, table := range r.current.Tables {
		if slices.ContainsFunc(table.Parents, r.same) {
			return r.refuse("child table", table.QualifiedName())
		}
	}
	for _, objects := range []schemaext.Objects{r.current.FeatureObjects, r.current.PlanningContextObjects} {
		values, err := objects.All()
		if err != nil {
			return err
		}
		for _, object := range values {
			if !object.Ref.Parent.Empty() && r.same(tableref.CanonicalExact(object.Ref.Schema.Source, object.Ref.Parent.Source)) {
				return r.refuse("engine-managed object", object.Ref.Path())
			}
		}
	}
	for _, column := range r.table.Columns {
		if column.GeneratedExpression != nil && r.expressionChanges(*column.GeneratedExpression) {
			return r.refuse("generated column", column.Name)
		}
	}
	target, _ := platform.Lookup(r.dialect)
	if target.Schemas.Selection == descriptor.SchemaSelectionDatabase {
		for _, grant := range slices.Concat(r.current.Grants, r.current.OutOfScope.Grants) {
			if strings.EqualFold(grant.ObjectType, "TABLE") && r.same(tableref.CanonicalExact(grant.Schema, grant.ObjectName)) &&
				(r.change.table.From != "" || r.columnChanged(grant.Column)) {
				return r.refuse("object privileges for", grant.Role)
			}
		}
	}
	return nil
}

func (r renameDependencies) indexExpressionChanges(index catalog.Index) bool {
	return index.KeyPartsIncomplete || r.expressionChanges(index.Condition) ||
		slices.ContainsFunc(index.Parts, func(part catalog.IndexPart) bool { return r.expressionChanges(part.Expr) })
}

func (r renameDependencies) refuseIndexAndConstraintExpressions() error {
	for _, index := range r.current.Indexes {
		if r.same(index.QualifiedTableName()) && r.indexExpressionChanges(index) {
			return r.refuse("an expression or incomplete definition on index", index.Name)
		}
	}
	for _, constraint := range r.current.Constraints {
		if !r.same(constraint.QualifiedTableName()) {
			continue
		}
		if constraint.CheckClause != nil && r.expressionChanges(*constraint.CheckClause) {
			return r.refuse("check constraint", constraint.Name)
		}
		if r.change.table.From != "" && r.constraintNameChanges(constraint) {
			return r.refuse("engine-renamed constraint", constraint.Name)
		}
	}
	return nil
}

func (r renameDependencies) constraintNameChanges(constraint catalog.Constraint) bool {
	target, _ := platform.Lookup(r.dialect)
	if target.Schemas.Selection != descriptor.SchemaSelectionDatabase {
		return false
	}
	// MySQL-family renames update these names even though an equivalent
	// named key with a different spelling keeps its name.
	name, table := strings.ToLower(constraint.Name), strings.ToLower(r.table.Name)
	return strings.HasPrefix(name, table+"_ibfk_") || strings.HasPrefix(name, table+"_chk_")
}

func (r renameDependencies) refuseDependentDefinitions() error {
	for _, view := range slices.Concat(r.current.Views, r.current.OutOfScope.Views) {
		if deporder.QueryReadsRelation(view.Body, r.table.QualifiedName(), r.dialect, r.semantics) {
			return r.refuse("dependent view", view.QualifiedName())
		}
	}
	for _, view := range r.current.MatViews {
		if deporder.QueryReadsRelation(view.Body, r.table.QualifiedName(), r.dialect, r.semantics) {
			return r.refuse("dependent materialized view", view.QualifiedName())
		}
	}
	for _, trigger := range slices.Concat(r.current.Triggers, r.current.OutOfScope.Triggers) {
		if r.same(trigger.QualifiedTable()) || r.readsRelation(trigger.Body) {
			return r.refuse("trigger", trigger.Name)
		}
	}
	for _, policy := range r.current.RLSPolicies {
		if r.same(policy.Table) || r.readsRelation(policy.UsingExpression) || r.readsRelation(policy.WithCheckExpression) {
			return r.refuse("policy", policy.Name)
		}
	}
	for _, routine := range r.current.Functions {
		if r.readsRelation(routine.Body) {
			return r.refuse("dependent routine", routine.QualifiedName())
		}
		if deporder.ReferencesIdentifier(routine.Body, "EXECUTE") {
			return r.refuse("dynamic SQL in routine", routine.QualifiedName())
		}
	}
	return nil
}
