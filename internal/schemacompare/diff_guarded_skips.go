package schemacompare

import (
	"fmt"
	"maps"
	"slices"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/planext"
	"ptah.run/internal/indexscope"
	"ptah.run/internal/projectpolicy"
)

var guardedSkipNames = []string{
	"add_schema", "modify_schema", "add_table", "modify_table", "add_column", "modify_column",
	"add_index", "modify_index", "add_foreign_key", "modify_foreign_key", "drop_foreign_key",
}

func overlayGuardedSkips(base map[string]projectpolicy.ConfigBool, labeled DialectDiffPolicy) map[string]projectpolicy.ConfigBool {
	result := maps.Clone(base)
	for _, name := range guardedSkipNames {
		if value, set := labeled.value(SkipSetting(planext.ChangeKind(name))); set {
			if result == nil {
				result = make(map[string]projectpolicy.ConfigBool)
			}
			result[name] = projectpolicy.ConfigBool{Set: true, Value: value}
		}
	}
	return result
}

func (p DiffPolicy) refuseGuardedSkips(compared *difftypes.SchemaDiff, dialect string) error {
	if len(p.GuardedSkips) == 0 {
		return nil
	}
	planned, _ := ApplyDiffPolicy(compared, p, dialect)
	for _, kind := range guardedSkipNames {
		if !p.GuardedSkips[kind].Value {
			continue
		}
		if change := guardedSkipChange(kind, planned, dialect); change != "" {
			return fmt.Errorf("diff.skip.%s = true prevents planning %s: Ptah cannot omit this change safely", kind, change)
		}
	}
	return nil
}

func guardedSkipChange(kind string, diff *difftypes.SchemaDiff, dialect string) string {
	if diff == nil {
		return ""
	}
	switch kind {
	case "add_schema":
		if len(diff.SchemasAdded) > 0 {
			return fmt.Sprintf("addition of schema %q", diff.SchemasAdded[0].Name)
		}
	case "modify_schema":
		if len(diff.SchemasModified) > 0 {
			return fmt.Sprintf("modification of schema %q", diff.SchemasModified[0].Name)
		}
		for _, comment := range diff.ObjectCommentsChanged {
			if comment.Kind == difftypes.CommentedSchema {
				return fmt.Sprintf("comment change on schema %q", comment.Name)
			}
		}
	case "add_table":
		if names := diff.TablesAdded.Names(); len(names) > 0 {
			return fmt.Sprintf("addition of table %q", names[0])
		}
	case "modify_table":
		if table := modifiedTable(diff); table != "" {
			return fmt.Sprintf("modification of table %q", table)
		}
	case "add_column", "modify_column":
		return changedColumn(kind, diff)
	case "add_index":
		if len(diff.IndexesAdded) > 0 {
			return fmt.Sprintf("addition of index %q", diff.IndexesAdded[0].Index.Name)
		}
	case "modify_index":
		return modifiedIndex(diff, dialect)
	case "add_foreign_key", "modify_foreign_key", "drop_foreign_key":
		return changedForeignKey(kind, diff)
	}
	return ""
}

func modifiedTable(diff *difftypes.SchemaDiff) string {
	if len(diff.TablesModified) > 0 {
		return diff.TablesModified[0].TableName
	}
	added := diff.TablesAdded.Names()
	removed := diff.TablesRemoved.Names()
	for _, constraint := range diff.ConstraintsAdded {
		if !slices.Contains(added, constraint.TableName) {
			return constraint.TableName
		}
	}
	for _, constraint := range diff.ConstraintsRemoved {
		if !slices.Contains(removed, constraint.TableName) {
			return constraint.TableName
		}
	}
	for _, index := range diff.IndexAdditions() {
		if !slices.Contains(added, index.TableName) {
			return index.TableName
		}
	}
	for _, index := range diff.IndexesRemoved {
		if !slices.Contains(removed, index.TableName) {
			return index.TableName
		}
	}
	if len(diff.IndexesRenamed) > 0 {
		return diff.IndexesRenamed[0].TableName
	}
	if len(diff.IndexVisibilityChanged) > 0 {
		return diff.IndexVisibilityChanged[0].TableName
	}
	return ""
}

func changedColumn(kind string, diff *difftypes.SchemaDiff) string {
	for _, table := range diff.TablesModified {
		if kind == "add_column" && len(table.ColumnsAdded) > 0 {
			return fmt.Sprintf("addition of a column on table %q", table.TableName)
		}
		if kind == "modify_column" && len(table.ColumnsModified) > 0 {
			return fmt.Sprintf("modification of a column on table %q", table.TableName)
		}
	}
	return ""
}

func modifiedIndex(diff *difftypes.SchemaDiff, dialect string) string {
	if len(diff.IndexesRenamed) > 0 {
		return fmt.Sprintf("rename of index %q", diff.IndexesRenamed[0].From)
	}
	if len(diff.IndexVisibilityChanged) > 0 {
		return fmt.Sprintf("visibility change on index %q", diff.IndexVisibilityChanged[0].Name)
	}
	if len(diff.IndexCommentsChanged) > 0 {
		return fmt.Sprintf("comment change on index %q", diff.IndexCommentsChanged[0].Name)
	}
	added := indexscope.NewConflictSetWithSemantics(diff.EffectiveIdentifierSemantics(dialect), diff.IndexAdditions())
	for _, removed := range diff.IndexesRemoved {
		if added.Contains(removed) {
			return fmt.Sprintf("replacement of index %q", removed.Name)
		}
	}
	return ""
}

func changedForeignKey(kind string, diff *difftypes.SchemaDiff) string {
	isForeignKey := func(name string) bool { return strings.EqualFold(name, ast.ForeignKeyConstraint.String()) }
	for _, removed := range diff.ConstraintsRemoved {
		if !isForeignKey(removed.Type) {
			continue
		}
		if kind == "drop_foreign_key" {
			return fmt.Sprintf("removal of foreign key %q on table %q", removed.Name, removed.TableName)
		}
		if kind == "modify_foreign_key" && slices.ContainsFunc(diff.ConstraintsAdded, func(added difftypes.ConstraintAdditionInfo) bool {
			return isForeignKey(added.Type) && ((added.Identity != (difftypes.ConstraintIdentity{}) && added.Identity == removed.Identity) ||
				(added.Name == removed.Name && added.TableName == removed.TableName))
		}) {
			return fmt.Sprintf("replacement of foreign key %q on table %q", removed.Name, removed.TableName)
		}
	}
	if kind == "add_foreign_key" {
		for _, added := range diff.ConstraintsAdded {
			if isForeignKey(added.Type) {
				return fmt.Sprintf("addition of foreign key %q on table %q", added.Name, added.TableName)
			}
		}
	}
	return ""
}
