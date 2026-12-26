// Package schemamode refuses a plan that drops what the schemas of a database
// hold because the schema mode of a project env says nothing about it.
//
// An env that manages roles alone sets `objects = false`, and `schemas =
// false` beside it. Without the second setting, tables, views and every other
// object of a schema stay managed, the desired state of such an env declares
// none of them, and the comparison plans a drop for each one the database
// holds. The command trees take the settings from
// [projectconfig.SchemaModeConfig.UndecidedSchemaObjects], and every command
// that plans SQL calls [RefuseDrops] on its comparison.
package schemamode

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"ptah.run/config/projectconfig"
	"ptah.run/core/difftypes"
	"ptah.run/core/objectidentity"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/core/selectext"
)

// ErrUndecidedDrops is the sentinel of a plan [RefuseDrops] refuses.
var ErrUndecidedDrops = errors.New("the schema mode leaves drops undecided")

// namedDrops is how many of the dropped objects a refusal names.
const namedDrops = 5

// drop is one object a plan drops: its selector type and its name.
type drop struct {
	kind, name string
}

// RefuseDrops refuses diff, a comparison the diff policy was applied to, where
// it drops an object one of undecided names and desired declares no object a
// schema holds. An empty undecided permits every drop, and so does a desired
// state that declares one such object: it says what the env manages.
//
// The scope selections runtime serves name the selector types of the objects
// engines own, such as a domain. Where undecided holds a setting, a runtime
// that does not implement [selectext.Runtime] is an error wrapping
// [selectext.ErrUnselected].
func RefuseDrops(
	runtime any,
	undecided []projectconfig.SchemaModeSetting,
	diff *difftypes.SchemaDiff,
	desired *schemamodel.Database,
) error {
	if len(undecided) == 0 || diff == nil {
		return nil
	}
	selector, ok := runtime.(selectext.Runtime)
	if !ok {
		return fmt.Errorf("%w: schema mode settings need a runtime that serves scope selections", selectext.ErrUnselected)
	}
	selections := selector.Selections()
	if declaresSchemaObject(desired, selections) {
		return nil
	}
	var refused []string
	var settings []string
	for _, dropped := range drops(diff, selections) {
		index := slices.IndexFunc(undecided, func(setting projectconfig.SchemaModeSetting) bool {
			return slices.Contains(setting.Types, dropped.kind)
		})
		if index < 0 {
			continue
		}
		refused = append(refused, strings.ReplaceAll(dropped.kind, "_", " ")+" "+dropped.name)
		if own := undecided[index].Name + " = true"; !slices.Contains(settings, own) {
			settings = append(settings, own)
		}
	}
	if len(refused) == 0 {
		return nil
	}
	return fmt.Errorf(
		"%w: the plan drops %s, and the desired schema declares no object a schema holds. "+
			"The mode block sets objects = false and roles = true and says nothing about these objects. "+
			"To leave them alone, set schemas = false in the block. To drop them, set %s",
		ErrUndecidedDrops, summary(refused), strings.Join(settings, ", "),
	)
}

// summary joins the first [namedDrops] objects and counts the others.
func summary(objects []string) string {
	if len(objects) <= namedDrops {
		return strings.Join(objects, ", ")
	}
	return fmt.Sprintf("%s and %d more", strings.Join(objects[:namedDrops], ", "), len(objects)-namedDrops)
}

// drops is each object of a schema diff drops, and each schema, under its
// selector type.
func drops(diff *difftypes.SchemaDiff, selections selectext.Set) []drop {
	var dropped []drop
	add := func(kind string, names []string) {
		for _, name := range names {
			dropped = append(dropped, drop{kind: kind, name: name})
		}
	}
	add("schema", diff.SchemasRemoved)
	add("table", diff.TablesRemoved.Names())
	add("view", diff.ViewsRemoved.Names())
	add("materialized_view", diff.MaterializedViewsRemoved.Names())
	for _, trigger := range diff.TriggersRemoved {
		add("trigger", []string{trigger.TableName + "." + trigger.TriggerName})
	}
	add("function", diff.FunctionsRemoved.Names())
	add("function", diff.ProceduresRemoved.Names())
	add("enum", diff.EnumsRemoved.Names())
	types := selectorTypes(selections)
	for _, change := range diff.FeatureChanges {
		if schemaext.RemovesState(change.Value) {
			add(types[schemaext.Kind(change.Subject.Kind)], []string{change.Subject.Path()})
		}
	}
	return dropped
}

// declaresSchemaObject reports whether desired declares an object that a
// setting other than `objects`, `roles` and `permissions` names. A schema
// block alone declares nothing the schema holds.
func declaresSchemaObject(desired *schemamodel.Database, selections selectext.Set) bool {
	if desired == nil {
		return false
	}
	if len(desired.Tables)+len(desired.Views)+len(desired.MaterializedViews)+len(desired.Triggers)+
		len(desired.Functions)+len(desired.Enums) > 0 {
		return true
	}
	types := selectorTypes(selections)
	held := projectconfig.SchemaObjectTypes()
	return slices.ContainsFunc(desired.FeatureObjects.Refs(), func(ref objectidentity.ID) bool {
		return slices.Contains(held, types[schemaext.Kind(ref.Kind)])
	})
}

// selectorTypes is the selector type of each kind engines own.
func selectorTypes(selections selectext.Set) map[schemaext.Kind]string {
	types := make(map[schemaext.Kind]string)
	for _, selection := range selections.Selections() {
		types[selection.Kind] = selection.Type
	}
	return types
}
