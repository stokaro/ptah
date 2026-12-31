// Package schemamode refuses to drop what the schemas of a database hold, or
// to print such a drop, where the schema mode of a project env says nothing
// about it.
//
// An env that manages roles alone sets `objects = false`, and `schemas =
// false` beside it. Without the second setting, tables, views and every other
// object of a schema stay managed, the desired state of such an env declares
// none of them, and the comparison plans a drop for each one the database
// holds. The command trees take the settings from
// [projectpolicy.SchemaModeConfig.UndecidedSchemaObjects]. Every command that
// reads them and compares a database calls [RefuseDrops] on its comparison:
// the ones that plan SQL, and the ones that report drift, whose reader takes a
// reported drop for one the env asks for. A cleanup has no desired state, and
// calls [RefuseCleanup] on the objects it drops.
package schemamode

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/difftypes"
	"ptah.run/core/objectidentity"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/core/selectext"
	"ptah.run/internal/projectpolicy"
)

// ErrUndecidedDrops is the sentinel of a plan [RefuseDrops] refuses and of a
// cleanup [RefuseCleanup] refuses.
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
	undecided []projectpolicy.SchemaModeSetting,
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
	refused, settings := undecidedOf(undecided, drops(diff, selections))
	if len(refused) == 0 {
		return nil
	}
	return fmt.Errorf("%w: the plan drops %s, and the desired schema declares no object a schema holds. %s",
		ErrUndecidedDrops, summary(refused), advice(settings))
}

// CleanupObject is an object a cleanup drops: the selector types that name it,
// and its name with its schema.
type CleanupObject struct {
	Types []string
	Name  string
}

// RefuseCleanup refuses a cleanup of objects where one of undecided names one
// of them. An empty undecided permits every cleanup.
func RefuseCleanup(undecided []projectpolicy.SchemaModeSetting, objects []CleanupObject) error {
	var dropped []drop
	for _, object := range objects {
		for _, kind := range object.Types {
			dropped = append(dropped, drop{kind: kind, name: object.Name})
		}
	}
	refused, settings := undecidedOf(undecided, dropped)
	if len(refused) == 0 {
		return nil
	}
	return fmt.Errorf("%w: the cleanup drops %s. %s", ErrUndecidedDrops, summary(refused), advice(settings))
}

// undecidedOf returns the dropped objects a setting of undecided names, as a
// refusal spells them, and the settings that state those drops.
func undecidedOf(undecided []projectpolicy.SchemaModeSetting, dropped []drop) (refused, settings []string) {
	for _, object := range dropped {
		index := slices.IndexFunc(undecided, func(setting projectpolicy.SchemaModeSetting) bool {
			return slices.Contains(setting.Types, object.kind)
		})
		if index < 0 {
			continue
		}
		refused = append(refused, strings.ReplaceAll(object.kind, "_", " ")+" "+object.name)
		if own := undecided[index].Name + " = true"; !slices.Contains(settings, own) {
			settings = append(settings, own)
		}
	}
	return refused, settings
}

// advice says what the block leaves open and how to settle it either way.
func advice(settings []string) string {
	return "The mode block sets objects = false and roles = true and says nothing about these objects. " +
		"To leave them alone, set schemas = false in the block. To drop them, set " + strings.Join(settings, ", ")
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
	held := projectpolicy.SchemaObjectTypes()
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
