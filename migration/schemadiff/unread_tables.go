package schemadiff

import (
	"fmt"
	"slices"

	"ptah.run/catalog"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/foreignkeyscope"
	"ptah.run/internal/revisiontable"
)

// refuseUnreadTables refuses a schema that declares a table at a table the
// read found and did not describe, or a foreign key that references one, in
// the reader's words. Such a table exists, so without this the comparison
// takes it for one the database lacks and plans a CREATE TABLE the database
// rejects when it runs. It runs before preparation, beside the reserved
// names, and changes nothing else: an unread table is not one the plan
// drops or alters.
//
// The refusal is a capability error for the target, which reads as the table
// and the reason alone.
func refuseUnreadTables(desired *schemamodel.Database, current *catalog.Database, target string, semantics identifier.Semantics) error {
	unread, err := unreadTablesIndex(current, semantics)
	if err != nil || len(unread) == 0 && len(desired.Triggers) == 0 {
		return err
	}
	builder := objectidentity.NewBuilder(semantics)
	check := func(ref objectidentity.ID) error {
		if table, found := unread[ref.Key()]; found {
			subject := table.Identity.String()
			return &ptaherr.CapabilityError{Dialect: target, Feature: subject, Err: ptaherr.ErrUnsupportedFeature, Message: subject + ": " + table.Reason}
		}
		return nil
	}
	for _, table := range desired.Tables {
		if err := check(builder.TableParts(table.Schema, table.Name)); err != nil {
			return err
		}
	}
	for _, trigger := range desired.Triggers {
		owner := builder.Table(trigger.Table)
		if revisiontable.IsNative(owner.Name.Source) {
			return fmt.Errorf("%w: cannot declare trigger %q on bookkeeping table %s", ptaherr.ErrUnsupportedFeature, trigger.Name, trigger.Table)
		}
		if err := check(owner); err != nil {
			return err
		}
	}
	for _, reference := range foreignkeyscope.References(*desired) {
		if err := check(builder.Table(reference.Table)); err != nil {
			return err
		}
	}
	return nil
}

// unreadTablesIndex indexes the unread tables of current by identity, and
// refuses one whose identity is not bound as semantics binds it.
func unreadTablesIndex(current *catalog.Database, semantics identifier.Semantics) (map[objectidentity.Key]catalog.UnreadTable, error) {
	builder := objectidentity.NewBuilder(semantics)
	unread := make(map[objectidentity.Key]catalog.UnreadTable, len(current.UnreadTables))
	for _, table := range current.UnreadTables {
		if table.Identity.Kind != objectidentity.KindTable || table.Reason == "" ||
			table.Identity.Key() != builder.TablePartsVerbatim(table.Identity.Schema.Source, table.Identity.Name.Source).Key() {
			return nil, fmt.Errorf("%w: invalid unread table", ptaherr.ErrInvalidSchemaDiff)
		}
		unread[table.Identity.Key()] = table
	}
	return unread, nil
}

// withoutKeptTables returns desired without the tables current holds for
// another object ([catalog.UnreadTable.Kept]) and without what belongs to each,
// and the names of those tables in order. A file an earlier read wrote declares
// such a table as one of the schema's own. The server creates and drops it with
// its object, so a schema with the declaration and one without it are the same.
// desired is not modified.
func withoutKeptTables(desired *schemamodel.Database, current *catalog.Database, semantics identifier.Semantics) (*schemamodel.Database, []string, error) {
	unread, err := unreadTablesIndex(current, semantics)
	if err != nil {
		return nil, nil, err
	}
	builder := objectidentity.NewBuilder(semantics)
	kept := func(id objectidentity.ID) bool { return unread[id.Key()].Kept }
	var names []string
	structs := make(map[string]bool)
	for _, table := range desired.Tables {
		if id := builder.TableParts(table.Schema, table.Name); kept(id) {
			names = append(names, id.Path())
			structs[table.StructName] = true
		}
	}
	if len(names) == 0 {
		return desired, nil, nil
	}
	for _, table := range desired.Tables {
		if !kept(builder.TableParts(table.Schema, table.Name)) {
			delete(structs, table.StructName)
		}
	}
	belongs := func(table, structName string) bool {
		if table == "" {
			return structs[structName]
		}
		return kept(builder.Table(table))
	}
	result := *desired
	result.Tables = without(desired.Tables, func(v schemamodel.Table) bool { return kept(builder.TableParts(v.Schema, v.Name)) })
	result.Fields = without(desired.Fields, func(v schemamodel.Field) bool { return structs[v.StructName] })
	result.EmbeddedFields = without(desired.EmbeddedFields, func(v schemamodel.EmbeddedField) bool { return structs[v.StructName] })
	result.Indexes = without(desired.Indexes, func(v schemamodel.Index) bool { return belongs(v.TableName, v.StructName) })
	result.Constraints = without(desired.Constraints, func(v schemamodel.Constraint) bool { return belongs(v.Table, v.StructName) })
	result.Triggers = without(desired.Triggers, func(v schemamodel.Trigger) bool { return belongs(v.Table, v.StructName) })
	result.ManagedData = without(desired.ManagedData, func(v schemamodel.ManagedData) bool { return belongs(v.Table, v.StructName) })
	result.Grants = without(desired.Grants, func(v schemamodel.Grant) bool { return v.OnTable != "" && kept(builder.Table(v.OnTable)) })
	slices.Sort(names)
	return &result, names, nil
}

func without[T any](values []T, left func(T) bool) []T {
	return slices.DeleteFunc(slices.Clone(values), left)
}
