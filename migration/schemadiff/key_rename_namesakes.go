package schemadiff

import (
	"fmt"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
	"ptah.run/internal/constraintscope"
	"ptah.run/internal/tableref"
	"ptah.run/migration/internal/identifiervalidation"
)

// refuseKeyRenamesOntoHeldNames refuses a diff that renames a primary key in place
// to a name another constraint of the schema holds when the plan is through: one the
// database keeps, one of a table a selection took out of the comparison, or one the
// plan creates, where the server takes a key's name once in a schema
// ([constraintscope.SharesKeyNames]). The server refuses the rename, and on Oracle
// the statements ahead of it have committed by then: measured on Oracle Free 23.26,
// RENAME CONSTRAINT answers ORA-02264. A name the plan frees is the planner's to
// order.
func refuseKeyRenamesOntoHeldNames(diff *difftypes.SchemaDiff, current *catalog.Database, target string, semantics identifier.Semantics) error {
	described, _ := platform.Lookup(target)
	if diff == nil || current == nil {
		return nil
	}
	taken := make(map[difftypes.ConstraintIdentity]difftypes.ConstraintAdditionInfo)
	for _, add := range diff.ConstraintsAdded {
		if constraintscope.PrimaryKeyRename(add) && constraintscope.SharesKeyNames(described, add.Type) {
			taken[constraintscope.InSchema(constraintscope.Identity(semantics, add.TableName, add.Name))] = add
		}
	}
	if len(taken) == 0 {
		return nil
	}
	refuse := func(table, name string) error {
		holder := constraintscope.Identity(semantics, table, name)
		rename, found := taken[constraintscope.InSchema(holder)]
		if !found || constraintscope.Identity(semantics, rename.TableName, rename.Name) == holder {
			return nil
		}
		return &RefusalError{cause: fmt.Errorf(
			"%w: the plan renames primary key %q of table %q to %q, and a constraint of table %q holds that name when the plan is through; "+
				"%s takes a name once in a schema, so give one of the two another name",
			ptaherr.ErrInvalidSchemaDiff, rename.RenamedFrom, rename.TableName, rename.Name, table, target,
		)}
	}
	dropped := make(map[difftypes.ConstraintIdentity]bool, len(diff.ConstraintsRemoved))
	for _, removal := range diff.ConstraintsRemoved {
		dropped[constraintscope.Identity(semantics, removal.TableName, removal.Name)] = true
	}
	for _, constraint := range current.Constraints {
		table := tableref.Canonical(constraint.Schema, constraint.TableName)
		if dropped[constraintscope.Identity(semantics, table, constraint.Name)] || !constraintscope.SharesKeyNames(described, constraint.Type) {
			continue
		}
		if err := refuse(table, constraint.Name); err != nil {
			return err
		}
	}
	for _, hidden := range current.NamesOutOfScope {
		if hidden.Kind != "constraint" {
			continue
		}
		if err := refuse(tableref.Canonical(hidden.Schema, hidden.Table), hidden.Name); err != nil {
			return err
		}
	}
	return refuseKeyRenamesOntoCreatedNames(diff, target, refuse)
}

// refuseKeyRenamesOntoCreatedNames asks refuse about each constraint the plan
// creates, where a constraint of any type holds its name in the schema: the ones a
// created table declares come without their types.
func refuseKeyRenamesOntoCreatedNames(diff *difftypes.SchemaDiff, target string, refuse func(table, name string) error) error {
	described, _ := platform.Lookup(target)
	if !constraintscope.SharesKeyNames(described, "CHECK") {
		return nil
	}
	for _, created := range identifiervalidation.CreatedConstraints(diff, target) {
		if err := refuse(created.Table, created.Name); err != nil {
			return err
		}
	}
	return nil
}
