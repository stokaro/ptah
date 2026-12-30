package generator

import (
	"slices"

	"ptah.run/core/difftypes"
)

// splitEnumValueAdditionDiff moves the enums that only gain values into a diff
// of their own and leaves everything else behind.
//
// An added value is usable once the transaction that added it commits, so the
// additions go ahead in a file of their own. An enum that also loses a value, or
// changes the order of its values, stays whole: the plan creates the type again
// with every declared value, and a value of a type created in the same
// transaction is usable at once.
//
// An enum moves with everything its change carries, and with what the read of
// the database reported. The rollback of an added value creates the type again
// and converts the columns the change names, and with them every view that reads
// one. Without the owners and the privileges of those views the rollback would
// leave them to the role that runs it: their grants would be gone, and a
// materialized view would be filled past row-level security.
func splitEnumValueAdditionDiff(diff *difftypes.SchemaDiff) splitSchemaDiffs {
	txDiff := cloneSchemaDiff(diff)
	read := cloneSchemaDiff(diff)
	noTxDiff := &difftypes.SchemaDiff{
		IdentifierSemantics: read.IdentifierSemantics,
		TablePreparation:    read.TablePreparation,
		RoutinesKept:        read.RoutinesKept,
		Features:            read.Features,

		ConnectedRole:             read.ConnectedRole,
		ConnectedRoleSuperuser:    read.ConnectedRoleSuperuser,
		ConnectedAccount:          read.ConnectedAccount,
		RolesNotInherited:         read.RolesNotInherited,
		CurrentOwners:             read.CurrentOwners,
		CurrentGrants:             read.CurrentGrants,
		CurrentViewParts:          read.CurrentViewParts,
		CurrentCreationPrivileges: read.CurrentCreationPrivileges,
		CurrentPartialRevokes:     read.CurrentPartialRevokes,
		CurrentRoutinePrivileges:  read.CurrentRoutinePrivileges,
		CurrentRemovalBlockers:    read.CurrentRemovalBlockers,
		CurrentOutOfScope:         read.CurrentOutOfScope,
		CurrentTablesOutOfScope:   read.CurrentTablesOutOfScope,
		CurrentNotDescribed:       read.CurrentNotDescribed,
		CurrentDatabasePath:       read.CurrentDatabasePath,
	}
	txDiff.EnumsModified = slices.DeleteFunc(slices.Clone(diff.EnumsModified), func(enum difftypes.EnumDiff) bool { return !enum.Rebuilds() })
	noTxDiff.EnumsModified = slices.DeleteFunc(slices.Clone(diff.EnumsModified), difftypes.EnumDiff.Rebuilds)
	return splitSchemaDiffs{transactional: txDiff, noTransaction: noTxDiff}
}

// splitConstraintValidationDiff separates the validations of constraints the
// database holds NOT VALID from the rest of the diff.
//
// A validation depends on nothing else in the plan: the constraint is already
// there, and VALIDATE CONSTRAINT only scans rows. It scans under a weaker lock
// than the one that added the constraint, which is worth having only when it
// commits apart from the other statements, so it moves to a file of its own.
func splitConstraintValidationDiff(diff *difftypes.SchemaDiff) splitSchemaDiffs {
	txDiff := cloneSchemaDiff(diff)
	txDiff.ConstraintsValidated = nil
	noTxDiff := &difftypes.SchemaDiff{
		IdentifierSemantics:  cloneIdentifierSemantics(diff.IdentifierSemantics),
		TablePreparation:     cloneTablePreparation(diff.TablePreparation),
		ConstraintsValidated: slices.Clone(diff.ConstraintsValidated),
	}
	return splitSchemaDiffs{transactional: txDiff, noTransaction: noTxDiff}
}
