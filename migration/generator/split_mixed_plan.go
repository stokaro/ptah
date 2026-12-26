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
// An enum moves with everything its change carries. The rollback of an added
// value creates the type again, and converts the columns the change names.
func splitEnumValueAdditionDiff(diff *difftypes.SchemaDiff) splitSchemaDiffs {
	txDiff := cloneSchemaDiff(diff)
	noTxDiff := &difftypes.SchemaDiff{
		IdentifierSemantics: cloneIdentifierSemantics(diff.IdentifierSemantics),
		TablePreparation:    cloneTablePreparation(diff.TablePreparation),
		RoutinesKept:        slices.Clone(diff.RoutinesKept),
		Features:            diff.Features,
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
