package generator

// Deep copies of a schema diff. Reversal rewrites what it is handed, so the
// forward diff a caller still holds has to be a different object.

import (
	"slices"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemapreparation"
)

func cloneSchemaDiff(diff *difftypes.SchemaDiff) *difftypes.SchemaDiff {
	clone := *diff
	clone.TablePreparation = cloneTablePreparation(diff.TablePreparation)
	clone.IdentifierSemantics = cloneIdentifierSemantics(diff.IdentifierSemantics)
	clone.ConnectedAccount = cloneStringPtr(diff.ConnectedAccount)
	clone.TablesAdded = slices.Clone(diff.TablesAdded)
	clone.Renames = slices.Clone(diff.Renames)
	clone.TablesRemoved = diff.TablesRemoved.Clone()
	clone.TablesModified = slices.Clone(diff.TablesModified)
	clone.EnumsAdded = slices.Clone(diff.EnumsAdded)
	clone.EnumsRemoved = slices.Clone(diff.EnumsRemoved)
	clone.EnumsModified = slices.Clone(diff.EnumsModified)
	clone.IndexesAdded = slices.Clone(diff.IndexesAdded)
	clone.IndexesRemoved = slices.Clone(diff.IndexesRemoved)
	clone.ConstraintBackedIndexRemovals = slices.Clone(diff.ConstraintBackedIndexRemovals)
	clone.InvalidIndexesReplaced = slices.Clone(diff.InvalidIndexesReplaced)
	clone.KeptTablesDeclared = slices.Clone(diff.KeptTablesDeclared)
	clone.IndexesRenamed = slices.Clone(diff.IndexesRenamed)
	clone.IndexCommentsChanged = slices.Clone(diff.IndexCommentsChanged)
	clone.SkippedFeatures = slices.Clone(diff.SkippedFeatures)
	clone.UnmanagedFeatures = slices.Clone(diff.UnmanagedFeatures)
	clone.FunctionsAdded = slices.Clone(diff.FunctionsAdded)
	clone.FunctionsRemoved = slices.Clone(diff.FunctionsRemoved)
	clone.FunctionsModified = slices.Clone(diff.FunctionsModified)
	clone.SequencesAdded = slices.Clone(diff.SequencesAdded)
	clone.SequencesRemoved = slices.Clone(diff.SequencesRemoved)
	clone.SequencesModified = slices.Clone(diff.SequencesModified)
	clone.ViewsAdded = slices.Clone(diff.ViewsAdded)
	clone.ViewsRemoved = slices.Clone(diff.ViewsRemoved)
	clone.ViewsModified = slices.Clone(diff.ViewsModified)
	clone.MaterializedViewsAdded = slices.Clone(diff.MaterializedViewsAdded)
	clone.MaterializedViewsRemoved = slices.Clone(diff.MaterializedViewsRemoved)
	clone.MaterializedViewsModified = slices.Clone(diff.MaterializedViewsModified)
	clone.TriggersAdded = slices.Clone(diff.TriggersAdded)
	clone.TriggersRemoved = slices.Clone(diff.TriggersRemoved)
	clone.TriggersModified = slices.Clone(diff.TriggersModified)
	clone.RLSPoliciesAdded = slices.Clone(diff.RLSPoliciesAdded)
	clone.RLSPoliciesRemoved = slices.Clone(diff.RLSPoliciesRemoved)
	clone.RLSPoliciesModified = slices.Clone(diff.RLSPoliciesModified)
	clone.RLSEnabledTablesAdded = slices.Clone(diff.RLSEnabledTablesAdded)
	clone.RLSEnabledTablesRemoved = slices.Clone(diff.RLSEnabledTablesRemoved)
	clone.RLSForceChanged = slices.Clone(diff.RLSForceChanged)
	clone.RolesAdded = slices.Clone(diff.RolesAdded)
	clone.RolesRemoved = slices.Clone(diff.RolesRemoved)
	clone.RolesModified = slices.Clone(diff.RolesModified)
	clone.RoleMembershipsAdded = slices.Clone(diff.RoleMembershipsAdded)
	clone.RoleMembershipsRemoved = slices.Clone(diff.RoleMembershipsRemoved)
	clone.RoleMembershipsModified = slices.Clone(diff.RoleMembershipsModified)
	clone.CurrentGrants = slices.Clone(diff.CurrentGrants)
	clone.CurrentPartialRevokes = slices.Clone(diff.CurrentPartialRevokes)
	clone.CurrentRoutinePrivileges = diff.CurrentRoutinePrivileges.Clone()
	clone.CurrentOwners = slices.Clone(diff.CurrentOwners)
	clone.CurrentTablesOutOfScope = slices.Clone(diff.CurrentTablesOutOfScope)
	clone.CurrentViewParts = cloneViewParts(diff.CurrentViewParts)
	clone.CurrentCreationPrivileges = slices.Clone(diff.CurrentCreationPrivileges)
	clone.RebuiltTypeColumns = slices.Clone(diff.RebuiltTypeColumns)
	clone.DeclaredIndexes = slices.Clone(diff.DeclaredIndexes)
	clone.DeclaredTriggers = slices.Clone(diff.DeclaredTriggers)
	clone.RoutinesKept = slices.Clone(diff.RoutinesKept)
	clone.GrantsAdded = slices.Clone(diff.GrantsAdded)
	clone.GrantsRemoved = slices.Clone(diff.GrantsRemoved)
	clone.GrantOptionsAdded = slices.Clone(diff.GrantOptionsAdded)
	clone.GrantOptionsRevoked = slices.Clone(diff.GrantOptionsRevoked)
	clone.DeniesAdded = slices.Clone(diff.DeniesAdded)
	clone.DeniesRemoved = slices.Clone(diff.DeniesRemoved)
	clone.GrantsDeniesTake = slices.Clone(diff.GrantsDeniesTake)
	clone.GrantsReplaced = slices.Clone(diff.GrantsReplaced)
	clone.DeniesReplaced = slices.Clone(diff.DeniesReplaced)
	clone.ConstraintsAdded = slices.Clone(diff.ConstraintsAdded)
	clone.ConstraintsRemoved = slices.Clone(diff.ConstraintsRemoved)
	clone.ForeignKeysRemovedWithTables = cloneForeignKeyRemovalInfos(diff.ForeignKeysRemovedWithTables)
	clone.ConstraintsValidated = cloneConstraintValidations(diff.ConstraintsValidated)
	clone.ConstraintsDisabled = cloneConstraintValidations(diff.ConstraintsDisabled)
	return &clone
}

func cloneViewParts(values []catalog.ViewParts) []catalog.ViewParts {
	cloned := slices.Clone(values)
	for position := range cloned {
		cloned[position] = cloned[position].Clone()
	}
	return cloned
}

func cloneConstraintValidations(values []difftypes.ConstraintValidation) []difftypes.ConstraintValidation {
	cloned := slices.Clone(values)
	for position := range cloned {
		cloned[position].Columns = slices.Clone(cloned[position].Columns)
	}
	return cloned
}

func cloneForeignKeyRemovalInfos(values []difftypes.ForeignKeyRemovalInfo) []difftypes.ForeignKeyRemovalInfo {
	cloned := slices.Clone(values)
	for position := range cloned {
		cloned[position].Columns = slices.Clone(cloned[position].Columns)
		cloned[position].ForeignColumns = slices.Clone(cloned[position].ForeignColumns)
	}
	return cloned
}

func cloneIdentifierSemantics(
	semantics *identifier.Semantics,
) *identifier.Semantics {
	if semantics == nil {
		return nil
	}
	return new(semantics.Clone())
}

func cloneIdentifierSemanticsValue(
	semantics *identifier.Semantics,
) identifier.Semantics {
	if semantics == nil {
		return identifier.Semantics{}
	}
	return semantics.Clone()
}

func cloneBoolPtr(value *bool) *bool {
	if value == nil {
		return nil
	}
	return new(*value)
}

func cloneStringPtr(value *string) *string {
	if value == nil {
		return nil
	}
	return new(*value)
}

// cloneTablePreparation copies comparison provenance so that the two plan
// directions share none of it. reverseTablePreparation turns the reverse
// plan's copy into the parents that plan reads.
func cloneTablePreparation(capture *schemapreparation.Capture) *schemapreparation.Capture {
	if capture == nil {
		return nil
	}
	return new(capture.Clone())
}
