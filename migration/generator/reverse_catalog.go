package generator

// Reversing the catalog-level families: sequences, row-level-security
// policies, roles and object comments.

import (
	"cmp"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/convert/dbschematogo"
	"ptah.run/internal/objectlookup"
)

// reverseSequenceDiffs reverses sequence modifications for down migrations.
func reverseSequenceDiffs(
	sequenceDiffs []difftypes.SequenceDiff,
	prior *schemamodel.Database,
	semantics identifier.Semantics,
) []difftypes.SequenceDiff {
	reversed := make([]difftypes.SequenceDiff, len(sequenceDiffs))
	for i, sequenceDiff := range sequenceDiffs {
		reversedChanges := make(map[string]string)
		for key, change := range sequenceDiff.Changes {
			// Split "old -> new" and reverse to "new -> old"
			parts := strings.Split(change, " -> ")
			if len(parts) == 2 {
				reversedChanges[key] = parts[1] + " -> " + parts[0]
			} else {
				reversedChanges[key] = change
			}
		}

		reversed[i] = difftypes.SequenceDiff{
			SequenceName: sequenceDiff.SequenceName,
			Changes:      reversedChanges,
			Desired:      priorSequence(prior, sequenceDiff.SequenceName, semantics),
		}
	}
	return reversed
}

// priorSequence is the sequence the pre-change database held, resolved on the
// three identity tiers, because the diff spells a name the declaration produced
// and a read reports the schema the server puts the sequence under.
func priorSequence(
	prior *schemamodel.Database,
	name string,
	semantics identifier.Semantics,
) schemamodel.Sequence {
	if prior == nil {
		return schemamodel.Sequence{}
	}
	if sequence := objectlookup.Qualified(prior.Sequences, name, semantics); sequence != nil {
		return *sequence
	}
	return schemamodel.Sequence{}
}

// reverseRLSPolicyDiffs reverses RLS policy modifications for down migrations
func reverseRLSPolicyDiffs(
	policyDiffs []difftypes.RLSPolicyDiff,
	prior *schemamodel.Database,
	semantics identifier.Semantics,
) []difftypes.RLSPolicyDiff {
	reversed := make([]difftypes.RLSPolicyDiff, len(policyDiffs))
	for i, policyDiff := range policyDiffs {
		// For policy changes, we need to reverse the direction of changes
		reversedChanges := make(map[string]string)
		for key, change := range policyDiff.Changes {
			// Split "old -> new" and reverse to "new -> old"
			parts := strings.Split(change, " -> ")
			if len(parts) == 2 {
				reversedChanges[key] = parts[1] + " -> " + parts[0]
			} else {
				// If format is unexpected, keep as is
				reversedChanges[key] = change
			}
		}

		policy := priorRLSPolicy(prior, policyDiff.PolicyName, policyDiff.TableName, semantics)
		reversed[i] = difftypes.RLSPolicyDiff{
			PolicyName: policyDiff.PolicyName,
			TableName:  policyDiff.TableName,
			Changes:    reversedChanges,
			// CREATE POLICY renders from the operand, so reversing the change
			// map without reversing the operand would have the down direction
			// re-apply the predicate it is undoing.
			Desired: policy,
		}
	}
	return reversed
}

// rlsAdditionsFromRemovals turns the forward direction's removals into the
// rollback's additions, giving each the declaration the pre-change database
// held.
//
// A removal carries two names, which is all a DROP needs. The addition it
// becomes renders CREATE POLICY, so the operand has to be recovered here or the
// rollback drops an access-control operation and puts nothing back.
func rlsAdditionsFromRemovals(
	removals []difftypes.RLSPolicyRef,
	prior *schemamodel.Database,
	semantics identifier.Semantics,
) []difftypes.RLSPolicyRef {
	if len(removals) == 0 {
		return nil
	}
	additions := make([]difftypes.RLSPolicyRef, len(removals))
	for i, ref := range removals {
		additions[i] = difftypes.RLSPolicyRef{
			PolicyName: ref.PolicyName,
			TableName:  ref.TableName,
			Desired:    priorRLSPolicy(prior, ref.PolicyName, ref.TableName, semantics),
		}
	}
	return additions
}

// rlsRemovalsFromAdditions turns the forward direction's additions into the
// rollback's removals, dropping the operand each one carried.
//
// `DROP POLICY name ON table` is written from the two names. Carrying the
// declaration into a removal would leave the entry holding a policy nothing
// reads, which tells the next reader that something does.
func rlsRemovalsFromAdditions(additions []difftypes.RLSPolicyRef) []difftypes.RLSPolicyRef {
	if len(additions) == 0 {
		return nil
	}
	removals := make([]difftypes.RLSPolicyRef, len(additions))
	for i, ref := range additions {
		removals[i] = difftypes.RLSPolicyRef{PolicyName: ref.PolicyName, TableName: ref.TableName}
	}
	return removals
}

// priorRLSPolicy is the policy the pre-change database held, and the schema its
// table is declared under there.
//
// The two are resolved together because they are one answer: SQL Server
// addresses a policy by its table's schema, so a policy recovered without it
// would be rendered under a name the target cannot bind.
//
// The table half goes through the identity tiers, because the declaration and a
// database read do not have to spell it the same way -- which is the whole
// reason a modification's operand could not be found on the down direction
// before (stokaro/ptah#1311).
func priorRLSPolicy(
	prior *schemamodel.Database,
	policyName, tableName string,
	semantics identifier.Semantics,
) schemamodel.RLSPolicy {
	if prior == nil {
		return schemamodel.RLSPolicy{}
	}
	wanted := semantics.QualifiedTableIdentityKey(tableName)
	for _, policy := range prior.RLSPolicies {
		if policy.Name != policyName {
			continue
		}
		if semantics.QualifiedTableIdentityKey(policy.Table) != wanted {
			continue
		}
		return policy
	}
	return schemamodel.RLSPolicy{}
}

// reverseRoleDiffs reverses role modifications for down migrations
func reverseRoleDiffs(roleDiffs []difftypes.RoleDiff, current *catalog.Database, semantics identifier.Semantics) []difftypes.RoleDiff {
	reversed := make([]difftypes.RoleDiff, len(roleDiffs))
	for i, roleDiff := range roleDiffs {
		// For role changes, we need to reverse the direction of changes
		reversedChanges := make(map[string]string)
		for key, change := range roleDiff.Changes {
			// Split "old -> new" and reverse to "new -> old"
			parts := strings.Split(change, " -> ")
			if len(parts) == 2 {
				reversedChanges[key] = parts[1] + " -> " + parts[0]
			} else {
				// If format is unexpected, keep as is
				reversedChanges[key] = change
			}
		}

		reversed[i] = difftypes.RoleDiff{
			RoleName: roleDiff.RoleName,
			Changes:  reversedChanges,
			// A password entry does not reverse: what it changed from is
			// unreadable, so the reversed change still says one is required.
			// The operand is what decides whether anything is written, and the
			// pre-change database holds no password -- which is the honest
			// answer, and the reason this rewrite is not optional. Carrying the
			// declaration's role through would have the down direction set the
			// NEW password (stokaro/ptah#2315).
			Desired: priorRole(current, roleDiff.RoleName, semantics),
		}
	}
	return reversed
}

// priorRole is the role the pre-change database held, or the zero value when
// the read holds no role of that name.
//
// A role outside the inspected schemas counts: the forward plan alters it like
// any other, so the rollback owes it the same. Names match as the comparison
// that produced the change matches them, by the name the target stores.
//
// A catalog holds no connection limit as -1 and no expiry as infinity, and the
// read leaves both out. The rollback has to name them, because ALTER ROLE has
// no form that takes an option back.
func priorRole(current *catalog.Database, name string, semantics identifier.Semantics) schemamodel.Role {
	if current == nil {
		return schemamodel.Role{}
	}
	for _, held := range slices.Concat(current.Roles, current.RolesOutOfScope) {
		if semantics.StoredName(held.Name) != semantics.StoredName(name) {
			continue
		}
		role := dbschematogo.Role(held)
		role.ConnectionLimit = cmp.Or(role.ConnectionLimit, new(int64(-1)))
		role.ValidUntil = cmp.Or(role.ValidUntil, "infinity")
		return role
	}
	return schemamodel.Role{}
}

// reverseObjectComments exchanges each transition's two states: the down
// direction puts back the comment the up direction replaced.
func reverseObjectComments(changes []difftypes.ObjectCommentChange) []difftypes.ObjectCommentChange {
	if changes == nil {
		return nil
	}
	reversed := make([]difftypes.ObjectCommentChange, 0, len(changes))
	for _, change := range changes {
		change.Current, change.Desired = change.Desired, change.Current
		reversed = append(reversed, change)
	}
	return reversed
}
