package shadow

import (
	"fmt"
	"maps"
	"sort"
	"strings"

	"ptah.run/core/difftypes"
	"ptah.run/core/schemaext"
	"ptah.run/internal/undecidednote"
	"ptah.run/migration/schemadiff"
)

func describeDiff(diff *difftypes.SchemaDiff) string {
	mismatches := collectMismatches(diff)
	if len(mismatches) > 0 {
		return mismatches[0].Message
	}
	return "schema differs"
}

func newSchemaMismatchError(diff *difftypes.SchemaDiff) *VerificationError {
	return &VerificationError{Result: VerificationResult{
		Stage:      "schema-match",
		Mismatches: collectMismatches(diff),
	}}
}

// newBaselineMismatchError is [newSchemaMismatchError] for a baseline, which
// also reports each declared object the comparison withheld because the
// target read did not describe its kind. Those come after the differences, one
// "undecided_object" mismatch each.
func newBaselineMismatchError(diff *difftypes.SchemaDiff, undecided schemadiff.Diagnostics) *VerificationError {
	var mismatches []Mismatch
	if diff.HasChanges() {
		mismatches = collectMismatches(diff)
	}
	mismatches = append(mismatches, undecidedMismatches(undecided)...)
	return &VerificationError{Result: VerificationResult{Stage: "schema-match", Mismatches: mismatches}}
}

// undecidedMismatches is one "undecided_object" or "undecided_feature"
// mismatch for each declared object the comparison withheld because the
// target read did not describe its kind.
func undecidedMismatches(undecided schemadiff.Diagnostics) []Mismatch {
	var mismatches []Mismatch
	for _, object := range undecidednote.Entries(schemadiff.Diagnostics{Common: undecided.Common}, "the target database") {
		mismatches = append(mismatches, Mismatch{
			Kind:   "undecided_object",
			Object: object.Name,
			Message: fmt.Sprintf("undecided %s %s: %s",
				object.Kind, object.Name, object.Reason),
		})
	}
	for _, diagnostic := range undecided.Features {
		row := undecidednote.Entries(schemadiff.Diagnostics{Features: []schemaext.UndecidedChange{diagnostic}}, "the target database")[0]
		mismatches = append(mismatches, Mismatch{Kind: "undecided_feature", FeatureLimit: &diagnostic,
			Object: row.Name, Message: fmt.Sprintf("undecided %s %s: %s", row.Kind, row.Name, row.Reason)})
	}
	return mismatches
}

func collectModifiedTableMismatches(table difftypes.TableDiff) []Mismatch {
	var mismatches []Mismatch
	for _, columnName := range sortedStrings(table.ColumnsAdded.Names()) {
		message := fmt.Sprintf("missing column %s.%s", table.TableName, columnName)
		mismatches = append(mismatches, Mismatch{Kind: "missing_column", Table: table.TableName, Column: columnName, Object: table.TableName + "." + columnName, Message: message})
	}
	for _, constraintName := range sortedStrings(table.ConstraintsAdded) {
		message := fmt.Sprintf("missing constraint %s.%s", table.TableName, constraintName)
		mismatches = append(mismatches, Mismatch{Kind: "missing_constraint", Table: table.TableName, Constraint: constraintName, Object: table.TableName + "." + constraintName, Message: message})
	}
	for _, column := range sortedColumnDiffs(table.ColumnsModified) {
		changes := maps.Clone(column.Changes)
		if value := column.CommentChange; value != nil {
			if changes == nil {
				changes = make(map[string]string)
			}
			changes["comment"] = fmt.Sprintf("%q -> %q", value.Current, value.Desired)
		}
		message := fmt.Sprintf("column mismatch %s.%s: %s", table.TableName, column.ColumnName, describeChanges(changes))
		mismatches = append(mismatches, Mismatch{Kind: "column_mismatch", Table: table.TableName, Column: column.ColumnName, Object: table.TableName + "." + column.ColumnName, Changes: changes, Message: message})
	}
	for _, columnName := range sortedStrings(table.ColumnsRemoved.Names()) {
		message := fmt.Sprintf("extra column %s.%s", table.TableName, columnName)
		mismatches = append(mismatches, Mismatch{Kind: "extra_column", Table: table.TableName, Column: columnName, Object: table.TableName + "." + columnName, Message: message})
	}
	for _, constraintName := range sortedStrings(table.ConstraintsRemoved) {
		message := fmt.Sprintf("extra constraint %s.%s", table.TableName, constraintName)
		mismatches = append(mismatches, Mismatch{Kind: "extra_constraint", Table: table.TableName, Constraint: constraintName, Object: table.TableName + "." + constraintName, Message: message})
	}
	if change := table.CommentChange; change != nil {
		mismatches = append(mismatches, metadataMismatch("table", table.TableName, "comment", change.Current, change.Desired))
	}
	if change := table.CollationChange; change != nil {
		mismatches = append(mismatches, metadataMismatch("table", table.TableName, "collation", change.Current, change.Desired))
	}
	mismatches = append(mismatches, projectionMismatches(table)...)
	mismatches = append(mismatches, featureMismatches(table.TableName, table.FeatureChanges)...)
	if len(mismatches) == 0 {
		return []Mismatch{{Kind: "table_mismatch", Table: table.TableName, Object: table.TableName, Message: "table differs " + table.TableName}}
	}
	return mismatches
}

// featureMismatches reports each owner change as one mismatch, whichever
// owner made it: the subject it changes, with the owner's kind, and what
// changed as the owner describes it. table names the table the changes belong
// to, and is empty for a standalone object. An owner change no common row
// names would otherwise reach the operator only as "schema differs".
func featureMismatches(table string, changes []schemaext.ChangeRecord) []Mismatch {
	mismatches := make([]Mismatch, 0, len(changes))
	for _, change := range changes {
		subject := change.Subject.String()
		detail := map[string]string{featureKind(change): describeFeatureChange(change)}
		mismatches = append(mismatches, Mismatch{Kind: "feature_mismatch", Object: subject, Table: table, Changes: detail,
			Message: fmt.Sprintf("feature mismatch %s: %s", subject, describeChanges(detail))})
	}
	sort.SliceStable(mismatches, func(i, j int) bool { return mismatches[i].Object < mismatches[j].Object })
	return mismatches
}

// featureKind names the kind of an owner change, or says the value is
// missing, so a malformed record still reports as a mismatch.
func featureKind(change schemaext.ChangeRecord) string {
	if schemaext.ValidatePayload(change.Value) != nil {
		return "change"
	}
	return string(change.Value.Kind())
}

func collectMismatches(diff *difftypes.SchemaDiff) []Mismatch {
	if diff == nil {
		return []Mismatch{{Kind: "schema", Message: "schema differs"}}
	}

	var mismatches []Mismatch
	mismatches = append(mismatches, collectTableMismatches(diff)...)
	mismatches = append(mismatches, collectEnumAndIndexMismatches(diff)...)
	mismatches = append(mismatches, fullTextMismatches(diff.FullText)...)
	mismatches = append(mismatches, definitionMismatches(diff)...)
	mismatches = append(mismatches, collectSchemaObjectMismatches(diff)...)
	mismatches = append(mismatches, featureMismatches("", diff.FeatureChanges)...)
	mismatches = append(mismatches, collectAccessControlMismatches(diff)...)
	mismatches = append(mismatches, collectTopLevelConstraintMismatches(diff)...)
	mismatches = append(mismatches, metadataMismatches(diff)...)
	if len(mismatches) == 0 {
		return []Mismatch{{Kind: "schema", Message: "schema differs"}}
	}
	return mismatches
}

func collectTableMismatches(diff *difftypes.SchemaDiff) []Mismatch {
	var mismatches []Mismatch
	mismatches = append(mismatches, tableMismatches(diff.TablesAdded.Names(), "missing_table", "missing table")...)
	mismatches = append(mismatches, tableMismatches(diff.TablesRemoved.Names(), "extra_table", "extra table")...)
	for _, table := range sortedTableDiffs(diff.TablesModified) {
		mismatches = append(mismatches, collectModifiedTableMismatches(table)...)
	}
	return mismatches
}

func collectSchemaObjectMismatches(diff *difftypes.SchemaDiff) []Mismatch {
	var mismatches []Mismatch
	mismatches = append(mismatches, namedMismatches(diff.FunctionsAdded.Names(), "missing_function", "missing function")...)
	mismatches = append(mismatches, namedMismatches(diff.FunctionsRemoved.Names(), "extra_function", "extra function")...)
	mismatches = append(mismatches, changedObjectMismatches(
		diff.FunctionsModified,
		"function_mismatch",
		"function",
		func(value difftypes.FunctionDiff) string { return value.FunctionName },
		func(value difftypes.FunctionDiff) map[string]string { return value.Changes },
	)...)
	mismatches = append(mismatches, namedMismatches(diff.SequencesAdded.Names(), "missing_sequence", "missing sequence")...)
	mismatches = append(mismatches, namedMismatches(diff.SequencesRemoved.Names(), "extra_sequence", "extra sequence")...)
	mismatches = append(mismatches, changedObjectMismatches(
		diff.SequencesModified,
		"sequence_mismatch",
		"sequence",
		func(value difftypes.SequenceDiff) string { return value.SequenceName },
		func(value difftypes.SequenceDiff) map[string]string { return value.Changes },
	)...)
	mismatches = append(mismatches, collectViewMismatches(diff)...)
	mismatches = append(mismatches, collectTriggerMismatches(diff)...)
	return mismatches
}

func collectViewMismatches(diff *difftypes.SchemaDiff) []Mismatch {
	var mismatches []Mismatch
	mismatches = append(mismatches, namedMismatches(diff.ViewsAdded.Names(), "missing_view", "missing view")...)
	mismatches = append(mismatches, namedMismatches(diff.ViewsRemoved.Names(), "extra_view", "extra view")...)
	mismatches = append(mismatches, changedObjectMismatches(
		diff.ViewsModified,
		"view_mismatch",
		"view",
		func(value difftypes.ViewDiff) string { return value.ViewName },
		func(value difftypes.ViewDiff) map[string]string {
			return withFeatureChanges(value.Changes, value.FeatureChanges)
		},
	)...)
	mismatches = append(mismatches, namedMismatches(diff.MaterializedViewsAdded.Names(), "missing_materialized_view", "missing materialized view")...)
	mismatches = append(mismatches, namedMismatches(diff.MaterializedViewsRemoved.Names(), "extra_materialized_view", "extra materialized view")...)
	mismatches = append(mismatches, changedObjectMismatches(
		diff.MaterializedViewsModified,
		"materialized_view_mismatch",
		"materialized view",
		func(value difftypes.MaterializedViewDiff) string { return value.ViewName },
		func(value difftypes.MaterializedViewDiff) map[string]string {
			return withFeatureChanges(value.Changes, value.FeatureChanges)
		},
	)...)
	return mismatches
}

func collectTriggerMismatches(diff *difftypes.SchemaDiff) []Mismatch {
	var mismatches []Mismatch
	for _, ref := range sortedTriggerRefs(diff.TriggersAdded) {
		object := qualifiedObject(ref.TableName, ref.TriggerName)
		mismatches = append(mismatches, Mismatch{Kind: "missing_trigger", Table: ref.TableName, Object: object, Message: "missing trigger " + object})
	}
	for _, ref := range sortedTriggerRefs(diff.TriggersRemoved) {
		object := qualifiedObject(ref.TableName, ref.TriggerName)
		mismatches = append(mismatches, Mismatch{Kind: "extra_trigger", Table: ref.TableName, Object: object, Message: "extra trigger " + object})
	}
	for _, trigger := range sortedTriggerDiffs(diff.TriggersModified) {
		object := qualifiedObject(trigger.TableName, trigger.TriggerName)
		message := fmt.Sprintf("trigger mismatch %s: %s", object, describeChanges(trigger.Changes))
		mismatches = append(mismatches, Mismatch{Kind: "trigger_mismatch", Table: trigger.TableName, Object: object, Changes: maps.Clone(trigger.Changes), Message: message})
	}
	return mismatches
}

// membershipMismatches reports one mismatch per membership, naming the
// member and the role it is a member of.
func membershipMismatches(memberships []difftypes.RoleMembershipRef, kind, label string) []Mismatch {
	mismatches := make([]Mismatch, 0, len(memberships))
	for _, membership := range memberships {
		object := membership.Member + " in " + membership.Role
		mismatches = append(mismatches, Mismatch{Kind: kind, Object: object, Message: label + " " + object})
	}
	return mismatches
}

func collectAccessControlMismatches(diff *difftypes.SchemaDiff) []Mismatch {
	var mismatches []Mismatch
	for _, ref := range sortedRLSPolicyRefs(diff.RLSPoliciesAdded) {
		object := qualifiedObject(ref.TableName, ref.PolicyName)
		mismatches = append(mismatches, Mismatch{Kind: "missing_rls_policy", Table: ref.TableName, Object: object, Message: "missing RLS policy " + object})
	}
	for _, ref := range sortedRLSPolicyRefs(diff.RLSPoliciesRemoved) {
		object := qualifiedObject(ref.TableName, ref.PolicyName)
		mismatches = append(mismatches, Mismatch{Kind: "extra_rls_policy", Table: ref.TableName, Object: object, Message: "extra RLS policy " + object})
	}
	for _, policy := range sortedRLSPolicyDiffs(diff.RLSPoliciesModified) {
		object := qualifiedObject(policy.TableName, policy.PolicyName)
		message := fmt.Sprintf("RLS policy mismatch %s: %s", object, describeChanges(policy.Changes))
		mismatches = append(mismatches, Mismatch{Kind: "rls_policy_mismatch", Table: policy.TableName, Object: object, Changes: maps.Clone(policy.Changes), Message: message})
	}
	mismatches = append(mismatches, tableMismatches(diff.RLSEnabledTablesAdded.Names(), "missing_rls_enablement", "missing RLS enablement")...)
	mismatches = append(mismatches, tableMismatches(diff.RLSEnabledTablesRemoved.Names(), "extra_rls_enablement", "extra RLS enablement")...)
	mismatches = append(mismatches, rlsForceMismatches(diff.RLSForceChanged)...)
	mismatches = append(mismatches, namedMismatches(diff.RolesAdded.Names(), "missing_role", "missing role")...)
	mismatches = append(mismatches, namedMismatches(diff.RolesRemoved.Names(), "extra_role", "extra role")...)
	mismatches = append(mismatches, changedObjectMismatches(
		diff.RolesModified,
		"role_mismatch",
		"role",
		func(value difftypes.RoleDiff) string { return value.RoleName },
		func(value difftypes.RoleDiff) map[string]string { return value.Changes },
	)...)
	mismatches = append(mismatches, membershipMismatches(diff.RoleMembershipsAdded, "missing_role_membership", "missing membership")...)
	mismatches = append(mismatches, membershipMismatches(diff.RoleMembershipsRemoved, "extra_role_membership", "extra membership")...)
	mismatches = append(mismatches, grantMismatches(diff.GrantsAdded, "missing_grant", "missing grant")...)
	mismatches = append(mismatches, grantMismatches(diff.GrantsRemoved, "extra_grant", "extra grant")...)
	mismatches = append(mismatches, grantMismatches(diff.GrantOptionsAdded, "missing_grant_option", "missing grant option")...)
	mismatches = append(mismatches, grantMismatches(diff.GrantOptionsRevoked, "extra_grant_option", "extra grant option")...)
	mismatches = append(mismatches, grantMismatches(diff.DeniesAdded, "missing_deny", "missing deny")...)
	mismatches = append(mismatches, grantMismatches(diff.DeniesRemoved, "extra_deny", "extra deny")...)
	return mismatches
}

func collectTopLevelConstraintMismatches(diff *difftypes.SchemaDiff) []Mismatch {
	var mismatches []Mismatch
	mismatches = append(mismatches, constraintAdditionMismatches(diff)...)
	mismatches = append(mismatches, constraintRemovalMismatches(diff)...)
	return mismatches
}

func constraintAdditionMismatches(diff *difftypes.SchemaDiff) []Mismatch {
	represented := make(map[string]struct{}, len(diff.ConstraintsAdded))
	var mismatches []Mismatch
	for _, info := range sortedConstraintAdditions(diff.ConstraintsAdded) {
		object := qualifiedObject(info.TableName, info.Name)
		mismatches = append(mismatches, Mismatch{Kind: "missing_constraint", Table: info.TableName, Constraint: info.Name, Object: object, Message: "missing constraint " + object})
		represented[info.Name] = struct{}{}
	}
	for _, name := range sortedStrings(diff.ConstraintsAdded.Names()) {
		if _, ok := represented[name]; !ok {
			mismatches = append(mismatches, Mismatch{Kind: "missing_constraint", Constraint: name, Object: name, Message: "missing constraint " + name})
		}
	}
	return mismatches
}

func constraintRemovalMismatches(diff *difftypes.SchemaDiff) []Mismatch {
	represented := make(map[string]struct{}, len(diff.ConstraintsRemoved))
	var mismatches []Mismatch
	for _, info := range sortedConstraintRemovals(diff.ConstraintsRemoved) {
		object := qualifiedObject(info.TableName, info.Name)
		mismatches = append(mismatches, Mismatch{Kind: "extra_constraint", Table: info.TableName, Constraint: info.Name, Object: object, Message: "extra constraint " + object})
		represented[info.Name] = struct{}{}
	}
	for _, name := range sortedStrings(diff.ConstraintsRemoved.Names()) {
		if _, ok := represented[name]; !ok {
			mismatches = append(mismatches, Mismatch{Kind: "extra_constraint", Constraint: name, Object: name, Message: "extra constraint " + name})
		}
	}
	return mismatches
}

func tableMismatches(names []string, kind, label string) []Mismatch {
	var mismatches []Mismatch
	for _, name := range sortedStrings(names) {
		mismatches = append(mismatches, Mismatch{Kind: kind, Table: name, Object: name, Message: label + " " + name})
	}
	return mismatches
}

// rlsForceMismatches reports a FORCE flag the declaration and the replayed
// database disagree on. The change's Forced is what the declaration asks for,
// so a true one is a FORCE the database lacks and a false one is a FORCE it
// carries and should not.
func rlsForceMismatches(changes difftypes.RLSForceChanges) []Mismatch {
	var missing, extra []string
	for _, change := range changes {
		if change.Forced {
			missing = append(missing, change.Table)
			continue
		}
		extra = append(extra, change.Table)
	}
	return append(
		tableMismatches(missing, "missing_rls_force", "missing FORCE ROW LEVEL SECURITY on"),
		tableMismatches(extra, "extra_rls_force", "extra FORCE ROW LEVEL SECURITY on")...,
	)
}

func namedMismatches(names []string, kind, label string) []Mismatch {
	var mismatches []Mismatch
	for _, name := range sortedStrings(names) {
		mismatches = append(mismatches, Mismatch{Kind: kind, Object: name, Message: label + " " + name})
	}
	return mismatches
}

func indexMismatches(refs []difftypes.IndexRef, kind, label string) []Mismatch {
	var mismatches []Mismatch
	for _, ref := range sortedIndexRefs(refs) {
		object := qualifiedObject(ref.TableName, ref.Name)
		mismatches = append(mismatches, Mismatch{Kind: kind, Table: ref.TableName, Object: object, Message: label + " " + object})
	}
	return mismatches
}

func changedObjectMismatches[T any](
	values []T,
	kind,
	label string,
	object func(T) string,
	changes func(T) map[string]string,
) []Mismatch {
	sorted := append([]T(nil), values...)
	sort.Slice(sorted, func(i, j int) bool { return object(sorted[i]) < object(sorted[j]) })
	mismatches := make([]Mismatch, 0, len(sorted))
	for _, value := range sorted {
		name := object(value)
		objectChanges := changes(value)
		message := fmt.Sprintf("%s mismatch %s: %s", label, name, describeChanges(objectChanges))
		mismatches = append(mismatches, Mismatch{Kind: kind, Object: name, Changes: maps.Clone(objectChanges), Message: message})
	}
	return mismatches
}

func grantMismatches(refs []difftypes.GrantRef, kind, label string) []Mismatch {
	var mismatches []Mismatch
	for _, ref := range sortedGrantRefs(refs) {
		object := fmt.Sprintf("%s %s ON %s %s", ref.Role, ref.Privilege, ref.ObjectType, ref.ObjectName)
		// A privilege on one column is a grant of its own, and two of them on
		// one table differ only here.
		if ref.Column != "" {
			object += " (" + ref.Column + ")"
		}
		mismatches = append(mismatches, Mismatch{Kind: kind, Object: object, Message: label + " " + object})
	}
	return mismatches
}

func qualifiedObject(namespace, name string) string {
	if namespace == "" {
		return name
	}
	return namespace + "." + name
}

func collectEnumAndIndexMismatches(diff *difftypes.SchemaDiff) []Mismatch {
	var mismatches []Mismatch
	mismatches = append(mismatches, namedMismatches(diff.EnumsAdded.Names(), "missing_enum", "missing enum")...)
	mismatches = append(mismatches, namedMismatches(diff.EnumsRemoved.Names(), "extra_enum", "extra enum")...)
	for _, enum := range sortedEnumDiffs(diff.EnumsModified) {
		for _, value := range sortedStrings(enum.ValuesAdded) {
			message := fmt.Sprintf("missing enum value %s.%s", enum.EnumName, value)
			mismatches = append(mismatches, Mismatch{Kind: "missing_enum_value", Object: enum.EnumName + "." + value, Message: message})
		}
		for _, value := range sortedStrings(enum.ValuesRemoved) {
			message := fmt.Sprintf("extra enum value %s.%s", enum.EnumName, value)
			mismatches = append(mismatches, Mismatch{Kind: "extra_enum_value", Object: enum.EnumName + "." + value, Message: message})
		}
		if enum.Reordered && !enum.KeepsOrder() {
			message := fmt.Sprintf("enum values in another order %s", enum.EnumName)
			mismatches = append(mismatches, Mismatch{Kind: "enum_value_order", Object: enum.EnumName, Message: message})
		}
	}
	mismatches = append(mismatches, indexMismatches(diff.IndexAdditions(), "missing_index", "missing index")...)
	mismatches = append(mismatches, indexMismatches(diff.IndexRemovals(), "extra_index", "extra index")...)
	return mismatches
}

func sortedIndexRefs(refs []difftypes.IndexRef) []difftypes.IndexRef {
	sorted := append([]difftypes.IndexRef(nil), refs...)
	sort.Slice(sorted, func(i, j int) bool {
		if sorted[i].TableName != sorted[j].TableName {
			return sorted[i].TableName < sorted[j].TableName
		}
		return sorted[i].Name < sorted[j].Name
	})
	return sorted
}

func sortedTriggerRefs(refs []difftypes.TriggerRef) []difftypes.TriggerRef {
	sorted := append([]difftypes.TriggerRef(nil), refs...)
	sort.Slice(sorted, func(i, j int) bool {
		return compareQualified(
			sorted[i].TableName, sorted[i].TriggerName,
			sorted[j].TableName, sorted[j].TriggerName,
		) < 0
	})
	return sorted
}

func sortedTriggerDiffs(values []difftypes.TriggerDiff) []difftypes.TriggerDiff {
	sorted := append([]difftypes.TriggerDiff(nil), values...)
	sort.Slice(sorted, func(i, j int) bool {
		return compareQualified(
			sorted[i].TableName, sorted[i].TriggerName,
			sorted[j].TableName, sorted[j].TriggerName,
		) < 0
	})
	return sorted
}

func sortedRLSPolicyRefs(refs []difftypes.RLSPolicyRef) []difftypes.RLSPolicyRef {
	sorted := append([]difftypes.RLSPolicyRef(nil), refs...)
	sort.Slice(sorted, func(i, j int) bool {
		return compareQualified(
			sorted[i].TableName, sorted[i].PolicyName,
			sorted[j].TableName, sorted[j].PolicyName,
		) < 0
	})
	return sorted
}

func sortedRLSPolicyDiffs(values []difftypes.RLSPolicyDiff) []difftypes.RLSPolicyDiff {
	sorted := append([]difftypes.RLSPolicyDiff(nil), values...)
	sort.Slice(sorted, func(i, j int) bool {
		return compareQualified(
			sorted[i].TableName, sorted[i].PolicyName,
			sorted[j].TableName, sorted[j].PolicyName,
		) < 0
	})
	return sorted
}

func sortedGrantRefs(refs []difftypes.GrantRef) []difftypes.GrantRef {
	sorted := append([]difftypes.GrantRef(nil), refs...)
	sort.Slice(sorted, func(i, j int) bool {
		return compareGrantRefs(sorted[i], sorted[j]) < 0
	})
	return sorted
}

func compareGrantRefs(left, right difftypes.GrantRef) int {
	for _, values := range [][2]string{
		{left.Role, right.Role},
		{left.Privilege, right.Privilege},
		{left.ObjectType, right.ObjectType},
		{left.ObjectName, right.ObjectName},
		{left.Column, right.Column},
	} {
		if compared := strings.Compare(values[0], values[1]); compared != 0 {
			return compared
		}
	}
	return 0
}

func sortedConstraintAdditions(values []difftypes.ConstraintAdditionInfo) difftypes.ConstraintAdditions {
	sorted := append([]difftypes.ConstraintAdditionInfo(nil), values...)
	sort.Slice(sorted, func(i, j int) bool {
		return compareQualified(sorted[i].TableName, sorted[i].Name, sorted[j].TableName, sorted[j].Name) < 0
	})
	return sorted
}

func sortedConstraintRemovals(values []difftypes.ConstraintRemovalInfo) difftypes.ConstraintRemovals {
	sorted := append([]difftypes.ConstraintRemovalInfo(nil), values...)
	sort.Slice(sorted, func(i, j int) bool {
		return compareQualified(sorted[i].TableName, sorted[i].Name, sorted[j].TableName, sorted[j].Name) < 0
	})
	return sorted
}

func compareQualified(leftNamespace, leftName, rightNamespace, rightName string) int {
	if compared := strings.Compare(leftNamespace, rightNamespace); compared != 0 {
		return compared
	}
	return strings.Compare(leftName, rightName)
}

func sortedStrings(values []string) []string {
	out := append([]string(nil), values...)
	sort.Strings(out)
	return out
}

func sortedTableDiffs(values []difftypes.TableDiff) []difftypes.TableDiff {
	out := append([]difftypes.TableDiff(nil), values...)
	sort.Slice(out, func(i, j int) bool {
		return out[i].TableName < out[j].TableName
	})
	return out
}

func sortedColumnDiffs(values []difftypes.ColumnDiff) []difftypes.ColumnDiff {
	out := append([]difftypes.ColumnDiff(nil), values...)
	sort.Slice(out, func(i, j int) bool {
		return out[i].ColumnName < out[j].ColumnName
	})
	return out
}

func sortedEnumDiffs(values []difftypes.EnumDiff) []difftypes.EnumDiff {
	out := append([]difftypes.EnumDiff(nil), values...)
	sort.Slice(out, func(i, j int) bool {
		return out[i].EnumName < out[j].EnumName
	})
	return out
}

func describeChanges(changes map[string]string) string {
	if len(changes) == 0 {
		return "unknown change"
	}

	keys := make([]string, 0, len(changes))
	for key := range changes {
		keys = append(keys, key)
	}
	sort.Strings(keys)

	parts := make([]string, 0, len(keys))
	for _, key := range keys {
		parts = append(parts, key+" "+changes[key])
	}
	return strings.Join(parts, ", ")
}

// withFeatureChanges adds each owner change to changes under its kind, as
// [describeFeatureChange] describes it. A mismatch that is only an owner
// change would otherwise name the object and nothing it differs in.
func withFeatureChanges(changes map[string]string, features []schemaext.ChangeRecord) map[string]string {
	if len(features) == 0 {
		return changes
	}
	result := maps.Clone(changes)
	if result == nil {
		result = make(map[string]string, len(features))
	}
	for _, feature := range features {
		result[featureKind(feature)] = describeFeatureChange(feature)
	}
	return result
}

// describeFeatureChange says what an owner change changed, as the owner
// describes it: a change value that is a fmt.Stringer says it, such as
// `EVERY 1 HOUR -> EVERY 2 HOUR` for a refresh schedule, and any other one
// says why it matters through its effect.
func describeFeatureChange(feature schemaext.ChangeRecord) string {
	if schemaext.ValidatePayload(feature.Value) != nil {
		return "changed"
	}
	switch value := feature.Value.(type) {
	case fmt.Stringer:
		return value.String()
	case schemaext.EffectSource:
		if reason := value.Effect().Reason; reason != "" {
			return reason
		}
	}
	return "changed"
}

func metadataMismatch(kind, name, field, current, desired string) Mismatch {
	change := fmt.Sprintf("%q -> %q", current, desired)
	return Mismatch{Kind: kind + "_" + field, Object: name, Changes: map[string]string{field: change}, Message: fmt.Sprintf("%s %s mismatch %s: %s", kind, field, name, change)}
}

func metadataMismatches(diff *difftypes.SchemaDiff) []Mismatch {
	rows := namedMismatches(diff.SchemasRemoved, "extra_schema", "extra schema")
	rows = append(rows, namedMismatches(diff.ProceduresRemoved.Names(), "extra_procedure", "extra procedure")...)
	for _, schema := range diff.SchemasAdded {
		rows = append(rows, Mismatch{Kind: "missing_schema", Object: schema.Name, Message: "missing schema " + schema.Name})
	}
	for _, schema := range diff.SchemasModified {
		rows = append(rows, metadataMismatch("schema", schema.Name, "settings", strings.TrimSpace(schema.CurrentCharset+" "+schema.CurrentCollate), strings.TrimSpace(schema.Charset+" "+schema.Collate)))
	}
	for _, blocked := range diff.RemovalsBlocked {
		rows = append(rows, Mismatch{Kind: "blocked_removal", Object: blocked.Name, Message: "blocked removal of " + blocked.Kind + " " + blocked.Name})
	}
	for _, rename := range diff.Renames {
		rows = append(rows, Mismatch{Kind: "rename", Object: qualifiedObject(rename.Table, rename.From), Message: "rename " + rename.String()})
	}
	for _, change := range diff.IndexesRenamed {
		rows = append(rows, metadataMismatch("index", qualifiedObject(change.TableName, change.From), "name", change.From, change.To))
	}
	for _, change := range diff.IndexVisibilityChanged {
		rows = append(rows, metadataMismatch("index", qualifiedObject(change.TableName, change.Name), "invisible", fmt.Sprint(!change.Invisible), fmt.Sprint(change.Invisible)))
	}
	for _, change := range diff.RoleMembershipsModified {
		name := change.Member + " in " + change.Role
		rows = append(rows, Mismatch{Kind: "role_membership_mismatch", Object: name, Message: "role membership options differ " + name})
	}
	rows = append(rows, commentMismatches(diff)...)
	rows = append(rows, validationMismatches(diff.ConstraintsValidated, "validate")...)
	rows = append(rows, validationMismatches(diff.ConstraintsDisabled, "disable")...)
	sort.Slice(rows, func(i, j int) bool { return rows[i].Message < rows[j].Message })
	return rows
}

func commentMismatches(diff *difftypes.SchemaDiff) []Mismatch {
	var rows []Mismatch
	for _, change := range diff.ObjectCommentsChanged {
		name := qualifiedObject(change.Table, change.Name)
		if change.Arguments != nil {
			name += "(" + *change.Arguments + ")"
		}
		rows = append(rows, metadataMismatch(string(change.Kind), name, "comment", change.Current, change.Desired))
	}
	for _, change := range diff.IndexCommentsChanged {
		rows = append(rows, metadataMismatch("index", qualifiedObject(change.TableName, change.Name), "comment", change.Current, change.Desired))
	}
	for _, change := range diff.ConstraintCommentsChanged {
		rows = append(rows, metadataMismatch("constraint", qualifiedObject(change.TableName, change.Name), "comment", change.Current, change.Desired))
	}
	return rows
}

func validationMismatches(changes []difftypes.ConstraintValidation, action string) []Mismatch {
	var rows []Mismatch
	for _, change := range changes {
		object := qualifiedObject(change.TableName, change.Name)
		rows = append(rows, Mismatch{Kind: action + "_constraint", Table: change.TableName, Constraint: change.Name, Object: object, Message: action + " constraint " + object})
	}
	return rows
}
