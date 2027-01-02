package compare

import (
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/objectidentity"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
)

// compareAssumptions compares the ASSUME constraints of a table both sides
// hold. A declaration without one leaves them to the server and reports each as
// unmanaged, as [compareProjections] does for a projection; one that states a
// set, an explicit empty one included, owns the set, so a constraint it leaves
// out is removed.
//
// A kept constraint whose name a CHECK of the declaration takes is removed all
// the same: a ClickHouse table has one name for its CHECK and ASSUME
// constraints together, and refuses the CHECK while it holds the other with
// code 44, measured on 24.10 and 26.12.
func compareAssumptions(
	change *difftypes.TableDiff, diff *difftypes.SchemaDiff, desired schemamodel.Table, declaredChecks []schemamodel.Constraint,
	held catalog.Table, builder objectidentity.Builder, dialect string,
) {
	current := make(map[string]schemaext.TableAssumption, len(held.Assumptions))
	stated := len(desired.Assumptions) > 0 || desired.AssumptionsStated
	for _, assumption := range held.Assumptions {
		taken := slices.ContainsFunc(declaredChecks, func(check schemamodel.Constraint) bool {
			return check.Name == assumption.Name && check.Table == desired.QualifiedName()
		})
		if stated || taken {
			current[assumption.Name] = schemaext.TableAssumption(assumption)
			continue
		}
		diff.UnmanagedFeatures = append(diff.UnmanagedFeatures, schemaext.UnmanagedObject{
			Subject: builder.TablePartsVerbatim(held.Schema, held.Name), Label: "table",
			Reason: "ASSUME constraint " + assumption.Name + " is kept because the table declares no ASSUME constraints",
		})
	}
	for _, assumption := range desired.Assumptions {
		prior, found := current[assumption.Name]
		if found && checkExpressionsAlike(assumption.Expression, prior.Expression, dialect) {
			diff.Matched.Assumptions++
			delete(current, assumption.Name)
			continue
		}
		change.AssumptionsAdded = append(change.AssumptionsAdded, assumption)
	}
	for _, assumption := range current {
		change.AssumptionsRemoved = append(change.AssumptionsRemoved, assumption)
	}
	byName := func(a, b schemaext.TableAssumption) int { return strings.Compare(a.Name, b.Name) }
	slices.SortFunc(change.AssumptionsRemoved, byName)
	slices.SortFunc(change.AssumptionsAdded, byName)
}
